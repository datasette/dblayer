/* Scoped SQL (prototype): run untrusted SQL so that it can touch only the
 * tables a "scope" names. Included into worker.c, like export.c.
 *
 * A scope is data, sent with an `execute` or `batch` request:
 *
 *     {"read": ["t1", ...], "insert": [...], "update": [...], "delete": [...],
 *      "schema": true}
 *
 * While the statement is prepared AND while it runs, the connection has a
 * SQLite authorizer that allows an action only if the scope names its
 * target, and denies everything else: DDL, ATTACH, transaction control,
 * pragmas outside a short read-only list, objects in any schema but main.
 * Unknown action codes are denied too, so a newer SQLite fails closed.
 *
 * It is enforcement, not prediction: nothing is decided from the SQL text,
 * and the statement that runs is the statement that was authorized. SQLite
 * calls the authorizer again if it has to re-prepare after a schema change,
 * and for the statements a virtual table prepares while it runs (which is
 * how `pragma_table_info('x')` and FTS5's shadow tables are covered).
 *
 * The `analyze` request is the other half: it prepares a statement under a
 * recording authorizer, without running it, and returns what SQLite asked
 * about. The parent uses that to check permissions for just the tables one
 * statement touches, then sends those names back as the scope. */

#define SC_MAIN 1    /* a table or view in schema main                    */
#define SC_OTHER 2   /* exists in another schema (temp, attached)         */
#define SC_VIRTUAL 4 /* main: a virtual table                             */
#define SC_SHADOW 8  /* main: a shadow table (storage of a virtual table) */
#define SC_MODULE 16 /* the name of a virtual table module (dbstat, ...)  */
#define SC_TABLE (SC_MAIN | SC_OTHER)

#define SC_NAME_MAX 512

typedef struct {
    char *name; /* ASCII-folded, as SQLite compares identifiers */
    int flags;
} sc_obj;

/* Every table-like object the connection can see, by folded name. Kept on
 * the connection and rebuilt when either schema cookie moves. */
struct sc_names {
    sc_obj *v;
    size_t n;
    int64_t cookie_main, cookie_temp;
    int valid;
    int have_modules; /* PRAGMA module_list answered */
};

typedef struct {
    const char **v; /* folded, sorted */
    size_t n;
} sc_set;

typedef struct {
    sc_set read, ins, upd, del;
    int schema; /* sqlite_master and introspection pragmas are readable */
    const struct sc_names *names;
    int ncalls; /* authorizer callbacks for this statement */
    int writes;    /* names something to insert, update or delete   */
    int savepoint; /* scope_begin opened one; scope_end must end it */
    int was_autocommit;
    int ndenied;
    char denied[SC_NAME_MAX + 64]; /* the first refusal, for the error */
} scope_t;

/* SQLite folds ASCII letters only. Returns the length, or -1 if too long. */
static int sc_fold(const char *s, char *buf, size_t cap) {
    size_t i = 0;
    for (; s[i]; i++) {
        if (i + 1 >= cap)
            return -1;
        char ch = s[i];
        buf[i] = (ch >= 'A' && ch <= 'Z') ? (char)(ch + 32) : ch;
    }
    buf[i] = 0;
    return (int)i;
}

static int sc_cmp_str(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

static int sc_cmp_obj(const void *a, const void *b) {
    return strcmp(((const sc_obj *)a)->name, ((const sc_obj *)b)->name);
}

static int sc_has(const sc_set *s, const char *folded) {
    size_t lo = 0, hi = s->n;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        int c = strcmp(s->v[mid], folded);
        if (c == 0)
            return 1;
        if (c < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    return 0;
}

static int sc_flags(const struct sc_names *nm, const char *folded) {
    size_t lo = 0, hi = nm ? nm->n : 0;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        int c = strcmp(nm->v[mid].name, folded);
        if (c == 0)
            return nm->v[mid].flags;
        if (c < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    return 0;
}

static void sc_names_free(struct sc_names *nm) {
    if (nm == NULL)
        return;
    for (size_t i = 0; i < nm->n; i++)
        free(nm->v[i].name);
    free(nm->v);
    free(nm);
}

static int sc_pragma_int(sqlite3 *db, const char *sql, int64_t *out) {
    sqlite3_stmt *st = NULL;
    int rc = sqlite3_prepare_v2(db, sql, -1, &st, NULL);
    if (rc == SQLITE_OK && (rc = sqlite3_step(st)) == SQLITE_ROW) {
        *out = sqlite3_column_int64(st, 0);
        rc = SQLITE_OK;
    }
    sqlite3_finalize(st);
    return rc;
}

/* Bring wc->names up to date. Must run before the authorizer is installed. */
static int sc_refresh(conn *wc, err_t *e) {
    int64_t cm = 0, ct = 0;
    int rc = sc_pragma_int(wc->db, "pragma main.schema_version", &cm);
    if (rc == SQLITE_OK)
        rc = sc_pragma_int(wc->db, "pragma temp.schema_version", &ct);
    if (rc != SQLITE_OK) {
        err_sqlite(e, wc->db, rc);
        return -1;
    }
    struct sc_names *nm = wc->names;
    if (nm && nm->valid && nm->cookie_main == cm && nm->cookie_temp == ct)
        return 0;
    sc_names_free(nm);
    wc->names = NULL;
    nm = xmalloc(sizeof *nm);
    memset(nm, 0, sizeof *nm);
    size_t cap = 0;
    sqlite3_stmt *st = NULL;
    /* The PRAGMA statement, not pragma_table_list(): a table of that name
     * could shadow the table-valued function. */
    rc = sqlite3_prepare_v2(wc->db, "pragma table_list", -1, &st, NULL);
    if (rc != SQLITE_OK) {
        sqlite3_finalize(st);
        sc_names_free(nm);
        err_set(e, "NotSupported", NULL, "scope needs PRAGMA table_list (SQLite 3.37 or later)");
        return -1;
    }
    while ((rc = sqlite3_step(st)) == SQLITE_ROW) {
        const char *schema = (const char *)sqlite3_column_text(st, 0);
        const char *name = (const char *)sqlite3_column_text(st, 1);
        const char *type = (const char *)sqlite3_column_text(st, 2);
        char buf[SC_NAME_MAX];
        if (schema == NULL || name == NULL || type == NULL || sc_fold(name, buf, sizeof buf) < 0)
            continue; /* a name too long to compare is never allowed */
        int flags = SC_OTHER;
        if (sqlite3_stricmp(schema, "main") == 0) {
            flags = SC_MAIN;
            if (strcmp(type, "virtual") == 0)
                flags |= SC_VIRTUAL;
            else if (strcmp(type, "shadow") == 0)
                flags |= SC_SHADOW;
        }
        if (nm->n == cap) {
            cap = cap ? cap * 2 : 64;
            nm->v = realloc(nm->v, cap * sizeof *nm->v);
            if (nm->v == NULL)
                abort();
        }
        nm->v[nm->n].name = xstrndup(buf, strlen(buf));
        nm->v[nm->n].flags = flags;
        nm->n++;
    }
    sqlite3_finalize(st);
    if (rc != SQLITE_DONE) {
        sc_names_free(nm);
        err_sqlite(e, wc->db, rc);
        return -1;
    }
    /* Module names: `select count(*) from dbstat` names an eponymous
     * virtual table, `with x as (...) select count(*) from x` a CTE, and
     * the authorizer is told the same thing for both. */
    st = NULL;
    if (sqlite3_prepare_v2(wc->db, "pragma module_list", -1, &st, NULL) == SQLITE_OK) {
        while (sqlite3_step(st) == SQLITE_ROW) {
            const char *name = (const char *)sqlite3_column_text(st, 0);
            char buf[SC_NAME_MAX];
            if (name == NULL || sc_fold(name, buf, sizeof buf) < 0)
                continue;
            nm->have_modules = 1;
            if (nm->n == cap) {
                cap = cap ? cap * 2 : 64;
                nm->v = realloc(nm->v, cap * sizeof *nm->v);
                if (nm->v == NULL)
                    abort();
            }
            nm->v[nm->n].name = xstrndup(buf, strlen(buf));
            nm->v[nm->n].flags = SC_MODULE;
            nm->n++;
        }
    }
    sqlite3_finalize(st);
    if (nm->n > 1) {
        qsort(nm->v, nm->n, sizeof *nm->v, sc_cmp_obj);
        size_t out = 0; /* one entry per name: main.t and temp.t merge */
        for (size_t i = 1; i < nm->n; i++) {
            if (strcmp(nm->v[out].name, nm->v[i].name) == 0) {
                nm->v[out].flags |= nm->v[i].flags;
                free(nm->v[i].name);
            } else {
                nm->v[++out] = nm->v[i];
            }
        }
        nm->n = out + 1;
    }
    nm->cookie_main = cm;
    nm->cookie_temp = ct;
    nm->valid = 1;
    wc->names = nm;
    return 0;
}

static int sc_parse_set(arena *ar, const val *v, sc_set *out, const char *key, err_t *e) {
    out->v = NULL;
    out->n = 0;
    if (v == NULL || v->t == V_NIL)
        return 0;
    if (v->t != V_ARR) {
        err_set(e, "QueryError", "PROTOCOL", "scope.%s must be a list of table names", key);
        return -1;
    }
    out->v = arena_alloc(ar, (v->u.a.n ? v->u.a.n : 1) * sizeof *out->v);
    for (size_t i = 0; i < v->u.a.n; i++) {
        const val *s = &v->u.a.v[i];
        if (s->t != V_STR || s->u.s.n >= SC_NAME_MAX || memchr(s->u.s.p, 0, s->u.s.n)) {
            err_set(e, "QueryError", "PROTOCOL", "scope.%s must be a list of table names", key);
            return -1;
        }
        char *copy = arena_alloc(ar, s->u.s.n + 1);
        for (size_t k = 0; k < s->u.s.n; k++) {
            char ch = s->u.s.p[k];
            copy[k] = (ch >= 'A' && ch <= 'Z') ? (char)(ch + 32) : ch;
        }
        copy[s->u.s.n] = 0;
        out->v[out->n++] = copy;
    }
    qsort(out->v, out->n, sizeof *out->v, sc_cmp_str);
    return 0;
}

/* Decode the request's `scope`. An unknown key is an error, never ignored:
 * a parent that asks for a restriction this worker does not know must not
 * get an unrestricted statement. */
static int scope_parse(job *j, conn *wc, const val *sv, scope_t *sc, err_t *e) {
    memset(sc, 0, sizeof *sc);
    sc->schema = 1;
    if (sv->t != V_MAP) {
        err_set(e, "QueryError", "PROTOCOL", "scope must be a map");
        return -1;
    }
    for (size_t i = 0; i < sv->u.a.n; i++) {
        const val *k = &sv->u.a.v[2 * i], *v = &sv->u.a.v[2 * i + 1];
        int rc = 0;
        if (val_is_str(k, "read")) rc = sc_parse_set(&j->ar, v, &sc->read, "read", e);
        else if (val_is_str(k, "insert")) rc = sc_parse_set(&j->ar, v, &sc->ins, "insert", e);
        else if (val_is_str(k, "update")) rc = sc_parse_set(&j->ar, v, &sc->upd, "update", e);
        else if (val_is_str(k, "delete")) rc = sc_parse_set(&j->ar, v, &sc->del, "delete", e);
        else if (val_is_str(k, "schema")) {
            if (v->t != V_BOOL) {
                err_set(e, "QueryError", "PROTOCOL", "scope.schema must be true or false");
                return -1;
            }
            sc->schema = v->u.b;
        } else {
            char t[80];
            tx_text(k, t, sizeof t);
            err_set(e, "QueryError", "PROTOCOL", "unknown scope key %s", t);
            return -1;
        }
        if (rc < 0)
            return -1;
    }
    sc->writes = sc->ins.n || sc->upd.n || sc->del.n;
#ifndef SQLITE_ENABLE_PREUPDATE_HOOK
    if (sc->writes) {
        /* The authorizer is not told when INSERT OR REPLACE deletes the
         * rows in its way; only the hook sees every row change. */
        err_set(e, "NotSupported", NULL,
                "scoped writes need a SQLite built with SQLITE_ENABLE_PREUPDATE_HOOK");
        return -1;
    }
#endif
#if SQLITE_VERSION_NUMBER >= 3039000
    /* An unqualified name can resolve into an attached database, and the
     * authorizer is not always told which. One schema only. */
    for (int i = 2; sqlite3_db_name(wc->db, i) != NULL; i++) {
        err_set(e, "NotSupported", NULL, "scope cannot be used on a connection with attached databases");
        return -1;
    }
#endif
    if (sc_refresh(wc, e) < 0)
        return -1;
    sc->names = wc->names;
    return 0;
}

static int sc_deny(scope_t *sc, const char *what, const char *obj) {
    if (sc->ndenied++ == 0)
        snprintf(sc->denied, sizeof sc->denied, "%s%s%.*s", what, obj ? " " : "", SC_NAME_MAX, obj ? obj : "");
    return SQLITE_DENY;
}

static int sc_in(const char *s, const char *const *list) {
    for (; *list; list++)
        if (strcmp(s, *list) == 0)
            return 1;
    return 0;
}

/* Introspection pragmas that take the name of a table or index. */
static const char *const SC_PRAGMA_NAMED[] = {"table_info", "table_xinfo", "index_list", "index_info",
                                              "index_xinfo", "foreign_key_list", "table_list", NULL};
/* Read-only pragmas, allowed without an argument only (with one, some of
 * them write). data_version is what FTS5 reads while it runs. */
static const char *const SC_PRAGMA_BARE[] = {"data_version", "function_list", "collation_list",
                                             "module_list", "pragma_list", "table_list", "schema_version",
                                             "page_count", "page_size", "freelist_count", "encoding",
                                             "compile_options", "application_id", "user_version", NULL};
/* Table-valued functions with no storage of their own. */
static const char *const SC_TABLE_FUNCTIONS[] = {"json_each", "json_tree", "jsonb_each", "jsonb_tree",
                                                 "generate_series", NULL};

static int sc_read(scope_t *sc, const char *table, const char *column, const char *dbname) {
    char name[SC_NAME_MAX];
    if (sc_fold(table, name, sizeof name) < 0)
        return sc_deny(sc, "read", table);
    if (dbname != NULL && sqlite3_stricmp(dbname, "main") != 0)
        return sc_deny(sc, "read", table);
    if (strcmp(name, "sqlite_master") == 0 || strcmp(name, "sqlite_schema") == 0)
        return sc->schema ? SQLITE_OK : sc_deny(sc, "read", table);
    int flags = sc_flags(sc->names, name);
    if (dbname == NULL) {
        /* A table no column of which is used (count(*), EXISTS): SQLite
         * passes the name as written and no schema. */
        if (flags & SC_OTHER)
            return sc_deny(sc, "read", table); /* may be temp.<name> */
        if (flags == 0 && sc->names && sc->names->have_modules)
            return SQLITE_OK; /* no table and no module of that name: a CTE */
    }
    if (sc_has(&sc->read, name))
        return SQLITE_OK;
    if (flags & SC_SHADOW) {
        /* As SQLite decides it: <virtual table>_<suffix>. Readable when
         * its virtual table is, which is what makes FTS queries work. */
        char *us = strrchr(name, '_');
        if (us) {
            *us = 0;
            if (sc_has(&sc->read, name) && (sc_flags(sc->names, name) & SC_VIRTUAL))
                return SQLITE_OK;
        }
        return sc_deny(sc, "read", table);
    }
    if (!(flags & SC_TABLE)) {
        if (sc_in(name, SC_TABLE_FUNCTIONS))
            return SQLITE_OK;
        /* pragma_<name>(...): the PRAGMA it runs is authorized by itself,
         * with its real argument, when the statement is stepped. */
        if (strncmp(name, "pragma_", 7) == 0 &&
            (sc_in(name + 7, SC_PRAGMA_NAMED) || sc_in(name + 7, SC_PRAGMA_BARE)))
            return SQLITE_OK;
    }
    (void)column;
    return sc_deny(sc, "read", table);
}

static int sc_write(scope_t *sc, const sc_set *set, const char *what, const char *table, const char *dbname) {
    char name[SC_NAME_MAX];
    if (sc_fold(table, name, sizeof name) < 0 || dbname == NULL || sqlite3_stricmp(dbname, "main") != 0)
        return sc_deny(sc, what, table);
    return sc_has(set, name) ? SQLITE_OK : sc_deny(sc, what, table);
}

static int sc_pragma(scope_t *sc, const char *pragma, const char *arg, const char *dbname) {
    char name[SC_NAME_MAX];
    if (sc_fold(pragma, name, sizeof name) < 0)
        return sc_deny(sc, "pragma", pragma);
    if (dbname != NULL && sqlite3_stricmp(dbname, "main") != 0)
        return sc_deny(sc, "pragma", pragma);
    if (strcmp(name, "data_version") == 0 && arg == NULL)
        return SQLITE_OK;
    if (arg == NULL && sc_in(name, SC_PRAGMA_BARE))
        return sc->schema ? SQLITE_OK : sc_deny(sc, "pragma", pragma);
    if (arg != NULL && sc_in(name, SC_PRAGMA_NAMED)) {
        if (sc->schema)
            return SQLITE_OK;
        char target[SC_NAME_MAX];
        if (sc_fold(arg, target, sizeof target) >= 0 && sc_has(&sc->read, target))
            return SQLITE_OK;
    }
    return sc_deny(sc, "pragma", pragma);
}

static int scope_auth(void *p, int action, const char *a1, const char *a2, const char *dbname, const char *src) {
    scope_t *sc = p;
    (void)src;
    sc->ncalls++;
    switch (action) {
    case SQLITE_SELECT:
    case SQLITE_RECURSIVE:
        return SQLITE_OK;
    case SQLITE_FUNCTION:
        if (a2 && sqlite3_stricmp(a2, "load_extension") == 0)
            return sc_deny(sc, "function", a2);
        return SQLITE_OK;
    case SQLITE_READ:
        return a1 ? sc_read(sc, a1, a2, dbname) : sc_deny(sc, "read", NULL);
    case SQLITE_INSERT:
        return a1 ? sc_write(sc, &sc->ins, "insert", a1, dbname) : sc_deny(sc, "insert", NULL);
    case SQLITE_UPDATE:
        return a1 ? sc_write(sc, &sc->upd, "update", a1, dbname) : sc_deny(sc, "update", NULL);
    case SQLITE_DELETE:
        return a1 ? sc_write(sc, &sc->del, "delete", a1, dbname) : sc_deny(sc, "delete", NULL);
    case SQLITE_PRAGMA:
        return a1 ? sc_pragma(sc, a1, a2, dbname) : sc_deny(sc, "pragma", NULL);
    default: {
        char what[32];
        snprintf(what, sizeof what, "action %d", action);
        return sc_deny(sc, what, a1);
    }
    }
}

#ifdef SQLITE_ENABLE_PREUPDATE_HOOK
/* Every row the statement inserts, updates or deletes, by whatever route:
 * the statement itself, REPLACE conflict resolution (which the authorizer
 * is never asked about), a trigger, a foreign key action. This is what the
 * statement does, not what its text says, so the write lists mean exactly
 * what they say: no row is deleted without `delete` on its table. */
static void scope_row(void *p, sqlite3 *db, int op, const char *dbname, const char *table, sqlite3_int64 k1,
                      sqlite3_int64 k2) {
    scope_t *sc = p;
    (void)db;
    (void)k1;
    (void)k2;
    const sc_set *set = op == SQLITE_INSERT ? &sc->ins : op == SQLITE_UPDATE ? &sc->upd : &sc->del;
    const char *what = op == SQLITE_INSERT ? "insert" : op == SQLITE_UPDATE ? "update" : "delete";
    char name[SC_NAME_MAX];
    if (table == NULL || sc_fold(table, name, sizeof name) < 0 || dbname == NULL ||
        sqlite3_stricmp(dbname, "main") != 0 || !sc_has(set, name))
        sc_deny(sc, what, table);
}
#endif

/* Start enforcing. A scope with write lists runs its statement inside a
 * savepoint, so that a statement the row check refuses is undone whole. */
static int scope_begin(conn *wc, scope_t *sc, err_t *e) {
    if (sc == NULL)
        return 0;
    sc->savepoint = 0;
    if (sc->writes && wc->write) {
        sc->was_autocommit = sqlite3_get_autocommit(wc->db);
        int rc = sqlite3_exec(wc->db, "SAVEPOINT dblayer_scope", NULL, NULL, NULL);
        if (rc != SQLITE_OK) {
            err_sqlite(e, wc->db, rc);
            return -1;
        }
        sc->savepoint = 1;
#ifdef SQLITE_ENABLE_PREUPDATE_HOOK
        /* Before the statement is compiled: with a hook registered SQLite
         * deletes a replaced row explicitly instead of overwriting it. */
        sqlite3_preupdate_hook(wc->db, scope_row, sc);
#endif
    }
    sqlite3_set_authorizer(wc->db, scope_auth, sc);
    return 0;
}

/* Stop enforcing, after the statement is finalized. `failed`: it did not
 * complete, or the scope refused it. Returns -1 (with e set) if the
 * statement's changes could not be kept. */
static int scope_end(conn *wc, scope_t *sc, int failed, err_t *e) {
    if (sc == NULL)
        return 0;
    sqlite3_set_authorizer(wc->db, NULL, NULL);
    if (!sc->savepoint)
        return 0;
    sc->savepoint = 0;
#ifdef SQLITE_ENABLE_PREUPDATE_HOOK
    sqlite3_preupdate_hook(wc->db, NULL, NULL);
#endif
    int rc = SQLITE_OK;
    if (failed || sc->ndenied)
        sqlite3_exec(wc->db, "ROLLBACK TO dblayer_scope", NULL, NULL, NULL);
    rc = sqlite3_exec(wc->db, "RELEASE dblayer_scope", NULL, NULL, NULL);
    if (rc != SQLITE_OK) {
        /* In autocommit mode the release is the commit, and it failed. */
        if (!failed && !sc->ndenied && e)
            err_sqlite(e, wc->db, rc);
        if (sc->was_autocommit && !sqlite3_get_autocommit(wc->db))
            sqlite3_exec(wc->db, "ROLLBACK", NULL, NULL, NULL);
        return -1;
    }
    return 0;
}

/* A statement SQLite compiled without asking the authorizer anything
 * (VACUUM is one) is of a kind this code knows nothing about. */
static int scope_unseen(scope_t *sc, sqlite3_stmt *st) {
    if (sc == NULL || st == NULL || sc->ncalls > 0)
        return 0;
    sc_deny(sc, "statement", "the authorizer was not consulted about");
    return 1;
}

/* The error for a statement the scope refused. */
static void scope_error(scope_t *sc, err_t *e) {
    char *what = xstrndup(sc->denied, strlen(sc->denied));
    err_set(e, "ScopeDenied", "SQLITE_AUTH", "not allowed by scope: %s", what);
    free(what);
}

/* -- analyze: what would this statement touch? -------------------------------- */

typedef struct {
    int action;
    char *a[4]; /* arg1, arg2, schema, source (trigger or view) */
} an_op;

typedef struct {
    an_op *v;
    size_t n, cap;
    int overflow;
} an_rec;

#define AN_MAX_OPS 20000

static int an_same(const char *x, const char *y) {
    return (x == NULL && y == NULL) || (x && y && strcmp(x, y) == 0);
}

static int an_auth(void *p, int action, const char *a1, const char *a2, const char *dbname, const char *src) {
    an_rec *r = p;
    const char *in[4] = {a1, a2, dbname, src};
    for (size_t i = r->n; i-- > 0;) {
        const an_op *o = &r->v[i];
        if (o->action == action && an_same(o->a[0], in[0]) && an_same(o->a[1], in[1]) &&
            an_same(o->a[2], in[2]) && an_same(o->a[3], in[3]))
            return SQLITE_OK;
    }
    if (r->n >= AN_MAX_OPS) {
        r->overflow = 1;
        return SQLITE_DENY;
    }
    if (r->n == r->cap) {
        r->cap = r->cap ? r->cap * 2 : 32;
        r->v = realloc(r->v, r->cap * sizeof *r->v);
        if (r->v == NULL)
            abort();
    }
    an_op *o = &r->v[r->n++];
    o->action = action;
    for (int k = 0; k < 4; k++)
        o->a[k] = in[k] ? xstrndup(in[k], strlen(in[k])) : NULL;
    return SQLITE_OK;
}

static void an_free(an_rec *r) {
    for (size_t i = 0; i < r->n; i++)
        for (int k = 0; k < 4; k++)
            free(r->v[i].a[k]);
    free(r->v);
}

static const char *an_action_name(int action, char *buf, size_t n) {
    switch (action) {
    case SQLITE_CREATE_INDEX: return "create_index";
    case SQLITE_CREATE_TABLE: return "create_table";
    case SQLITE_CREATE_TEMP_INDEX: return "create_temp_index";
    case SQLITE_CREATE_TEMP_TABLE: return "create_temp_table";
    case SQLITE_CREATE_TEMP_TRIGGER: return "create_temp_trigger";
    case SQLITE_CREATE_TEMP_VIEW: return "create_temp_view";
    case SQLITE_CREATE_TRIGGER: return "create_trigger";
    case SQLITE_CREATE_VIEW: return "create_view";
    case SQLITE_DELETE: return "delete";
    case SQLITE_DROP_INDEX: return "drop_index";
    case SQLITE_DROP_TABLE: return "drop_table";
    case SQLITE_DROP_TEMP_INDEX: return "drop_temp_index";
    case SQLITE_DROP_TEMP_TABLE: return "drop_temp_table";
    case SQLITE_DROP_TEMP_TRIGGER: return "drop_temp_trigger";
    case SQLITE_DROP_TEMP_VIEW: return "drop_temp_view";
    case SQLITE_DROP_TRIGGER: return "drop_trigger";
    case SQLITE_DROP_VIEW: return "drop_view";
    case SQLITE_INSERT: return "insert";
    case SQLITE_PRAGMA: return "pragma";
    case SQLITE_READ: return "read";
    case SQLITE_SELECT: return "select";
    case SQLITE_TRANSACTION: return "transaction";
    case SQLITE_UPDATE: return "update";
    case SQLITE_ATTACH: return "attach";
    case SQLITE_DETACH: return "detach";
    case SQLITE_ALTER_TABLE: return "alter_table";
    case SQLITE_REINDEX: return "reindex";
    case SQLITE_ANALYZE: return "analyze";
    case SQLITE_CREATE_VTABLE: return "create_vtable";
    case SQLITE_DROP_VTABLE: return "drop_vtable";
    case SQLITE_FUNCTION: return "function";
    case SQLITE_SAVEPOINT: return "savepoint";
    case SQLITE_RECURSIVE: return "recursive";
    default:
        snprintf(buf, n, "action_%d", action);
        return buf;
    }
}
