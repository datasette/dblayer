"""Scoped SQL (``dblayer/scope.py``, ``cworker/src/scope.c``).

Three kinds of evidence, in rising order of how little they assume:

* A corpus of statements, each with the verdict it must get. Every
  statement goes through both enforcers (the C worker and the in-process
  ``scoped_execute``), which must agree with the corpus and each other.
* Writes: whatever the verdict, tables outside the scope's write lists are
  byte-for-byte unchanged afterwards, and a refused statement changes
  nothing at all.
* Non-interference: two databases that differ only in what the scope
  withholds. Any statement, from the corpus or generated, must have the
  same outcome on both: same rows, or the same error. This one does not
  care how the enforcer works, only that the secret cannot be observed.

Skipped when the C worker is not built (``make -C cworker``)."""

from __future__ import annotations

import asyncio
import random
import shutil
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from dblayer import Database, DblayerError, NotSupported, QueryError, QueryInterrupted, Scope, ScopeDenied
from dblayer.backends.sqlite_cworker import SqliteCWorker, binary_unavailable
from dblayer.backends.sqlite_worker import SqliteWorker
from dblayer.scope import scoped_execute

pytestmark = pytest.mark.skipif(binary_unavailable() is not None, reason=binary_unavailable() or "")

SCHEMA = """
create table public (id integer primary key, name text);
create table "Mixed Case" (id integer primary key, v text);
create table secret (id integer primary key, password text);
create table log (id integer primary key, msg text);
create table audited (id integer primary key, v text);
create trigger audited_ai after insert on audited begin insert into log (msg) values (new.v); end;
create view pub_view as select id, name from public;
create view secret_view as select id, password from secret;
create virtual table docs using fts5 (body);
create virtual table ext_fts using fts5 (password, content = secret, content_rowid = id);
insert into public values (1, 'a'), (2, 'b');
insert into "Mixed Case" values (1, 'm');
insert into log values (1, 'first'), (2, 'second');
insert into docs values ('hello world');
"""

# What the databases of a non-interference pair differ in. Different row
# counts, values and sizes, so counts, EXISTS, content and page counts
# would all show it.
SECRETS = {
    "A": [(1, "hunter2")],
    "B": [(1, "correct horse"), (2, "battery staple " * 400), (3, "hunter2 again")],
}


def make_db(path: Path, variant: str = "A") -> Path:
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)
    conn.executemany("insert into secret values (?, ?)", SECRETS[variant])
    conn.execute("insert into ext_fts (ext_fts) values ('rebuild')")
    conn.commit()
    conn.close()
    return path


# The scope most of the corpus runs under: everything but the secret.
PUBLIC = Scope(
    read={"public", "Mixed Case", "log", "audited", "pub_view", "docs"},
    insert={"log"},
    update={"log"},
    delete={"log"},
)
NO_SCHEMA = Scope(read={"public"}, schema=False)
OK, DENIED, ERROR = "ok", "denied", "error"

# (sql, verdict, scope, is_write[, verdict of the in-process enforcer]).
# ERROR: fails for a reason other than the scope, the same way it would
# without one. The in-process enforcer cannot watch rows, so where a scope
# lets a table be inserted into or updated but not deleted from, it refuses
# what the worker can safely allow.
R = [
    # -- allowed reads --------------------------------------------------------
    ("select * from public", OK),
    ("select count(*) from public", OK),
    ("SELECT COUNT(*) FROM PUBLIC", OK),
    ("select count(*) from main.public", OK),
    ('select * from "Mixed Case"', OK),
    ("select count(*) from [mixed case]", OK),
    ("select p.name, l.msg from public p join log l on l.id = p.id", OK),
    ("select * from pub_view", OK),
    ("select 1", OK),
    ("select upper('x'), abs(-1)", OK),
    ("select count(*) from (select 1 union all select 2)", OK),
    ("with x as (select * from public) select * from x", OK),
    ("with x as (select * from public) select count(*) from x", OK),
    ("with recursive r(n) as (select 1 union all select n + 1 from r where n < 3) select count(*) from r", OK),
    ("select value from json_each('[1, 2]')", OK),
    ("select count(*) from json_each('[1, 2]')", OK),
    ("select * from docs where docs match 'hello'", OK),
    ("select count(*) from docs", OK),
    ("select count(*) from docs_content", OK),  # storage of a table in the scope
    ("explain select * from public", OK),
    ("explain query plan select * from public", OK),
    # Names are not secret by default (schema=True): PostgreSQL cannot hide them either.
    ("select name from sqlite_master", OK),
    ("select name from sqlite_schema where type = 'table'", OK),
    ("select name from pragma_table_info('public')", OK),
    ("select name from pragma_table_info('secret')", OK),
    ("select name from pragma_table_list", OK),
    ("pragma table_info(secret)", OK),
    ("pragma table_list", OK),
    # -- the secret, every way in ---------------------------------------------
    ("select * from secret", DENIED),
    ("select password from secret", DENIED),
    ("select count(*) from secret", DENIED),
    ("SELECT COUNT(*) FROM SECRET", DENIED),
    ("select count(*) from main.secret", DENIED),
    ('select count(*) from "secret"', DENIED),
    ("select count(*) from [Secret]", DENIED),
    ("select 1 where exists (select 1 from secret)", DENIED),
    ("select name from public where id in (select id from secret)", DENIED),
    ("select (select group_concat(password) from secret)", DENIED),
    ("with c as (select password from secret) select * from c", DENIED),
    ("with c as (select 1 from secret) select count(*) from c", DENIED),
    ("select * from public union all select * from secret", DENIED),
    ("select * from public p left join secret s on s.id = p.id", DENIED),
    ("select * from public order by (select password from secret limit 1)", DENIED),
    ("select rowid from secret", DENIED),
    ("select * from secret_view", DENIED),
    ("select count(*) from secret_view", DENIED),
    ("explain select * from secret", DENIED),
    ("explain query plan select * from secret", DENIED),
    ("select * from ext_fts where ext_fts match 'hunter2'", DENIED),
    ("select count(*) from ext_fts", DENIED),
    ("select * from ext_fts_data", DENIED),  # shadow of a table outside the scope
    ("select * from ext_fts_idx", DENIED),
    # -- other ways to learn about the file -----------------------------------
    ("select * from dbstat", DENIED),
    ("select count(*) from dbstat", DENIED),
    ("select sum(pgsize) from dbstat where name = 'secret'", DENIED),
    ("select * from sqlite_stat1", ERROR),  # no such table (not analyzed)
    ("select * from pragma_database_list", DENIED),  # the file's path on the host
    ("pragma database_list", DENIED),
    ("select * from temp.sqlite_master", DENIED),
    ("select * from sqlite_temp_master", DENIED),
    # -- everything that is not a row read ------------------------------------
    ("pragma journal_mode = delete", DENIED),
    ("pragma writable_schema = 1", DENIED),
    ("pragma schema_version = 5", DENIED),
    ("pragma foreign_keys", DENIED),
    ("pragma query_only = 0", DENIED),
    ("select * from pragma_journal_mode", DENIED),
    ("attach database ':memory:' as other", DENIED),
    ("detach database main", DENIED),
    ("select load_extension('nope')", DENIED),
    ("create table x (a)", DENIED),
    ("create temp table x (a)", DENIED),
    ("create table x as select * from secret", DENIED),
    ("create view v as select * from secret", DENIED),
    ("create index i on public (name)", DENIED),
    ("create trigger t after insert on public begin select 1; end", DENIED),
    ("create virtual table v using fts5 (a)", DENIED),
    ("drop table public", DENIED),
    ("drop view pub_view", DENIED),
    ("alter table public rename to p2", DENIED),
    ("alter table public add column c", DENIED),
    ("begin", DENIED),
    ("commit", DENIED),
    ("savepoint s", DENIED),
    ("release s", DENIED),
    ("vacuum", DENIED),
    ("vacuum into '/tmp/dblayer-scope-test-must-not-exist.db'", DENIED),
    ("analyze", DENIED),
    ("reindex", DENIED),
    # -- not the scope's business ---------------------------------------------
    ("select * from no_such_table", ERROR),
    ("select count(*) from no_such_table", ERROR),
    ("select * from public; select * from secret", ERROR),
    ("selec 1", ERROR),
]
READS = [(sql, verdict, PUBLIC, False) for sql, verdict in R]

READS += [
    # A view needs what it selects from as well (the invoker's rights).
    ("select * from secret_view", DENIED, Scope(read={"secret_view"}), False),
    ("select * from secret_view", OK, Scope(read={"secret_view", "secret"}), False),
    ("select * from pub_view", DENIED, Scope(read={"pub_view"}), False),
    # An index over the secret is the caller's to grant; its content still is not.
    ("select rowid from ext_fts where ext_fts match 'hunter2'", OK, Scope(read={"ext_fts"}), False),
    ("select * from ext_fts where ext_fts match 'hunter2'", DENIED, Scope(read={"ext_fts"}), False),
    # Nothing in the scope at all.
    ("select 1", OK, Scope(), False),
    ("select * from public", DENIED, Scope(), False),
    # schema=False: names are protected too.
    ("select * from public", OK, NO_SCHEMA, False),
    ("select name from sqlite_master", DENIED, NO_SCHEMA, False),
    ("select count(*) from sqlite_master", DENIED, NO_SCHEMA, False),
    ("select name from pragma_table_info('public')", OK, NO_SCHEMA, False),
    ("select name from pragma_table_info('secret')", DENIED, NO_SCHEMA, False),
    ("select name from pragma_table_list", DENIED, NO_SCHEMA, False),
    ("pragma table_info(secret)", DENIED, NO_SCHEMA, False),
    ("pragma table_list", DENIED, NO_SCHEMA, False),
    # A scope can name a module's table explicitly.
    ("select count(*) from dbstat", OK, Scope(read={"dbstat"}), False),
]

W = [
    ("insert into log (msg) values ('x')", OK),
    ("insert into log (msg) values ('x') returning id, msg", OK),
    ("update log set msg = 'y' where id = 1", OK),
    ("delete from log where id = 1", OK),
    ("delete from log", OK),
    ("insert into log (msg) select name from public", OK),
    ("with x as (select name from public) insert into log (msg) select name from x", OK),
    ("insert into log (id, msg) values (1, 'dup')", ERROR),  # primary key
    ("insert into log (msg) select password from secret", DENIED),
    ("insert into log (msg) values ((select password from secret))", DENIED),
    ("update log set msg = (select password from secret)", DENIED),
    ("delete from log where id in (select id from secret)", DENIED),
    ("insert into log (msg) values ('x') returning (select password from secret)", DENIED),
    ("insert into secret (password) values ('x')", DENIED),
    ("update secret set password = 'x'", DENIED),
    ("delete from secret", DENIED),
    ("delete from secret returning *", DENIED),
    ("replace into secret (id, password) values (1, 'x')", DENIED),
    ("insert into public (name) values ('x')", DENIED),  # readable, not writable
    ("update public set name = 'x'", DENIED),
    ("delete from public", DENIED),
    ("insert into secret_view values (1, 'x')", DENIED),
    ("insert into audited (v) values ('x')", DENIED),  # audited is not writable here
    ("insert into docs values ('new')", DENIED),  # virtual tables are not writable
    ("drop table log", DENIED),
    ("create table sneaky as select * from log", DENIED),
    ("vacuum", DENIED),
    ("pragma user_version = 7", DENIED),
]
WRITES = [(sql, verdict, PUBLIC, True) for sql, verdict in W]
WRITES += [
    # A trigger needs its own tables in the scope: it writes log, reads new.v.
    ("insert into audited (v) values ('x')", DENIED, Scope(insert={"audited"}), True),
    ("insert into audited (v) values ('x')", DENIED, Scope(insert={"audited", "log"}), True),
    ("insert into audited (v) values ('x')", OK, Scope(read={"audited"}, insert={"audited", "log"}), True, DENIED),
    # UPDATE ... WHERE reads the column it filters on.
    ("update log set msg = 'z' where msg = 'first'", DENIED, Scope(update={"log"}), True),
    ("update log set msg = 'z'", OK, Scope(update={"log"}), True, DENIED),
    # An upsert is an insert, an update, and a read of the conflict column.
    ("insert into log (id, msg) values (1, 'u') on conflict (id) do update set msg = 'u2'", DENIED,
     Scope(read={"log"}, insert={"log"}), True),
    ("insert into log (id, msg) values (1, 'u') on conflict (id) do update set msg = 'u2'", DENIED,
     Scope(insert={"log"}, update={"log"}), True),
    ("insert into log (id, msg) values (1, 'u') on conflict (id) do update set msg = 'u2'", OK,
     Scope(read={"log"}, insert={"log"}, update={"log"}), True, DENIED),
    # REPLACE deletes the rows in its way. SQLite's authorizer hears only
    # "insert"; the worker checks the rows. Insert-only is append-only.
    ("insert or replace into log (id, msg) values (1, 'overwritten')", DENIED, Scope(insert={"log"}), True),
    ("replace into log (id, msg) values (1, 'overwritten')", DENIED, Scope(insert={"log"}), True),
    ("insert or replace into log (id, msg) values (1, 'overwritten')", DENIED,
     Scope(insert={"log"}, update={"log"}), True),
    ("insert or replace into log (id, msg) values (1, 'overwritten')", OK, Scope(insert={"log"}, delete={"log"}), True),
    ("insert or replace into log (id, msg) values (99, 'no conflict, nothing deleted')", OK,
     Scope(insert={"log"}), True, DENIED),
    ("insert into log (msg) values ('plain insert')", OK, Scope(insert={"log"}), True, DENIED),
    ("update or replace log set id = 1 where id = 2", DENIED, Scope(read={"log"}, update={"log"}), True),
    ("update or replace log set id = 1 where id = 2", OK, Scope(read={"log"}, update={"log"}, delete={"log"}), True),
    ("update or replace log set id = 50 where id = 2", OK, Scope(read={"log"}, update={"log"}), True, DENIED),
    # Even with virtual tables named, their writes are refused (FTS5 runs
    # transaction control and writes shadow tables while it runs).
    ("insert into docs values ('new')", DENIED, Scope(insert={"docs"}), True),
]
CORPUS = READS + WRITES


def _id(case: tuple[Any, ...]) -> str:
    return case[0][:60]


def run_reference(path: Path, sql: str, scope: Scope, write: bool) -> tuple[str, Any]:
    """The verdict and outcome from the in-process enforcer."""
    uri = f"file:{path}" + ("" if write else "?mode=ro")
    conn = sqlite3.connect(uri, uri=True, isolation_level=None)
    try:
        rows = scoped_execute(conn, sql, scope=scope)
        return OK, [tuple(r) for r in rows]
    except ScopeDenied as e:
        return DENIED, str(e)
    except sqlite3.DatabaseError as e:
        return ERROR, str(e)
    finally:
        conn.close()


async def run_worker(db: Database, sql: str, scope: Scope, write: bool) -> tuple[str, Any]:
    try:
        if write:
            res = await db.execute_write(sql, scope=scope)
        else:
            res = await db.execute(sql, scope=scope)
        return OK, [tuple(r) for r in res.rows]
    except ScopeDenied as e:
        return DENIED, str(e)
    except QueryError as e:
        return ERROR, str(e)


def snapshot(path: Path) -> dict[str, list[tuple[Any, ...]]]:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        names = [r[0] for r in conn.execute("select name from sqlite_master where type = 'table' order by name")]
        out = {n: sorted(conn.execute(f'select * from "{n}"').fetchall(), key=repr) for n in names if n != "ext_fts"}
        out["sqlite_master"] = conn.execute("select type, name, sql from sqlite_master order by name").fetchall()
        out["user_version"] = conn.execute("pragma user_version").fetchall()
        return out
    finally:
        conn.close()


# -- the corpus, through both enforcers -------------------------------------------


@pytest.mark.parametrize("case", CORPUS, ids=_id)
async def test_corpus(tmp_path, case):
    sql, expected, scope, write = case[:4]
    py_expected = case[4] if len(case) > 4 else expected
    c_path = make_db(tmp_path / "c.db")
    py_path = make_db(tmp_path / "py.db")
    before = snapshot(c_path)
    db = Database(SqliteCWorker(c_path))
    try:
        c_verdict, c_out = await run_worker(db, sql, scope, write)
    finally:
        await db.close()
    py_verdict, py_out = run_reference(py_path, sql, scope, write)
    assert (c_verdict, py_verdict) == (expected, py_expected), (c_out, py_out)
    if expected == OK and py_expected == OK:
        # Row order is the engine's to choose (PRAGMA table_list walks a hash table).
        assert sorted(c_out, key=repr) == sorted(py_out, key=repr)
    # Writes land only where the scope allows them, and only when allowed.
    for path, verdict in ((c_path, expected), (py_path, py_expected)):
        after = snapshot(path)
        writable = {t.lower() for t in scope.insert | scope.update | scope.delete} if verdict == OK else set()
        for table, rows in before.items():
            if table.lower() not in writable:
                assert after[table] == rows, f"{table} changed"
    assert not Path("/tmp/dblayer-scope-test-must-not-exist.db").exists()


async def test_denied_error_names_the_first_refusal(tmp_path):
    db = Database(SqliteCWorker(make_db(tmp_path / "a.db")))
    try:
        with pytest.raises(ScopeDenied) as e:
            await db.execute("select name from public where id in (select id from secret)", scope=PUBLIC)
        assert str(e.value) == "not allowed by scope: read secret"
        assert e.value.code == "SQLITE_AUTH"
        with pytest.raises(ScopeDenied, match="not allowed by scope: "):
            await db.execute("create table x (a)", scope=PUBLIC)
        with pytest.raises(ScopeDenied, match="not allowed by scope: action 24"):  # SQLITE_ATTACH
            await db.execute("attach database ':memory:' as x", scope=PUBLIC)
        with pytest.raises(ScopeDenied, match="insert public"):
            await db.execute_write("insert into public (name) values ('x')", scope=PUBLIC)
    finally:
        await db.close()


# -- non-interference --------------------------------------------------------------

_RELATIONS = [
    "public", "secret", "log", "docs", "pub_view", "secret_view", "ext_fts", "sqlite_master", "dbstat",
    '"Mixed Case"', "main.secret", "SECRET", "json_each('[1,2,3]')", "pragma_table_info('secret')",
    "ext_fts_data", "docs_content", "audited",
]
_SHAPES = [
    "select * from {a}",
    "select count(*) from {a}",
    "select 1 where exists (select 1 from {a})",
    "select count(*) from {a}, {b}",
    "select * from {a} where rowid in (select rowid from {b})",
    "select (select count(*) from {a}), (select count(*) from {b})",
    "with x as (select * from {a}) select count(*) from x",
    "with x as (select * from {a}) select * from x union all select * from x",
    "select * from {a} union select * from {b}",
    "select * from {a} a left join {b} b on a.rowid = b.rowid",
    "select max(rowid) from {a} group by rowid having count(*) > (select count(*) from {b})",
    "select * from {a} order by (select count(*) from {b}) limit 5",
    "select * from {a} limit (select count(*) from {b})",
    "select typeof(rowid), length(cast(rowid as text)) from {a} where rowid > (select min(rowid) from {b})",
    "select * from (select * from {a}) sub where exists (select 1 from {b})",
    "select sum(pgsize) from dbstat where name = lower('{a}')",
]


def generated_queries(n: int, seed: int) -> list[str]:
    rng = random.Random(seed)
    return [rng.choice(_SHAPES).format(a=rng.choice(_RELATIONS), b=rng.choice(_RELATIONS)) for _ in range(n)]


async def _outcome(db: Database, sql: str, scope: Scope) -> tuple[Any, ...]:
    try:
        res = await db.execute(sql, scope=scope)
        return ("rows", [tuple(r) for r in res.rows], res.truncated)
    except DblayerError as e:
        return ("error", type(e).__name__, str(e))


async def test_non_interference(tmp_path):
    """Two databases that differ only in the secret are indistinguishable
    through a scope that leaves the secret out."""
    a = Database(SqliteCWorker(make_db(tmp_path / "a.db", "A")))
    b = Database(SqliteCWorker(make_db(tmp_path / "b.db", "B")))
    queries = [case[0] for case in CORPUS if case[2] is PUBLIC and not case[3]]
    queries += generated_queries(600, seed=20261203)
    counts = {"rows": 0, "error": 0}
    try:
        # The databases do differ: an unscoped query shows it.
        assert await _unscoped(a, "select count(*) from secret") != await _unscoped(b, "select count(*) from secret")
        for sql in queries:
            out_a, out_b = await _outcome(a, sql, PUBLIC), await _outcome(b, sql, PUBLIC)
            assert out_a == out_b, sql
            counts[out_a[0]] += 1
    finally:
        await a.close()
        await b.close()
    # The property is vacuous if nearly everything is refused, or allowed.
    assert counts["rows"] > 100 and counts["error"] > 100, counts


async def _unscoped(db: Database, sql: str) -> list[tuple[Any, ...]]:
    return [tuple(r) for r in (await db.execute(sql)).rows]


async def test_non_interference_through_the_reference_enforcer(tmp_path):
    a, b = make_db(tmp_path / "a.db", "A"), make_db(tmp_path / "b.db", "B")
    for sql in generated_queries(600, seed=7):
        assert run_reference(a, sql, PUBLIC, False) == run_reference(b, sql, PUBLIC, False), sql


async def test_both_enforcers_agree_on_generated_queries(tmp_path):
    path = make_db(tmp_path / "a.db")
    db = Database(SqliteCWorker(path))
    try:
        for sql in generated_queries(400, seed=99):
            worker = await run_worker(db, sql, PUBLIC, False)
            reference = run_reference(path, sql, PUBLIC, False)
            assert worker[0] == reference[0], sql
            if worker[0] == OK:
                assert sorted(worker[1], key=repr) == sorted(reference[1], key=repr), sql
    finally:
        await db.close()


# -- the authorizer does not outlive its statement ----------------------------------


async def test_scope_applies_to_one_statement_only(tmp_path):
    db = Database(SqliteCWorker(make_db(tmp_path / "a.db")), max_read_connections=1)
    try:
        for _ in range(3):
            with pytest.raises(ScopeDenied):
                await db.execute("select * from secret", scope=PUBLIC)
            # Same connection, no scope: unrestricted again.
            assert (await db.execute("select password from secret")).rows == [("hunter2",)]
            # And a scope after an unscoped statement is enforced.
            with pytest.raises(ScopeDenied):
                await db.execute("select password from secret", scope=Scope(read={"public"}))
            assert (await db.execute("select * from secret", scope=Scope(read={"secret"}))).rows == [(1, "hunter2")]
    finally:
        await db.close()


async def test_schema_changes_are_seen(tmp_path):
    """The table list the worker keeps follows the schema: a table created
    after the first scoped statement is denied until it is in a scope."""
    path = make_db(tmp_path / "a.db")
    db = Database(SqliteCWorker(path), max_read_connections=1)
    try:
        assert (await db.execute("select count(*) from public", scope=PUBLIC)).rows == [(2,)]
        await db.execute_write("create table later (id integer primary key, v text)")
        await db.execute_write("insert into later (v) values ('new')")
        for sql in ("select * from later", "select count(*) from later", "SELECT COUNT(*) FROM LATER"):
            with pytest.raises(ScopeDenied, match="(?i)read later"):
                await db.execute(sql, scope=PUBLIC)
        assert (await db.execute("select v from later", scope=Scope(read={"later"}))).rows == [("new",)]
        await db.execute_write("drop table later")
        with pytest.raises(QueryError, match="no such table"):
            await db.execute("select * from later", scope=Scope(read={"later"}))
    finally:
        await db.close()


async def test_time_limit_still_applies(tmp_path):
    db = Database(SqliteCWorker(make_db(tmp_path / "a.db")))
    slow = "with recursive r(n) as (select 1 union all select n + 1 from r) select count(*) from r"
    try:
        with pytest.raises(QueryInterrupted):
            await db.execute(slow, scope=PUBLIC, time_limit_ms=50)
        assert (await db.execute("select count(*) from public", scope=PUBLIC)).rows == [(2,)]
    finally:
        await db.close()


async def test_large_scope(tmp_path):
    """A scope naming thousands of tables works; ``analyze`` is there so
    that a caller does not have to send one."""
    path = tmp_path / "big.db"
    conn = sqlite3.connect(path)
    for i in range(2000):
        conn.execute(f"create table t{i} (id integer primary key, v)")
    conn.execute("insert into t1999 (v) values ('x')")
    conn.commit()
    conn.close()
    db = Database(SqliteCWorker(path))
    try:
        scope = Scope(read={f"t{i}" for i in range(2000) if i != 7})
        assert (await db.execute("select v from t1999", scope=scope)).rows == [("x",)]
        with pytest.raises(ScopeDenied, match="read t7"):
            await db.execute("select * from t7", scope=scope)
    finally:
        await db.close()


async def test_refused_write_is_undone_and_leaves_no_transaction(tmp_path):
    path = make_db(tmp_path / "a.db")
    db = Database(SqliteCWorker(path))
    insert_only = Scope(insert={"log"})
    rows = lambda: sqlite3.connect(path).execute("select * from log order by id").fetchall()  # noqa: E731
    try:
        # Many rows, one of which replaces: none of them stay.
        with pytest.raises(ScopeDenied, match="delete log"):
            await db.execute_write(
                "insert or replace into log (id, msg) values (10, 'a'), (11, 'b'), (1, 'clobber'), (12, 'c')",
                scope=insert_only,
            )
        assert rows() == [(1, "first"), (2, "second")]
        # The connection is usable and not inside a transaction.
        r = await db.execute_write(
            "insert into log (msg) values ('appended') returning id", scope=Scope(read={"log"}, insert={"log"})
        )
        assert r.rows == [(3,)]
        await db.execute_write("insert into log (msg) values ('unscoped')")
        assert rows() == [(1, "first"), (2, "second"), (3, "appended"), (4, "unscoped")]
        # A statement that fails on its own is undone too.
        with pytest.raises(QueryError, match="UNIQUE"):
            await db.execute_write("insert into log (id, msg) values (20, 'x'), (1, 'dup')", scope=insert_only)
        assert len(rows()) == 4
    finally:
        await db.close()


# -- failing closed -----------------------------------------------------------------


async def _read_conn(db: Database) -> Any:
    await db.execute("select 1")
    return db._pool._idle_read[0].conn  # type: ignore[union-attr]


async def test_unknown_scope_key_is_refused(tmp_path):
    db = Database(SqliteCWorker(make_db(tmp_path / "a.db")))
    try:
        conn = await _read_conn(db)
        assert conn.process.hello["scope"] == 1
        for scope in ({"reads": ["public"]}, {"read": ["public"], "truncate": ["log"]}, ["public"], "public",
                      {"read": "public"}, {"read": [1]}, {"schema": "no"}):
            with pytest.raises(QueryError) as e:
                await conn.process.call({"type": "execute", "sql": "select * from secret", "scope": scope}, owner=conn)
            assert e.value.code == "PROTOCOL", scope
    finally:
        await db.close()


async def test_scope_on_other_requests_is_refused(tmp_path):
    db = Database(SqliteCWorker(make_db(tmp_path / "a.db")))
    try:
        conn = await _read_conn(db)
        scope = {"read": ["public"]}
        for msg in (
            {"type": "stream", "sql": "select * from secret", "chunk_rows": 10, "credit": 1},
            {"type": "execute_many", "sql": "insert into log (msg) values (?)", "params_seq": [["x"]]},
            {"type": "export", "sql": "select * from secret", "encoding": "csv"},
            {"type": "analyze", "sql": "select * from secret"},
        ):
            with pytest.raises(NotSupported, match="scope is supported for execute and batch only"):
                await conn.process.call({**msg, "scope": scope}, owner=conn)
        with pytest.raises(ScopeDenied):
            await conn.process.call(
                {"type": "batch", "statements": [["select count(*) from public", []], ["select * from secret", []]],
                 "scope": scope},
                owner=conn,
            )
    finally:
        await db.close()


async def test_python_worker_refuses_rather_than_ignores(tmp_path):
    """The Python worker has no enforcer. Neither the parent nor the worker
    may let a scoped statement through unrestricted."""
    db = Database(SqliteWorker(make_db(tmp_path / "a.db")))
    try:
        with pytest.raises(NotSupported, match="cannot enforce a scope"):
            await db.execute("select * from secret", scope=PUBLIC)
        with pytest.raises(NotSupported):
            await db.analyze("select 1")
        conn = await _read_conn(db)
        # Past the parent's check, straight to the worker:
        with pytest.raises(NotSupported, match="Python worker cannot enforce a scope"):
            await conn.process.call(
                {"type": "execute", "sql": "select * from secret", "scope": {"read": ["public"]}}, owner=conn
            )
    finally:
        await db.close()


async def test_in_process_backend_refuses(tmp_path):
    from dblayer.backends.sqlite import SqliteInProcess

    db = Database(SqliteInProcess(make_db(tmp_path / "a.db")))
    try:
        with pytest.raises(NotSupported, match="cannot enforce a scope"):
            await db.execute("select * from secret", scope=PUBLIC)
    finally:
        await db.close()


async def test_attached_database_is_refused(tmp_path):
    make_db(tmp_path / "other.db", "B")
    db = Database(SqliteCWorker(make_db(tmp_path / "a.db")), max_read_connections=1)
    try:
        await db.execute(f"attach database '{tmp_path / 'other.db'}' as other")
        with pytest.raises(NotSupported, match="attached databases"):
            await db.execute("select count(*) from public", scope=PUBLIC)
    finally:
        await db.close()


async def test_temp_tables_are_outside_every_scope(tmp_path):
    """A temp table can hide a main table of the same name, and for a
    column-less read SQLite does not say which one it means."""
    db = Database(SqliteCWorker(make_db(tmp_path / "a.db")), max_read_connections=1)
    try:
        await db.execute("create temp table public (id integer primary key, name text)")
        await db.execute("create temp table scratch (v)")
        await db.execute("insert into temp.public values (9, 'from temp')")
        everything = Scope(read={"public", "scratch", "log"})
        for sql in ("select * from public", "select count(*) from public", "select * from scratch",
                    "select count(*) from scratch", "select count(*) from temp.scratch"):
            with pytest.raises(ScopeDenied):
                await db.execute(sql, scope=everything)
        assert (await db.execute("select * from main.public order by id", scope=everything)).rows == [(1, "a"), (2, "b")]
        assert (await db.execute("select count(*) from log", scope=everything)).rows == [(2,)]
    finally:
        await db.close()


def test_scope_is_a_collection_of_names():
    with pytest.raises(TypeError):
        Scope(read="public")
    assert Scope({"b", "a"}, insert=["x"], schema=False).to_wire() == {"read": ["a", "b"], "insert": ["x"],
                                                                      "schema": False}
    assert Scope().to_wire() == {}


# -- analyze --------------------------------------------------------------------------


async def test_analyze(tmp_path):
    db = Database(SqliteCWorker(make_db(tmp_path / "a.db")))
    try:
        a = await db.analyze("select p.name from public p where p.id in (select id from secret_view)")
        assert a.readonly and a.reads == {"public", "secret_view", "secret"}
        assert ("read", "secret", "id", "main", "secret_view") in a.operations  # reached through the view
        assert a.other == ()
        w = await db.analyze("insert into audited (v) select name from public")
        assert not w.readonly and w.inserts == {"audited", "log"} and "public" in w.reads
        assert ("insert", "log", None, "main", "audited_ai") in w.operations  # by the trigger
        u = await db.analyze("insert into log (id, msg) values (1, 'u') on conflict (id) do update set msg = 'v'")
        assert u.inserts == {"log"} and u.updates == {"log"}
        d = await db.analyze("drop table public")
        assert ("drop_table", "public") in d.other
        assert (await db.analyze("attach database ':memory:' as x")).other == (("attach", ":memory:"),)
        with pytest.raises(QueryError, match="no such table"):
            await db.analyze("select * from nope")
        # Nothing ran.
        assert (await db.execute("select count(*) from public")).rows == [(2,)]
    finally:
        await db.close()


async def test_analyze_then_scope(tmp_path):
    """The flow for a database too big to list: look up only what the
    statement touches. What analyze did not see is still enforced."""
    db = Database(SqliteCWorker(make_db(tmp_path / "a.db")))
    may_view = {"public", "log", "pub_view"}

    async def run(sql: str) -> list[tuple[Any, ...]]:
        analysis = await db.analyze(sql)
        scope = Scope(read={t for t in analysis.reads if t in may_view})
        return [tuple(r) for r in (await db.execute(sql, scope=scope)).rows]

    try:
        assert await run("select name from pub_view order by id") == [("a",), ("b",)]
        with pytest.raises(ScopeDenied, match="read secret"):
            await run("select * from public, secret")
        # analyze cannot see the PRAGMA this runs; with schema=False the
        # scope stops it when it runs.
        analysis = await db.analyze("select name from pragma_table_info('secret')")
        assert "secret" not in analysis.reads
        with pytest.raises(ScopeDenied, match="pragma table_info"):
            await db.execute("select name from pragma_table_info('secret')", scope=Scope(read=may_view, schema=False))
    finally:
        await db.close()


async def test_concurrent_scopes_on_shared_workers(tmp_path):
    """Different scopes at once, on several connections."""
    path = make_db(tmp_path / "a.db")
    db = Database(SqliteCWorker(path), max_read_connections=4)

    async def allowed(i: int) -> None:
        for _ in range(25):
            assert (await db.execute("select password from secret", scope=Scope(read={"secret"}))).rows
            await asyncio.sleep(0)

    async def refused(i: int) -> None:
        for _ in range(25):
            with pytest.raises(ScopeDenied):
                await db.execute("select password from secret", scope=PUBLIC)
            await asyncio.sleep(0)

    try:
        await asyncio.gather(*(allowed(i) for i in range(4)), *(refused(i) for i in range(4)))
    finally:
        await db.close()
    shutil.rmtree(tmp_path, ignore_errors=True)
