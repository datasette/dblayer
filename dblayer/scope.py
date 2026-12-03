"""Scoped SQL (prototype): untrusted SQL that can touch only named tables.

A ``Scope`` is plain data: the tables a statement may read, insert into,
update and delete from. It is deny-by-default. A backend that supports it
enforces it inside the engine while the statement is compiled *and* while
it runs, so nothing is decided from the SQL text::

    scope = Scope(read={"dogs", "breeds"})
    await db.execute("select * from dogs join breeds using (breed_id)", scope=scope)
    await db.execute("select * from secrets", scope=scope)   # ScopeDenied

``Database.analyze(sql)`` is the other half. It compiles a statement
without running it and reports what it would touch, so a caller with ten
thousand tables can check permissions for the three a statement names and
pass just those as the scope, instead of sending every table it may see::

    analysis = await db.analyze(sql)
    allowed = {t for t in analysis.reads if await may_view(actor, t)}
    await db.execute(sql, scope=Scope(read=allowed))

The scope is enforced whatever ``analyze`` said: a table missing from it
is refused when the statement runs.

Two enforcers share this format and the corpus in
``tests/worker/test_scope.py``: the C worker (``cworker/src/scope.c``), and
``scoped_execute`` here, for a ``sqlite3`` connection in this process.

What a scope does not cover, on purpose:

* Table and column *names*. ``schema=True`` (the default) leaves
  ``sqlite_master`` and the introspection pragmas readable; row contents
  are what is protected. ``schema=False`` closes those too.
* What the schema's author set up: a view exposes what it selects (reading
  it needs the tables under it as well), and a trigger needs its own
  tables to be in the scope.
* SQL functions, including any an extension added (``load_extension``
  itself is refused).
* Anything but row reads and writes in schema ``main``: DDL, ``ATTACH``,
  transaction control, temp and attached tables, writes to virtual tables.

Writes are checked row by row. SQLite's authorizer is asked about the
statement, not about what it does: ``INSERT OR REPLACE`` deletes the rows
in its way and the authorizer hears only ``insert``. The C worker therefore
also checks every row the statement inserts, updates or deletes (through
REPLACE, a trigger or a foreign key action alike) and undoes the whole
statement if one is outside the scope, so ``insert`` alone can never
remove or overwrite a row. ``scoped_execute`` here cannot see rows
(``sqlite3`` has no pre-update hook), so it is stricter instead: an INSERT
or UPDATE needs ``delete`` on its table as well.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from .errors import ScopeDenied

__all__ = ["Scope", "Analysis", "scoped_execute"]

SCOPE_VERSION = 1


def _names(names: Iterable[str] | None) -> frozenset[str]:
    if names is None:
        return frozenset()
    if isinstance(names, str):
        raise TypeError("a scope takes a collection of table names, not one string")
    return frozenset(names)


@dataclass(frozen=True, slots=True)
class Scope:
    read: frozenset[str] = frozenset()
    insert: frozenset[str] = frozenset()
    update: frozenset[str] = frozenset()
    delete: frozenset[str] = frozenset()
    schema: bool = True

    def __init__(
        self,
        read: Iterable[str] | None = None,
        *,
        insert: Iterable[str] | None = None,
        update: Iterable[str] | None = None,
        delete: Iterable[str] | None = None,
        schema: bool = True,
    ) -> None:
        object.__setattr__(self, "read", _names(read))
        object.__setattr__(self, "insert", _names(insert))
        object.__setattr__(self, "update", _names(update))
        object.__setattr__(self, "delete", _names(delete))
        object.__setattr__(self, "schema", bool(schema))

    def to_wire(self) -> dict[str, Any]:
        msg: dict[str, Any] = {}
        for key in ("read", "insert", "update", "delete"):
            names = getattr(self, key)
            if names:
                msg[key] = sorted(names)
        if not self.schema:
            msg["schema"] = False
        return msg


@dataclass(frozen=True, slots=True)
class Analysis:
    """What compiling a statement asked SQLite's authorizer about.

    ``operations`` are ``(action, arg1, arg2, schema, source)`` as SQLite
    reported them; ``source`` is the view or trigger an access came from.
    """

    operations: tuple[tuple[str, str | None, str | None, str | None, str | None], ...]
    readonly: bool = True

    def _tables(self, action: str) -> frozenset[str]:
        return frozenset(op[1] for op in self.operations if op[0] == action and op[1] is not None)

    @property
    def reads(self) -> frozenset[str]:
        return self._tables("read")

    @property
    def inserts(self) -> frozenset[str]:
        return self._tables("insert")

    @property
    def updates(self) -> frozenset[str]:
        return self._tables("update")

    @property
    def deletes(self) -> frozenset[str]:
        return self._tables("delete")

    @property
    def other(self) -> tuple[tuple[str, str | None], ...]:
        """Everything a scope can never allow: DDL, ATTACH, pragmas, ..."""
        skip = {"read", "insert", "update", "delete", "select", "function", "recursive"}
        return tuple(dict.fromkeys((op[0], op[1]) for op in self.operations if op[0] not in skip))

    @classmethod
    def from_wire(cls, result: Mapping[str, Any]) -> "Analysis":
        return cls(tuple(tuple(op) for op in result["operations"]), bool(result.get("readonly", True)))


# -- the in-process enforcer -----------------------------------------------------
#
# The same rules as cworker/src/scope.c, for a sqlite3.Connection. Keep the
# two in step: tests/worker/test_scope.py runs one corpus through both.

_FOLD = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")
_MAIN, _OTHER, _VIRTUAL, _SHADOW, _MODULE = 1, 2, 4, 8, 16
_TABLE = _MAIN | _OTHER
_PRAGMA_NAMED = frozenset(
    {"table_info", "table_xinfo", "index_list", "index_info", "index_xinfo", "foreign_key_list", "table_list"}
)
_PRAGMA_BARE = frozenset(
    {
        "data_version", "function_list", "collation_list", "module_list", "pragma_list",
        "table_list", "schema_version", "page_count", "page_size", "freelist_count", "encoding",
        "compile_options", "application_id", "user_version",
    }
)
_TABLE_FUNCTIONS = frozenset({"json_each", "json_tree", "jsonb_each", "jsonb_tree", "generate_series"})


def _fold(name: str) -> str:
    return name.translate(_FOLD)


def _table_flags(conn: sqlite3.Connection) -> dict[str, int]:
    flags: dict[str, int] = {}
    for schema, name, kind, *_ in conn.execute("pragma table_list").fetchall():
        f = _OTHER
        if schema.lower() == "main":
            f = _MAIN | {"virtual": _VIRTUAL, "shadow": _SHADOW}.get(kind, 0)
        key = _fold(name)
        flags[key] = flags.get(key, 0) | f
    # Module names tell `count(*) from dbstat` (an eponymous virtual table)
    # from `count(*)` over a CTE: the authorizer is told the same for both.
    for (name,) in conn.execute("pragma module_list").fetchall():
        key = _fold(name)
        flags[key] = flags.get(key, 0) | _MODULE
    return flags


@dataclass(slots=True)
class _Enforcer:
    read: frozenset[str]
    insert: frozenset[str]
    update: frozenset[str]
    delete: frozenset[str]
    schema: bool
    flags: dict[str, int]
    denied: list[str] = field(default_factory=list)
    calls: int = 0

    def _deny(self, what: str, obj: str | None) -> int:
        self.denied.append(what if obj is None else f"{what} {obj}")
        return sqlite3.SQLITE_DENY

    def _read(self, table: str, dbname: str | None) -> int:
        name = _fold(table)
        if dbname is not None and dbname.lower() != "main":
            return self._deny("read", table)
        if name in ("sqlite_master", "sqlite_schema"):
            return sqlite3.SQLITE_OK if self.schema else self._deny("read", table)
        flags = self.flags.get(name, 0)
        if dbname is None:
            if flags & _OTHER:
                return self._deny("read", table)
            if flags == 0:
                return sqlite3.SQLITE_OK  # no table and no module of that name: a CTE
        if name in self.read:
            return sqlite3.SQLITE_OK
        if flags & _SHADOW:
            owner = name.rpartition("_")[0]
            if owner in self.read and self.flags.get(owner, 0) & _VIRTUAL:
                return sqlite3.SQLITE_OK
            return self._deny("read", table)
        if not flags & _TABLE:
            if name in _TABLE_FUNCTIONS:
                return sqlite3.SQLITE_OK
            if name.startswith("pragma_") and (name[7:] in _PRAGMA_NAMED or name[7:] in _PRAGMA_BARE):
                return sqlite3.SQLITE_OK
        return self._deny("read", table)

    def _write(self, names: frozenset[str], what: str, table: str, dbname: str | None) -> int:
        if dbname is None or dbname.lower() != "main" or _fold(table) not in names:
            return self._deny(what, table)
        if what != "delete" and _fold(table) not in self.delete:
            # INSERT OR REPLACE and UPDATE OR REPLACE delete rows without
            # the authorizer being told, and sqlite3 cannot watch the rows.
            return self._deny("delete", table)
        return sqlite3.SQLITE_OK

    def _pragma(self, pragma: str, arg: str | None, dbname: str | None) -> int:
        name = _fold(pragma)
        if dbname is not None and dbname.lower() != "main":
            return self._deny("pragma", pragma)
        if name == "data_version" and arg is None:
            return sqlite3.SQLITE_OK
        if arg is None and name in _PRAGMA_BARE:
            return sqlite3.SQLITE_OK if self.schema else self._deny("pragma", pragma)
        if arg is not None and name in _PRAGMA_NAMED and (self.schema or _fold(arg) in self.read):
            return sqlite3.SQLITE_OK
        return self._deny("pragma", pragma)

    def __call__(self, action: int, a1: str | None, a2: str | None, dbname: str | None, src: str | None) -> int:
        self.calls += 1
        if action in (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_RECURSIVE):
            return sqlite3.SQLITE_OK
        if action == sqlite3.SQLITE_FUNCTION:
            if a2 is not None and a2.lower() == "load_extension":
                return self._deny("function", a2)
            return sqlite3.SQLITE_OK
        if a1 is None:
            return self._deny(f"action {action}", None)
        if action == sqlite3.SQLITE_READ:
            return self._read(a1, dbname)
        if action == sqlite3.SQLITE_INSERT:
            return self._write(self.insert, "insert", a1, dbname)
        if action == sqlite3.SQLITE_UPDATE:
            return self._write(self.update, "update", a1, dbname)
        if action == sqlite3.SQLITE_DELETE:
            return self._write(self.delete, "delete", a1, dbname)
        if action == sqlite3.SQLITE_PRAGMA:
            return self._pragma(a1, a2, dbname)
        return self._deny(f"action {action}", a1)


def scoped_execute(conn: sqlite3.Connection, sql: str, params: Any = (), *, scope: Scope) -> list[Any]:
    """Run one statement on ``conn`` under ``scope`` and return its rows.

    The connection must not be in use by another thread. Installing the
    authorizer expires SQLite's prepared statements, so a statement the
    connection has cached is compiled, and authorized, again.
    """
    if any(row[1] not in ("main", "temp") for row in conn.execute("pragma database_list").fetchall()):
        raise ScopeDenied("scope cannot be used on a connection with attached databases", "SQLITE_AUTH")
    enforcer = _Enforcer(
        read=frozenset(map(_fold, scope.read)),
        insert=frozenset(map(_fold, scope.insert)),
        update=frozenset(map(_fold, scope.update)),
        delete=frozenset(map(_fold, scope.delete)),
        schema=scope.schema,
        flags=_table_flags(conn),
    )
    conn.set_authorizer(enforcer)
    try:
        # sqlite3 compiles and runs in one call, so find out first whether
        # SQLite consults the authorizer about this statement at all
        # (VACUUM: no). EXPLAIN compiles it and runs nothing. If the SQL
        # is itself an EXPLAIN this fails, and the statement is harmless.
        try:
            conn.execute("EXPLAIN " + sql, params).fetchall()
        except sqlite3.DatabaseError:
            pass
        else:
            if enforcer.calls == 0:
                enforcer._deny("statement", "the authorizer was not consulted about")
        if enforcer.denied:
            raise sqlite3.DatabaseError("not authorized")
        rows = conn.execute(sql, params).fetchall()
    except sqlite3.DatabaseError as exc:
        if enforcer.denied:
            raise ScopeDenied(f"not allowed by scope: {enforcer.denied[0]}", "SQLITE_AUTH") from exc
        raise
    finally:
        conn.set_authorizer(None)
    if enforcer.denied:
        raise ScopeDenied(f"not allowed by scope: {enforcer.denied[0]}", "SQLITE_AUTH")
    return rows
