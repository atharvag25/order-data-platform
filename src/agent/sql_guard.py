"""Validate generated SQL before it reaches Athena.

Tables, columns and PII flags come from docs/data_dictionary.md.
The byte-scan limit is enforced by the Athena workgroup, not here.
"""
from pathlib import Path

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

DATABASE = "order_platform_gold"
MAX_ROWS = 200
DICTIONARY = Path(__file__).resolve().parents[2] / "docs" / "data_dictionary.md"


class Blocked(ValueError):
    """The query is not allowed; the message is the reason."""


def load_schema(path: Path = DICTIONARY):
    """Return ({table: {columns}}, {pii columns})."""
    tables, pii, table = {}, set(), None
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("## "):
            table = line[3:].strip()
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) == 4 and cells[2] in ("yes", "no"):
            tables.setdefault(table, set()).add(cells[0])
            if cells[2] == "yes":
                pii.add(cells[0])
    return tables, pii


TABLES, PII = load_schema()


def _require(condition, reason: str) -> None:
    if not condition:
        raise Blocked(reason)


def _pii_use_allowed(column: exp.Column) -> bool:
    """PII may be counted distinct, grouped, partitioned or joined on, never returned."""
    parent = column.parent
    if isinstance(parent, exp.Distinct):
        return isinstance(parent.parent, exp.Count)
    if isinstance(parent, exp.Group):
        return True
    if isinstance(parent, exp.Window):
        return column.arg_key == "partition_by"
    if isinstance(parent, exp.EQ):
        other = parent.right if column.arg_key == "this" else parent.left
        if not (isinstance(other, exp.Column) and other.name.lower() in PII):
            return False
        node = parent
        while isinstance(node.parent, (exp.And, exp.Paren)):
            node = node.parent
        return isinstance(node.parent, exp.Join) and node.arg_key == "on"
    return False


def guard(sql: str, max_rows: int = MAX_ROWS) -> str:
    """Return the SQL to run, rebuilt from the parsed tree, or raise Blocked."""
    try:
        statements = [s for s in sqlglot.parse(sql, read="trino") if s is not None]
    except SqlglotError as error:
        raise Blocked(f"could not parse SQL: {error}") from error
    _require(len(statements) == 1, "exactly one statement is allowed")
    tree = statements[0]
    _require(isinstance(tree, (exp.Select, exp.SetOperation)), "only SELECT is allowed")
    _require(
        not any(tree.find_all(exp.Insert, exp.Update, exp.Delete, exp.Create, exp.Drop,
                              exp.Alter, exp.Command, exp.Into)),
        "only SELECT is allowed",
    )

    for with_ in tree.find_all(exp.With):
        _require(with_.parent is tree, "WITH is only allowed at the top level")
    for alias in tree.find_all(exp.TableAlias):
        _require(not alias.columns, "column lists on aliases are not allowed")
    for source in tree.find_all(exp.From, exp.Join):
        _require(isinstance(source.this, (exp.Table, exp.Subquery)),
                 "only tables and subqueries can be queried")
    for join in tree.find_all(exp.Join):
        _require(not join.args.get("using") and join.args.get("method") != "NATURAL",
                 "join with an ON condition")

    ctes = {cte.alias.lower() for cte in tree.find_all(exp.CTE)}
    _require(not ctes & set(TABLES), "a CTE cannot reuse a table name")
    for table in tree.find_all(exp.Table):
        name, db = table.name.lower(), table.db.lower()
        if name in ctes and not db:
            continue
        _require(name in TABLES and db in ("", DATABASE) and not table.catalog,
                 f"table not allowed: {table.sql()}")

    for star in tree.find_all(exp.Star):
        _require(isinstance(star.parent, exp.Count), "SELECT * is not allowed; name the columns")

    aliases = {a.alias.lower() for a in tree.find_all(exp.Alias)}
    _require(not aliases & PII, "a PII column name cannot be used as an alias")
    known = aliases.union(*TABLES.values())
    # A bare table name or table alias in Athena returns the whole row, PII included.
    rows = {t.alias_or_name.lower() for t in tree.find_all(exp.Table)}
    rows |= {a.name.lower() for a in tree.find_all(exp.TableAlias)}
    for column in tree.find_all(exp.Column):
        name = column.name.lower()
        _require(name in known, f"unknown column: {column.name}")
        _require(column.table or name not in rows, f"a whole row cannot be selected: {column.name}")
        if name in PII:
            _require(_pii_use_allowed(column), f"PII column cannot be used here: {name}")

    limit = tree.args.get("limit")
    if limit is not None:
        value = limit.expression
        if isinstance(value, exp.Literal) and value.is_int:
            max_rows = min(max_rows, int(value.name))
    return tree.limit(max_rows).sql(dialect="trino", comments=False)