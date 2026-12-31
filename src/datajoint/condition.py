"""
SQL WHERE clause generation from DataJoint restriction conditions.

This module provides utilities for converting various restriction formats
(dicts, strings, QueryExpressions) into SQL WHERE clauses.
"""

from __future__ import annotations

import collections
import datetime
import decimal
import inspect
import json
import logging
import math
import numbers
import re
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import numpy
import pandas

from .errors import DataJointError

if TYPE_CHECKING:
    from .expression import QueryExpression

logger = logging.getLogger(__name__.split(".")[0])

JSON_PATTERN = re.compile(r"^(?P<attr>\w+)(\.(?P<path>[\w.*\[\]]+))?(:(?P<type>[\w(,\s)]+))?$")

# Return types accepted after ``:`` in a JSON attribute key, e.g. ``"attr.path:decimal(10,2)"``:
# type names understood by MySQL (``JSON_VALUE ... RETURNING``) or PostgreSQL (``::`` cast),
# with an optional length/precision, time zone qualifier, character set, and collation.
_JSON_TYPE_PATTERN = re.compile(
    r"\s*(?:(?:un)?signed(?:\s+int(?:eger)?)?|int[248]?|integer|tinyint|smallint|mediumint|bigint"
    r"|real|float[48]?|double(?:\s+precision)?|decimal|numeric|dec|bool(?:ean)?|bit"
    r"|char(?:acter)?(?:\s+varying)?|varchar|nchar|text|binary|varbinary|bytea|jsonb?|uuid"
    r"|date|datetime|year|time(?:tz)?|timestamp(?:tz)?|interval)"
    r"(?:\s*\(\s*\d+\s*(?:,\s*\d+\s*)?\))?"
    r"(?:\s+with(?:out)?\s+time\s+zone)?"
    r"(?:\s+(?:character\s+set|charset)\s+\w+)?(?:\s+collate\s+\w+)?\s*",
    re.IGNORECASE,
)

# Text of a finite numeric value that may appear unquoted in a condition
_NUMERIC_LITERAL_PATTERN = re.compile(r"[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?|true|false", re.IGNORECASE)


def translate_attribute(key: str, adapter=None) -> tuple[dict | None, str]:
    """
    Translate an attribute key, handling JSON path notation.

    Parameters
    ----------
    key : str
        Attribute name, optionally with JSON path (e.g., ``"attr.path.field"``).
    adapter : DatabaseAdapter, optional
        Database adapter for backend-specific SQL generation.
        If not provided, uses MySQL syntax for backward compatibility.

    Returns
    -------
    tuple
        (match_dict, sql_expression) where match_dict contains parsed
        components or None if no JSON path.
    """
    match = JSON_PATTERN.match(key)
    if match is None:
        return match, key
    match = match.groupdict()
    if match["path"] is None:
        return match, match["attr"]
    else:
        if match["type"] is not None and not _JSON_TYPE_PATTERN.fullmatch(match["type"]):
            raise DataJointError(f"Unsupported return type `{match['type']}` in JSON attribute `{key}`.")
        # Use adapter's json_path_expr if available, otherwise fall back to MySQL syntax
        if adapter is not None:
            return match, adapter.json_path_expr(match["attr"], match["path"], match["type"])
        else:
            # Legacy MySQL syntax for backward compatibility
            return match, "json_value(`{}`, _utf8mb4'$.{}'{})".format(
                *[((f" returning {v}" if k == "type" else v) if v else "") for k, v in match.items()]
            )


# Python values that a JSON path restriction compares as JSON values, not as text
_JSON_SCALAR_TYPES = (bool, numpy.bool_, int, numpy.integer, float, numpy.floating, decimal.Decimal)


def _json_literal(value: Any) -> str:
    """
    Render a bool or number as a JSON literal for a JSON path comparison.

    Parameters
    ----------
    value : bool, int, float, or decimal.Decimal
        Value to render (numpy scalars included).

    Returns
    -------
    str
        JSON literal, e.g. ``'true'``, ``'64'``, ``'2.5'``.

    Raises
    ------
    DataJointError
        If the value is NaN or infinite, which JSON cannot represent.
    """
    if isinstance(value, (bool, numpy.bool_)):
        return "true" if value else "false"
    if isinstance(value, (int, numpy.integer)):
        return str(int(value))
    if isinstance(value, decimal.Decimal) and value.is_finite():
        return str(value)
    if isinstance(value, (float, numpy.floating)) and math.isfinite(value):
        return json.dumps(float(value))
    raise DataJointError(f"Cannot restrict a JSON path by the non-finite number {value}.")


class PromiscuousOperand:
    """
    Wrapper to bypass join compatibility checking.

    Used when you want to force a natural join without semantic matching.

    Parameters
    ----------
    operand : QueryExpression
        The operand to wrap.
    """

    def __init__(self, operand: QueryExpression) -> None:
        self.operand = operand


class AndList(list):
    """
    List of conditions combined with logical AND.

    All conditions in the list are AND-ed together. Other collections
    (lists, sets, QueryExpressions) are OR-ed.

    Examples
    --------
    >>> expr & dj.AndList((cond1, cond2, cond3))
    # equivalent to
    >>> expr & cond1 & cond2 & cond3
    """

    def append(self, restriction: Any) -> None:
        if isinstance(restriction, AndList):
            # extend to reduce nesting
            self.extend(restriction)
        else:
            super().append(restriction)


@dataclass
class Top:
    """
    Restrict query to top N entities with ordering.

    In SQL, corresponds to ``ORDER BY ... LIMIT ... OFFSET``.

    Parameters
    ----------
    limit : int, optional
        Maximum number of rows to return. Default 1.
    order_by : str or list[str] or None, optional
        Attributes to order by. ``"KEY"`` for primary key order.
        ``None`` means inherit ordering from an existing Top (or default to KEY).
        Default ``"KEY"``. On an aggregation, order by the name of a computed
        attribute, such as ``"n DESC"``, which works on every backend, rather than
        by its aggregate expression, such as ``"count(session_idx) DESC"``.
    offset : int, optional
        Number of rows to skip. Default 0.

    Examples
    --------
    >>> query & dj.Top(5)                    # Top 5 by primary key
    >>> query & dj.Top(10, 'score DESC')     # Top 10 by score descending
    >>> query & dj.Top(10, order_by=None)    # Top 10, inherit existing order
    >>> query & dj.Top(5, offset=10)         # Skip 10, take 5
    """

    limit: int | None = 1
    order_by: str | list[str] | None = "KEY"
    offset: int = 0

    def __post_init__(self) -> None:
        self.offset = self.offset or 0

        if self.limit is not None and not isinstance(self.limit, int):
            raise TypeError("Top limit must be an integer")
        if self.order_by is not None:
            if not isinstance(self.order_by, (str, collections.abc.Sequence)) or not all(
                isinstance(r, str) for r in self.order_by
            ):
                raise TypeError("Top order_by attributes must all be strings")
            if isinstance(self.order_by, str):
                self.order_by = [self.order_by]
        if not isinstance(self.offset, int):
            raise TypeError("The offset argument must be an integer")
        if self.offset and self.limit is None:
            self.limit = 999999999999  # arbitrary large number to allow query

    def merge(self, other: "Top") -> "Top":
        """
        Merge another Top into this one (when other inherits ordering).

        Used when ``other.order_by`` is None or matches ``self.order_by``.

        Parameters
        ----------
        other : Top
            The Top to merge. Its order_by should be None or equal to self.order_by.

        Returns
        -------
        Top
            New Top with merged limit/offset and preserved ordering.
        """
        # other skips other.offset rows of self's window and takes up to other.limit of the
        # rest, so the merged window never extends past self's limit
        if self.limit is None:
            new_limit = other.limit
        else:
            remaining = max(self.limit - other.offset, 0)
            new_limit = remaining if other.limit is None else min(remaining, other.limit)

        return Top(
            limit=new_limit,
            order_by=self.order_by,  # preserve existing ordering
            offset=self.offset + other.offset,  # offsets add
        )


class Not:
    """
    Invert a restriction condition.

    Parameters
    ----------
    restriction : any
        Restriction condition to negate.

    Examples
    --------
    >>> table - condition  # equivalent to table & Not(condition)
    """

    def __init__(self, restriction: Any) -> None:
        self.restriction = restriction


class _RestrictionAttributes(set):
    """
    Attribute names collected by ``make_condition``.

    ``exact`` is False once a string condition is read: its names come from
    ``extract_column_names``, which parses the SQL text and can miss some.

    ``correlated`` holds the names that a correlated ``NOT EXISTS`` subquery refers to
    in the restricted query.
    """

    exact = True

    def __init__(self, *args):
        super().__init__(*args)
        self.correlated = set()


def assert_join_compatibility(
    expr1: QueryExpression,
    expr2: QueryExpression,
    semantic_check: bool = True,
) -> None:
    """
    Check if two expressions are join-compatible.

    Parameters
    ----------
    expr1 : QueryExpression
        First expression.
    expr2 : QueryExpression
        Second expression.
    semantic_check : bool, optional
        If True (default), use semantic matching and error on non-homologous
        namesakes: the same name with different lineages, or with no lineage on
        either side because no foreign key brings the attribute in. If False,
        use natural join.

    Raises
    ------
    DataJointError
        If semantic_check is True and expressions have non-homologous namesakes.

    Notes
    -----
    With semantic_check=True:
        Prevents accidental joins on attributes that share names but represent
        different entities. If ~lineage table doesn't exist, a warning is issued.

    With semantic_check=False:
        All namesake attributes are matched (natural join behavior).
    """
    from .expression import QueryExpression

    for rel in (expr1, expr2):
        if not isinstance(rel, QueryExpression):
            raise DataJointError("Object %r is not a QueryExpression and cannot be joined." % rel)

    # Check that both expressions use the same connection
    if expr1.connection is not expr2.connection:
        raise DataJointError(
            "Cannot operate on expressions from different connections. "
            "Ensure both operands use the same dj.Instance or global connection."
        )

    if semantic_check:
        # Check if lineage tracking is available for both expressions
        if not expr1.heading.lineage_available or not expr2.heading.lineage_available:
            logger.warning(
                "Semantic check disabled: ~lineage table not found. "
                "To enable semantic matching, rebuild lineage with: "
                "schema.rebuild_lineage()"
            )
            return

        # Error on non-homologous namesakes. Lineage comes from foreign keys: an
        # attribute that no foreign key brings in (a native secondary attribute,
        # one computed in a projection, or a key that dj.U promotes) has none, and
        # two such namesakes are unrelated, whether or not they are in a key.
        namesakes = set(expr1.heading.names) & set(expr2.heading.names)
        for name in sorted(namesakes):
            lineage1 = expr1.heading[name].lineage
            lineage2 = expr2.heading[name].lineage
            if lineage1 is not None and lineage1 == lineage2:
                continue
            if lineage1 is None and lineage2 is None:
                raise DataJointError(
                    f"Cannot join on attribute `{name}`: neither side inherits it through a foreign key, "
                    f"so the two are unrelated. Use .proj() to rename or exclude it on one side."
                )
            if lineage1 is None or lineage2 is None:
                raise DataJointError(
                    f"Cannot join on attribute `{name}`: one side traces it to {lineage1 or lineage2}, "
                    f"but the other does not inherit it through a foreign key, so the two are unrelated. "
                    f"Use .proj() to rename or exclude it on one side."
                )
            raise DataJointError(
                f"Cannot join on attribute `{name}`: "
                f"different lineages ({lineage1} vs {lineage2}). "
                f"Use .proj() to rename one of the attributes."
            )


def _not_exists(adapter, operand: QueryExpression, attributes: list[str]) -> str:
    """
    Compile the complement of the restriction by ``operand`` on ``attributes`` as a correlated
    NOT EXISTS.

    The operand's columns are renamed inside the subquery, so the unqualified outer names
    cannot resolve to the operand and always refer to the restricted query. The aliases
    start with ``$``, which no attribute name can (hidden attributes start with ``_``).
    Each column is matched with its own ``=``: NULL matches nothing, so ``A - B`` is the
    exact complement of ``A & B``. Unlike ``NOT IN``, both MySQL and PostgreSQL decorrelate
    this form, also when a matched column is nullable.
    """
    q = adapter.quote_identifier
    keys = [q(f"$k{i}") for i in range(len(attributes))]
    renamed = ", ".join(f"{q(a)} AS {k}" for a, k in zip(attributes, keys))
    if adapter.backend == "duckdb":
        # In a correlated subquery, DuckDB reads an outer column named user, current_date and
        # the like as the function of that name, even quoted. The same condition without
        # outer names: values that are not NULL and are among the operand's.
        names = [q(a) for a in attributes]
        return (
            f"NOT COALESCE({' AND '.join(f'{name} IS NOT NULL' for name in names)} AND ({', '.join(names)}) IN "
            f"(SELECT {', '.join(keys)} FROM (SELECT {renamed} FROM ({operand.make_sql(attributes)}) AS {q('$s')}) "
            f"AS {q('$r')} WHERE {' AND '.join(f'{k} IS NOT NULL' for k in keys)}), FALSE)"
        )
    match = " AND ".join(f"{q('$r')}.{k} = {q(a)}" for a, k in zip(attributes, keys))
    return (
        f"NOT EXISTS (SELECT 1 FROM (SELECT {renamed} FROM ({operand.make_sql(attributes)}) AS {q('$s')}) "
        f"AS {q('$r')} WHERE {match})"
    )


def _refuse_hidden_keys(query_expression: QueryExpression, names) -> None:
    """
    Raise if a mapping restriction names a hidden attribute of the table it restricts.

    A hidden attribute (``_job_version``, ``_prov``, ...) is a column of the table
    but not of its heading, so the key would otherwise be ignored and the
    restriction would select every row. The table's ``unhide()`` makes it visible.
    Other query expressions carry no hidden attributes, so for them such a key is
    absent and ignored, like any absent key.
    """
    from .table import Table

    if not isinstance(query_expression, Table):
        return
    hidden = query_expression._hidden_columns
    if not hidden:
        return
    name = next((n for n in names if n in hidden), None)
    if name is not None:
        raise DataJointError(
            f"Restriction names hidden attribute `{name}`. Restrict {query_expression._unhide_call(name)} instead."
        )


def make_condition(
    query_expression: QueryExpression,
    condition: Any,
    columns: set[str],
    semantic_check: bool = True,
) -> str | bool:
    """
    Translate a restriction into an SQL WHERE clause condition.

    Parameters
    ----------
    query_expression : QueryExpression
        The expression to apply the condition to.
    condition : any
        Valid restriction: str, dict, bool, QueryExpression, AndList,
        numpy.void, pandas.DataFrame, or iterable of restrictions.
    columns : set[str]
        Set passed by reference to collect column names used in the condition.
    semantic_check : bool, optional
        If True (default), use semantic matching and error on conflicts.

    Returns
    -------
    str or bool
        SQL condition string, or bool if condition evaluates to constant.

    Notes
    -----
    Restriction types are processed as follows:

    - ``str``: Used directly as SQL condition
    - ``dict``: AND of equality conditions for matching attributes
    - ``bool``: Returns the boolean value (possibly negated)
    - ``QueryExpression``: Generates subquery for restriction
    - ``AndList``: AND of all conditions
    - ``list/set/tuple``: OR of all conditions
    - ``numpy.void``: Like dict, from record array
    - ``pandas.DataFrame``: Converted to records, then OR-ed
    """
    from .expression import Aggregation, QueryExpression, U, Union

    # Get adapter for backend-agnostic SQL generation
    adapter = query_expression.connection.adapter

    def literal(text):
        """quoted string literal; % is doubled for the driver's parameter substitution"""
        return adapter.quote_string(text).replace("%", "%%")

    def prep_value(k, v):
        """prepare SQL condition"""
        key = k
        key_match, k = translate_attribute(k, adapter)
        if key_match is None:
            raise DataJointError(f"Invalid JSON path `{key}` in restriction.")
        is_json_path = key_match.get("path") is not None

        if not is_json_path:
            k = adapter.quote_identifier(k)
        if is_json_path and adapter.backend == "duckdb" and not key_match["type"] and isinstance(v, (dict, list)):
            # DuckDB writes extracted JSON without spaces: compare as JSON, not as text
            return adapter.json_path_equals(key_match["attr"], key_match["path"], json.dumps(v, ensure_ascii=False))
        if is_json_path and isinstance(v, dict):
            # Keep non-ASCII characters as they are: the server renders the stored
            # JSON with the characters themselves, not as \u escapes.
            return f"{k}={literal(json.dumps(v, ensure_ascii=False))}"
        if isinstance(v, numpy.timedelta64):
            # from a DataFrame's timedelta column; NaT becomes None
            if numpy.datetime_data(v.dtype)[0] in ("generic", "Y", "M"):
                raise DataJointError(f"Cannot restrict by `{key}` with the timedelta64 value {v}, which has no fixed unit.")
            v = v.astype("timedelta64[us]").item()
        if v is None:
            return f"{k} IS NULL"
        if is_json_path and not key_match["type"] and isinstance(v, _JSON_SCALAR_TYPES):
            # The extracted value is text: PostgreSQL refuses to compare it with a
            # bool or number, and MySQL matches no bool. Compare JSON values instead,
            # which gives the same result on both (64 matches 64.0, true only true).
            return adapter.json_path_equals(key_match["attr"], key_match["path"], _json_literal(v))
        if query_expression.heading[key_match["attr"]].uuid:
            if not isinstance(v, uuid.UUID):
                try:
                    v = uuid.UUID(v)
                except (AttributeError, TypeError, ValueError):
                    raise DataJointError(f"Badly formed UUID {v!r} in restriction by `{key}`.")
            if adapter.backend == "mysql":  # stored as binary(16)
                return f"{k}=X'{v.bytes.hex()}'"
            return f"{k}={literal(str(v))}"
        if isinstance(
            v,
            (
                datetime.date,
                datetime.datetime,
                datetime.time,
                decimal.Decimal,
                list,
            ),
        ):
            text = str(v)
            if isinstance(v, list) and adapter.backend == "postgresql" and "\\" in text:
                # An E'' literal reads backslashes the same way whether or not
                # standard_conforming_strings is on.
                escaped = text.replace("\\", "\\\\").replace("'", "''").replace("%", "%%")
                return f"{k}=E'{escaped}'"
            return f"{k}={literal(text)}"
        if isinstance(v, datetime.timedelta):
            # MySQL fetches a time attribute as a timedelta. str(v) is not a TIME literal
            # ("1 day, 2:00:00"), so write [-]HH:MM:SS[.ffffff] with hours past 24.
            sign = "-" if v < datetime.timedelta(0) else ""
            seconds, microseconds = divmod(abs(v) // datetime.timedelta(microseconds=1), 1_000_000)
            minutes, seconds = divmod(seconds, 60)
            hours, minutes = divmod(minutes, 60)
            text = f"{sign}{hours:02d}:{minutes:02d}:{seconds:02d}" + (f".{microseconds:06d}" if microseconds else "")
            return f"{k}={literal(text)}"
        if isinstance(v, str):
            if adapter.backend == "postgresql":
                # Backslashes are doubled as in previous releases so that string
                # restrictions keep matching the same rows.
                v = v.replace("\\", "\\\\")
            return f"{k}={literal(v)}"
        if isinstance(v, (numbers.Number, numpy.number, numpy.bool_)):
            text = f"{v}"
            if _NUMERIC_LITERAL_PATTERN.fullmatch(text):
                return f"{k}={text}"
            raise DataJointError(f"Cannot restrict by `{key}` with the non-finite or non-real value {text}.")
        raise DataJointError(f"Unsupported value of type {type(v).__name__} in restriction by `{key}`.")

    def combine_conditions(negate, conditions):
        combined = f" ({')AND('.join(conditions)})"
        # NOT binds tighter than AND: negate the whole conjunction, not its first term
        return f"NOT ({combined})" if negate else combined

    negate = False
    while isinstance(condition, Not):
        negate = not negate
        condition = condition.restriction

    # restrict() applies dj.Top itself; here it was negated or nested in a list or AndList
    if isinstance(condition, Top):
        raise DataJointError(
            "dj.Top must be applied on its own, as `expression & dj.Top(...)`. It cannot be negated "
            "(with - or dj.Not) or combined with other restrictions in a list, an AndList, or the "
            "restrictions passed to populate() or progress(). For the rows after the first n, "
            "use dj.Top(None, order_by=..., offset=n)."
        )

    # A universal set is not a restriction condition, whether negated or nested in a list or AndList
    if isinstance(condition, U) or (inspect.isclass(condition) and issubclass(condition, U)):
        attrs = ", ".join(map(repr, condition.primary_key)) if isinstance(condition, U) else "..."
        hint = (
            f"To get the distinct values of these attributes in the query, write dj.U({attrs}) & query."
            if attrs
            else "Name the attributes, as in dj.U('attr') & query, to get their distinct values in the query."
        )
        raise DataJointError(
            f"Cannot restrict a query by dj.U({attrs}): restricting by a universal set is not supported. {hint}"
        )

    # restrict by string
    if isinstance(condition, str):
        columns.update(extract_column_names(condition, adapter.backend))
        if isinstance(columns, _RestrictionAttributes):
            columns.exact = False
        return combine_conditions(negate, conditions=[condition.strip().replace("%", "%%")])  # escape %, see issue #376

    # restrict by AndList
    if isinstance(condition, AndList):
        if negate:
            # NOT (a AND b) == (NOT a) OR (NOT b): push the negation down to each item
            return make_condition(query_expression, [Not(cond) for cond in condition], columns, semantic_check)
        # omit all conditions that evaluate to True
        items = [
            item
            for item in (make_condition(query_expression, cond, columns, semantic_check) for cond in condition)
            if item is not True
        ]
        if any(item is False for item in items):
            return negate  # if any item is False, the whole thing is False
        if not items:
            return not negate  # and empty AndList is True
        return combine_conditions(negate, conditions=items)

    # restrict by boolean
    if isinstance(condition, bool):
        return negate != condition

    # restrict by a mapping/dict -- convert to an AndList of string equality conditions
    if isinstance(condition, collections.abc.Mapping):
        _refuse_hidden_keys(query_expression, (c.split(".", 1)[0] for c in condition))
        common_attributes = set(c.split(".", 1)[0] for c in condition).intersection(query_expression.heading.names)
        if not common_attributes:
            return not negate  # no matching attributes -> evaluates to True
        columns.update(common_attributes)
        return combine_conditions(
            negate,
            conditions=[
                prep_value(k, v)
                for k, v in condition.items()
                if k.split(".", 1)[0] in common_attributes  # handle json indexing
            ],
        )

    # restrict by a numpy record -- convert to an AndList of string equality conditions
    if isinstance(condition, numpy.void):
        _refuse_hidden_keys(query_expression, condition.dtype.fields)
        common_attributes = set(condition.dtype.fields).intersection(query_expression.heading.names)
        if not common_attributes:
            return not negate  # no matching attributes -> evaluate to True
        columns.update(common_attributes)
        return combine_conditions(
            negate,
            conditions=[prep_value(k, condition[k]) for k in common_attributes],
        )

    # restrict by a QueryExpression subclass -- trigger instantiation and move on
    if inspect.isclass(condition) and issubclass(condition, QueryExpression):
        condition = condition()

    # restrict by another expression
    if isinstance(condition, QueryExpression):
        assert_join_compatibility(query_expression, condition, semantic_check=semantic_check)
        # Match on all non-hidden namesakes (hidden attributes excluded)
        common_attributes = [q for q in condition.heading.names if q in query_expression.heading.names]
        columns.update(common_attributes)
        # A dj.Top limit stays inside a subquery: it applies to the expression's rows before
        # they are projected to the common attributes, and MySQL rejects LIMIT inside IN (...).
        if isinstance(condition, (Aggregation, Union)) or condition._top is not None:
            condition = condition.make_subquery()
        if not common_attributes:
            # without common attributes, any non-empty set matches everything
            return not negate if condition else negate
        if negate:
            if isinstance(columns, _RestrictionAttributes):
                columns.correlated.update(common_attributes)
            return _not_exists(adapter, condition, common_attributes)
        return "({fields}) in ({subquery})".format(
            fields=", ".join(adapter.quote_identifier(a) for a in common_attributes),
            subquery=condition.make_sql(common_attributes),
        )

    # restrict by pandas.DataFrames
    if isinstance(condition, pandas.DataFrame):
        condition = condition.to_records()  # convert to numpy.recarray and move on

    # a structured array's fields are checked once, so an empty one is refused too
    if isinstance(condition, numpy.ndarray) and condition.dtype.names:
        _refuse_hidden_keys(query_expression, condition.dtype.names)

    # if iterable (but not a string, a QueryExpression, or an AndList), treat as an OrList
    try:
        items = list(condition)
    except TypeError:
        raise DataJointError("Invalid restriction type %r" % condition)
    if negate:
        # NOT (a OR b) == (NOT a) AND (NOT b): push the negation down to each item so that
        # query expressions compile to NOT EXISTS rather than NOT (... IN ...)
        return make_condition(query_expression, AndList(Not(q) for q in items), columns, semantic_check)
    or_list = [make_condition(query_expression, q, columns, semantic_check) for q in items]
    or_list = [item for item in or_list if item is not False]  # ignore False conditions
    if any(item is True for item in or_list):  # if any item is True, entirely True
        return True
    return f" ({' OR '.join(or_list)})" if or_list else False


# Quoted text in an SQL expression, read with the rules of DataJoint's sessions.
#
# MySQL: DataJoint sets the session's sql_mode without NO_BACKSLASH_ESCAPES or ANSI_QUOTES,
# so a backslash escapes the next character, a quote is also escaped by doubling it, and
# double quotes delimit strings. A literal may carry a prefix (N'', X'', B'', _utf8mb4'').
#
# PostgreSQL: with standard_conforming_strings on (the default), a backslash is an ordinary
# character except in an E'...' literal, a quote is escaped by doubling it, double quotes
# delimit identifiers, and $$...$$ or $tag$...$tag$ delimit dollar-quoted strings.
#
# Each pattern is applied in one left-to-right pass, so a quote character inside an earlier
# literal or identifier never starts a new one. A literal without its closing quote is left
# unmatched, so the names that follow it are still read. Quoted identifiers (backticks on
# MySQL, double quotes on PostgreSQL) match the "identifier" group.
_QUOTED_TEXT = {
    "mysql": re.compile(
        r"(?P<identifier>`(?:[^`]|``)*`)"
        r"|(?:(?<![\w$])(?:[nNxXbB]|_[A-Za-z0-9]+))?'(?:[^'\\]|\\.|'')*'"
        r'|"(?:[^"\\]|\\.|"")*"',
        re.DOTALL,
    ),
    "postgresql": re.compile(
        r"(?<![\w$])[eE]'(?:[^'\\]|\\.|'')*'"
        r"|(?:(?<![\w$])(?:[bBxX]|[uU]&))?'(?:[^']|'')*'"
        r'|(?P<identifier>"(?:[^"]|"")*")'
        r"|(?<![\w$])\$(?P<tag>(?:[A-Za-z_][A-Za-z_0-9]*)?)\$.*?\$(?P=tag)\$",
        re.DOTALL,
    ),
}


# Quoted identifiers, read after string literals are removed. A quote inside the name is doubled.
_QUOTED_IDENTIFIER = {
    "mysql": re.compile(r"`((?:[^`]|``)*)`"),
    "postgresql": re.compile(r'"((?:[^"]|"")*)"'),
}
_IDENTIFIER_QUOTE = {"mysql": "`", "postgresql": '"'}

# DuckDB reads quotes, backslashes, E'' literals and dollar quoting as PostgreSQL does
_QUOTED_TEXT["duckdb"] = _QUOTED_TEXT["postgresql"]
_QUOTED_IDENTIFIER["duckdb"] = _QUOTED_IDENTIFIER["postgresql"]
_IDENTIFIER_QUOTE["duckdb"] = _IDENTIFIER_QUOTE["postgresql"]


def strip_literals(sql_expression: str, backend: str = "mysql") -> str:
    """
    Replace each string literal in an SQL expression with a space.

    Parameters
    ----------
    sql_expression : str
        SQL expression, such as a restriction condition.
    backend : str, optional
        ``"mysql"`` (default) or ``"postgresql"``: whose quoting rules to read the text with.

    Returns
    -------
    str
        The expression without its string literals. Quoted identifiers (MySQL backticks,
        PostgreSQL double quotes) are kept.
    """
    try:
        pattern = _QUOTED_TEXT[backend]
    except KeyError:
        raise DataJointError(f"Unknown database backend {backend!r}.") from None
    return pattern.sub(lambda match: match[0] if match["identifier"] is not None else " ", sql_expression)


def quoted_identifiers(sql_expression: str, backend: str = "mysql") -> tuple[str, list[str]]:
    """
    Read the quoted identifiers in an SQL expression whose string literals are removed.

    Parameters
    ----------
    sql_expression : str
        Output of :func:`strip_literals`.
    backend : str, optional
        ``"mysql"`` (default, backticks) or ``"postgresql"`` (double quotes).

    Returns
    -------
    tuple[str, list[str]]
        The expression with each quoted identifier replaced by a space, and the names in
        them, in order, with doubled quotes undoubled. Escapes in a PostgreSQL Unicode
        identifier (``U&"..."``) are not decoded; DataJoint never writes that form.
    """
    try:
        quote = _IDENTIFIER_QUOTE[backend]
    except KeyError:
        raise DataJointError(f"Unknown database backend {backend!r}.") from None
    names: list[str] = []

    def replace(match):
        names.append(match[1].replace(quote * 2, quote))
        return " "

    return _QUOTED_IDENTIFIER[backend].sub(replace, sql_expression), names


def extract_column_names(sql_expression: str, backend: str = "mysql") -> set[str]:
    r"""
    Extract column names from an SQL expression.

    Parameters
    ----------
    sql_expression : str
        SQL expression (e.g., WHERE clause) to parse.
    backend : str, optional
        ``"mysql"`` (default) or ``"postgresql"``: whose rules to read string literals with.

    Returns
    -------
    set[str]
        Set of extracted column names.

    Notes
    -----
    String literals are skipped first, with the backend's quoting rules (see
    :func:`strip_literals`). Columns are then identified by:

    1. Quoted identifiers: names in backticks (``\`column\```) on MySQL and in double
       quotes (``"column"``) on PostgreSQL
    2. Bare identifiers, with or without a leading underscore, not followed by ``(``
       (excludes functions)
    3. Excludes SQL reserved words (IS, IN, AND, OR, etc.)

    Conditions are read with DataJoint's default session settings (MySQL without
    ``NO_BACKSLASH_ESCAPES``, PostgreSQL with ``standard_conforming_strings`` on); a session
    that changes these may read a hand-written literal with a backslash differently.
    """
    assert isinstance(sql_expression, str)
    result = set()
    s, names = quoted_identifiers(strip_literals(sql_expression, backend), backend)
    result.update(names)
    # remove space before parentheses
    s = re.sub(r"\s*\(", "(", s)
    # remove tokens followed by ( since they must be functions
    s = re.sub(r"(\b_?[a-z][a-z_0-9]*)\(", "(", s)
    # a leading underscore is allowed: an unhidden attribute keeps it (``_job_version``)
    remaining_tokens = set(re.findall(r"\b_?[a-z][a-z_0-9]*\b", s))
    # update result removing reserved words
    result.update(
        remaining_tokens
        - {
            "is",
            "in",
            "between",
            "like",
            "and",
            "or",
            "null",
            "not",
            "interval",
            "second",
            "minute",
            "hour",
            "day",
            "month",
            "week",
            "year",
        }
    )
    return result
