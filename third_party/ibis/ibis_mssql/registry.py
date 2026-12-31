# Copyright 2024 Google Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import re

import sqlalchemy as sa
from sqlalchemy.dialects import mssql

from ibis.backends.base.sql.alchemy import (
    get_sqla_table,
)
from ibis.backends.base.sql.alchemy.registry import get_col
from ibis.backends.base.sql.alchemy.registry import _cast as sa_fixed_cast
from ibis.backends.base.sql.alchemy.registry import _literal as base_literal

from third_party.ibis.ibis_addon.literals import (
    format_decimal_literal,
    is_finite_decimal_literal,
)


def sa_format_literal(t, op):
    """Format SQL Server literals, rendering finite decimals as fixed-point SQL literals.

    All other literals, including NULL and non-finite decimals, use the standard Ibis
    SQLAlchemy literal handling.
    """
    if is_finite_decimal_literal(op):
        return sa.literal_column(format_decimal_literal(op.value))
    return base_literal(t, op)


_INLINE_STRING_LITERAL_RE = re.compile(r"[A-Za-z0-9_.#-]*")


def _inline_int(value: int) -> sa.sql.elements.ColumnClause:
    """Render an integer constant inline rather than as a bind parameter.

    SQL Server has a 2,100 query parameter limit, so we inline internally
    generated constants to leave room for random row primary key values.
    """
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"Inline integer literal {value!r} is not an integer.")
    return sa.literal_column(str(value))


def _inline_str(value: str) -> sa.sql.elements.ColumnClause:
    """Render a string constant inline rather than as a bind parameter.

    SQL Server has a 2,100 query parameter limit, so we inline internally
    generated constants to leave room for random row primary key values.
    Only a restricted set of characters is permitted to protect against SQL injection.
    """
    if not isinstance(value, str) or not _INLINE_STRING_LITERAL_RE.fullmatch(value):
        raise ValueError(
            f"Inline string literal {value!r} contains invalid characters. "
            "Only ASCII alphanumeric, underscore, hyphen, period and hash characters are allowed."
        )
    return sa.literal_column(f"'{value}'")


def sa_table_column(t, op):
    ctx = t.context
    table = op.table

    sa_table = get_sqla_table(ctx, table)

    out_expr = get_col(sa_table, op)
    out_expr.quote = t._quote_column_names

    if op.dtype.is_timestamp():
        timezone = op.dtype.timezone
        if timezone is not None:
            # Using literal_column on SQL Server because the time zone string cannot be a bind.
            out_expr = sa.literal_column(
                f"{out_expr.name} AT TIME ZONE '{timezone}'"
            ).label(op.name)

    # If the column does not originate from the table set in the current SELECT
    # context, we should format as a subquery
    if t.permit_subquery and ctx.is_foreign_expr(table):
        try:
            subq = sa_table.subquery()
        except AttributeError:
            subq = sa_table
        return sa.select(subq.c[out_expr.name])

    return out_expr


def strftime(translator, op):
    """Use SQL Server CONVERT() in place of STRFTIME().

    This is pretty restrictive due to the limited styles offered by SQL Server,
    we've just covered off the generic formats used when casting date based columns
    to string in order to complete row data comparison."""
    arg, pattern = map(translator.translate, op.args)
    supported_convert_styles = {
        "%Y-%m-%d": 23,  # ISO8601
        "%Y-%m-%d %H:%M:%S": 20,  # ODBC canonical
        "%Y-%m-%d %H:%M:%S.%f": 21,  # ODBC canonical (with milliseconds)
    }
    try:
        convert_style = supported_convert_styles[pattern.value]
    except KeyError:
        raise NotImplementedError(
            f"strftime format {pattern.value} not supported for SQL Server."
        )
    arg_type = op.args[0].dtype
    if (
        hasattr(arg_type, "timezone") and arg_type.timezone
    ):  # our datetime comparisons do not include timezone, so we need to cast this to Datetime which is timezone naive
        arg = sa.cast(arg, sa.types.DateTime)
    return sa.func.convert(sa.text("VARCHAR"), arg, _inline_int(convert_style))


def sa_epoch_seconds(translator, op):
    """Override for standard ExtractEpochSeconds but catering for larger second values."""
    arg = translator.translate(op.arg)
    return sa.cast(
        sa.func.datediff_big(sa.text("s"), "1970-01-01 00:00:00", arg), sa.BIGINT
    )


def sa_format_string_length(translator, op):
    """Calculate SQL Server string length in characters, not bytes.

    This uses len() rather than datalength() to give an output compatible with BigQuery.
    We need to protect trailing spaces due to an odd quirk in SQL Server len()
    behaviour that ignores them, so this is done by first replacing spaces with
    underscores before passing the string to len().

    The len expression is cast to BIGINT to prevent int overflow for large tables."""
    arg = translator.translate(op.arg)
    return sa.func.cast(sa.func.len(sa.func.replace(arg, " ", "_")), sa.BIGINT)


def sa_format_binary_length(translator, op):
    """Calculate SQL Server bytes/string length in bytes, not characters.

    The len expression is cast to BIGINT to prevent int overflow for large tables."""
    arg = translator.translate(op.arg)
    return sa.func.cast(sa.func.datalength(arg), sa.BIGINT)


def sa_format_hashbytes(translator, op):
    arg = translator.translate(op.arg)
    cast_arg = sa.func.convert(sa.sql.literal_column("VARCHAR(MAX)"), arg)
    hash_func = sa.func.hashbytes(sa.sql.literal_column("'SHA2_256'"), cast_arg)
    hash_to_string = sa.func.convert(
        sa.sql.literal_column("CHAR(64)"), hash_func, sa.sql.literal_column("2")
    )
    return sa.func.lower(hash_to_string)


def sa_cast_mssql(t, op):
    arg = op.arg
    typ = op.to
    arg_dtype = arg.dtype

    sa_arg = t.translate(arg)
    # Constants below are inlined using _inline_int/_inline_str to avoid consuming
    # query parameters, SQL Server has a 2,100 query parameter limit.
    # Specialize going from a binary float type to a string.
    if (arg_dtype.is_float32() or arg_dtype.is_float64()) and typ.is_string():
        # This prevents output in scientific notation, at least for my tests it did.
        return sa.func.format(sa_arg, _inline_str("G"))
    elif arg_dtype.is_binary() and typ.is_string():
        # Binary to string cast is a "to hex" conversion for DVT.
        return sa.func.lower(
            sa.func.convert(sa.text("VARCHAR(MAX)"), sa_arg, _inline_int(2))
        )
    elif arg_dtype.is_string() and typ.is_binary():
        # Binary from string cast is a "from hex" conversion for DVT.
        return sa.func.convert(sa.text("VARBINARY(MAX)"), sa_arg, _inline_int(2))
    # Specialize going from DECIMAL(p,s>0) to string
    elif (
        arg_dtype.is_decimal()
        and arg_dtype.scale
        and arg_dtype.scale > 0
        and typ.is_string()
    ):
        scale = arg_dtype.scale
        # Considering any number of fractional digits
        format_string = f'0.{("#" * scale)}'
        formatted_value = sa.func.format(sa_arg, _inline_str(format_string))
        return formatted_value
    elif arg_dtype.is_boolean() and typ.is_string():
        return sa.case(
            (sa_arg == _inline_int(0), _inline_str("false")),
            (sa_arg == _inline_int(1), _inline_str("true")),
            else_=sa.null(),
        )

    # Follow the original Ibis code path.
    return sa_fixed_cast(t, op)


def sa_format_new_id(t, op):
    return sa.func.NEWID()


def sa_string_join(t, op):
    if (
        len(op.arg) == 1
    ):  # SQL Server CONCAT errs when there is one column being hashed (issue-1202), renaming using type_coerce rather than CONCAT
        return sa.type_coerce(
            t.translate(op.arg[0]),
            sa.types.String,
        )
    else:
        return sa.func.concat(*map(t.translate, op.arg))


def sa_whitespace_rstrip(t, op):
    sa_arg = t.translate(op.arg)
    return sa.func.rtrim(sa.cast(sa_arg, sa.VARCHAR(length=None)))


def _is_money(arg) -> bool:
    """Return True if a translated expression has a SQL Server money data type."""
    return isinstance(arg.type, (mssql.MONEY, mssql.SMALLMONEY))


def sa_format_mean(translator, op):
    """Calculate the average aggregation.

    Casts integer inputs to FLOAT to prevent integer truncation. Casts money inputs
    to NUMERIC because AVG(money) returns money, which has only 4 decimal places.
    Leaves other types unchanged to preserve precision (e.g., Decimals).
    """
    arg = translator.translate(op.arg)

    if op.arg.output_dtype.is_integer():
        return sa.func.avg(sa.cast(arg, sa.FLOAT))
    elif _is_money(arg):
        return sa.func.avg(sa.cast(arg, sa.NUMERIC(38, 14)))
    return sa.func.avg(arg)


def sa_format_sum(translator, op):
    """Calculate the sum aggregation for SQL Server.

    Casts integer inputs to BIGINT to prevent 32-bit integer arithmetic overflow (Error 8115).
    Casts money inputs to NUMERIC because SUM(money) returns money, which overflows above
    922,337,203,685,477.5807.
    Leaves other types (e.g., Decimals, Floats) unchanged to preserve precision.
    """
    arg = translator.translate(op.arg)

    if op.arg.output_dtype.is_integer():
        return sa.func.sum(sa.cast(arg, sa.BIGINT))
    elif _is_money(arg):
        return sa.func.sum(sa.cast(arg, sa.NUMERIC(38, 4)))
    return sa.func.sum(arg)
