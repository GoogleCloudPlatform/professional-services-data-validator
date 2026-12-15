# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Expression translation registry for Spanner PostgreSQL dialect.

Starts from upstream Ibis `ibis.backends.postgres.registry.operation_registry`
rather than `PostgreSQLExprTranslator._registry` so DVT's PostgreSQL-only
monkey patches (`encode`, `convert_to`, `trim_scale`, `to_char`) do not
leak into Spanner PostgreSQL compilation.
"""

import datetime
import string

import ibis.expr.datatypes as dt
import ibis.expr.operations as ops
from ibis.backends.base.sql.alchemy import fixed_arity, unary
from ibis.backends.base.sql.alchemy.registry import (
    _cast as sa_fixed_cast,
    _table_column as sa_table_column,
)
from ibis.backends.postgres import registry as pg_registry
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

operation_registry = pg_registry.operation_registry.copy()


class _Timestamptz(sa.types.UserDefinedType):
    """Render Spanner PostgreSQL's `timestamptz` type name in CAST expressions."""

    cache_ok = True

    def get_col_spec(self, **kw):
        return "timestamptz"


def _string_join(t, op):
    """Compile StringJoin via array_to_string(ARRAY[...], sep).

    Spanner PG does not support concat_ws, caps concat() at 100 args, and hits
    stack depth limits on long || chains.
    """
    return sa.func.array_to_string(
        pg.array(list(map(t.translate, op.arg))),
        t.translate(op.sep),
    )


def _hashbytes(t, op):
    """Compile HashBytes(sha256) to raw 32-byte sha256(CAST(arg AS bytea)).

    Spanner PG has no SQL hex function or convert_to(). Hex encoding happens
    client-side in to_pyarrow_batches() for columns originating from HashBytes.
    """
    if op.how != "sha256":
        raise NotImplementedError(
            f"Spanner PostgreSQL HashBytes only supports 'sha256', got {op.how!r}"
        )
    return sa.func.sha256(sa.cast(t.translate(op.arg), pg.BYTEA))


def _count(t, op):
    """Compile Count, casting decimal and json arguments to text.

    Spanner PG returns 501 for count(numeric) and count(jsonb).
    """
    if op.arg.dtype.is_decimal() or op.arg.dtype.is_json():
        return sa.func.count(sa.cast(t.translate(op.arg), sa.TEXT))
    return t._reduction(sa.func.count, op)


def _standard_dev(t, op):
    """Compile StandardDev using PG_NUMERIC algebraic intermediates.

    Spanner PG returns 501 for all built-in stddev*/var* aggregates. Using
    NUMERIC intermediates avoids catastrophic cancellation on large constants,
    and the CASE guard preserves NULL when count <= 1 (sample) or 0 (pop).
    """
    arg = op.arg
    if arg.dtype.is_boolean():
        arg = ops.Cast(arg, to=dt.int32)
    if op.where is not None:
        arg = ops.IfElse(op.where, arg, None)

    sa_arg = t.translate(arg)
    n = sa.func.count(sa.cast(sa_arg, sa.TEXT))
    x_num = sa.cast(sa_arg, sa.NUMERIC)
    sum_x = sa.func.sum(x_num)
    sum_sq = sa.func.sum(x_num * x_num)

    if op.how == "sample":
        min_count = 1
        denom = n - 1
    elif op.how == "pop":
        min_count = 0
        denom = n
    else:
        raise ValueError(f"Unsupported StandardDev mode: {op.how!r}")

    variance = (sum_sq - (sum_x * sum_x) / n) / denom
    return sa.case(
        (
            n > min_count,
            sa.func.sqrt(sa.cast(sa.func.greatest(variance, 0), pg.DOUBLE_PRECISION)),
        ),
        else_=sa.null(),
    )


def _cast(t, op):
    """Compile Cast with Spanner PG UTC, decimal formatting, and hex constraints."""
    arg = op.arg
    typ = op.to
    arg_dtype = arg.dtype
    sa_arg = t.translate(arg)

    if (arg_dtype.is_binary() and typ.is_string()) or (
        arg_dtype.is_string() and typ.is_binary()
    ):
        raise NotImplementedError(
            "Spanner PostgreSQL dialect does not support casting between binary "
            "(bytea) and string because it has no SQL hex encode/decode function"
        )

    if arg_dtype.is_timestamp() and typ.is_date():
        return sa.func.spanner.date(sa_arg, "UTC")

    if typ.is_timestamp():
        if typ.timezone not in (None, "UTC"):
            raise TypeError(
                "DVT Spanner PostgreSQL backend does not support casting to "
                "timestamps with timezones other than 'UTC'"
            )
        if arg_dtype.is_timestamp():
            return sa_arg
        if arg_dtype.is_date():
            return sa.cast(
                sa.cast(sa_arg, sa.TEXT).concat(" 00:00:00+00:00"),
                _Timestamptz(),
            )
        return sa.cast(sa_arg, _Timestamptz())

    if arg_dtype.is_decimal() and typ.is_string():
        text_arg = sa.cast(sa_arg, sa.TEXT)
        return sa.case(
            (
                sa.func.strpos(text_arg, ".") > 0,
                sa.func.rtrim(sa.func.rtrim(text_arg, "0"), "."),
            ),
            else_=text_arg,
        )

    return sa_fixed_cast(t, op)


def _date(t, op):
    """Extract the UTC date from a timestamp without America/Los_Angeles shift."""
    sa_arg = t.translate(op.arg)
    if op.arg.dtype.is_timestamp():
        return sa.func.spanner.date(sa_arg, "UTC")
    return sa.cast(sa_arg, sa.DATE)


def _extract_epoch_seconds(t, op):
    """Compile ExtractEpochSeconds in UTC for both DATE and TIMESTAMPTZ."""
    sa_arg = t.translate(op.arg)
    if op.arg.dtype.is_date():
        return (sa_arg - sa.literal_column("DATE '1970-01-01'")) * 86400
    return sa.cast(
        sa.extract("epoch", sa.func.date_trunc(sa.literal_column("'second'"), sa_arg)),
        sa.BIGINT,
    )


def _strftime(t, op):
    """Compile Strftime in UTC without using timezone-shifted to_char(timestamptz)."""
    sa_arg = t.translate(op.arg)
    fmt = op.format_str.value if isinstance(op.format_str, ops.Literal) else None

    if op.arg.dtype.is_timestamp():
        date_text = sa.cast(sa.func.spanner.date(sa_arg, "UTC"), sa.TEXT)
        if fmt == "%Y-%m-%d":
            return date_text
        if fmt == "%Y-%m-%d %H:%M:%S":
            s = sa.cast(sa.func.floor(sa.extract("epoch", sa_arg)), sa.BIGINT)
            sec_of_day = sa.func.mod(sa.func.mod(s, 86400) + 86400, 86400)
            hours = sa.func.lpad(
                sa.cast(sa.cast(sec_of_day.op("/")(3600), sa.BIGINT), sa.TEXT),
                2,
                "0",
            )
            minutes = sa.func.lpad(
                sa.cast(
                    sa.cast(sa.func.mod(sec_of_day, 3600).op("/")(60), sa.BIGINT),
                    sa.TEXT,
                ),
                2,
                "0",
            )
            seconds = sa.func.lpad(sa.cast(sec_of_day % 60, sa.TEXT), 2, "0")
            return (
                date_text.concat(" ")
                .concat(hours)
                .concat(":")
                .concat(minutes)
                .concat(":")
                .concat(seconds)
            )
        raise NotImplementedError(
            "Spanner PostgreSQL strftime on timestamp only supports '%Y-%m-%d' "
            f"and '%Y-%m-%d %H:%M:%S', got {fmt!r}"
        )

    if op.arg.dtype.is_date() and fmt == "%Y-%m-%d":
        return sa.func.to_char(sa_arg, "YYYY-MM-DD")

    return pg_registry._strftime(sa_arg, t.translate(op.format_str))


def _literal(t, op):
    """Format literals for Spanner PG, attaching UTC offset to timestamp literals."""
    value = op.value
    if value is None:
        return sa.null()
    if (op.dtype.is_timestamp() or isinstance(value, datetime.datetime)) and isinstance(
        value, datetime.datetime
    ):
        if value.tzinfo is None:
            value = value.replace(tzinfo=datetime.timezone.utc)
        else:
            value = value.astimezone(datetime.timezone.utc)
        return sa.literal_column(f"TIMESTAMPTZ '{value.isoformat(sep=' ')}'")
    return pg_registry._literal(t, op)


def sa_format_padded_char_length(translator, op):
    """Spanner PG has no padded CHAR type, so PaddedCharLength is char_length(arg)."""
    return sa.func.char_length(translator.translate(op.arg))


operation_registry.update(
    {
        ops.StringJoin: _string_join,
        ops.HashBytes: _hashbytes,
        ops.Count: _count,
        ops.StandardDev: _standard_dev,
        ops.Cast: _cast,
        ops.Date: _date,
        ops.ExtractEpochSeconds: _extract_epoch_seconds,
        ops.Strftime: _strftime,
        ops.Literal: _literal,
        ops.TableColumn: sa_table_column,
        ops.RandomScalar: fixed_arity(sa.func.gen_random_uuid, 0),
        ops.RStrip: unary(lambda arg: sa.func.rtrim(arg, string.whitespace)),
    }
)
