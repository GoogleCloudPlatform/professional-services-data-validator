# Copyright 2020 Google LLC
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

"""The Ibis Addons Operations are intended to help facilitate new expressions
when required before they can be pushed upstream to Ibis.

Raw SQL Filters:
The ability to inject RawSQL into a query DNE in Ibis.  It must be built out
and applied to each Ibis Data Source directly as each has
extended its own registry.  Eventually this can potentially be pushed to
Ibis as an override, though it would not apply for Pandas and other
non-textual languages.
"""

import datetime
import dateutil
import string
from typing import Union

import ibis
import ibis.expr.datatypes as dt
import ibis.expr.operations as ops
import ibis.expr.rules as rlz
import numpy as np
import pandas as pd
import sqlalchemy as sa
from ibis.common.annotations import attribute
from ibis.backends.base import BaseBackend
from ibis.backends.base.sql.alchemy import BaseAlchemyBackend
from ibis.backends.base.sql.alchemy.registry import _cast as sa_fixed_cast
from ibis.backends.base.sql.alchemy.translator import AlchemyExprTranslator
from ibis.backends.base.sql.compiler.translator import ExprTranslator
from ibis.backends.base.sql.registry import fixed_arity
import third_party.ibis.ibis_pandas
import third_party.ibis.ibis_pyarrow  # noqa: F401
from third_party.ibis.ibis_addon.api import check_ifnull_default_literal
from third_party.ibis.ibis_addon.literals import (
    format_decimal_literal,
    is_finite_decimal_literal,
)

from ibis.backends.bigquery.compiler import BigQueryExprTranslator
from ibis.backends.bigquery.registry import bigquery_cast
from ibis.backends.impala.compiler import ImpalaExprTranslator
from ibis.backends.mssql.compiler import MsSqlExprTranslator
from ibis.backends.mysql.compiler import MySQLExprTranslator
from ibis.backends.pandas.dispatch import execute_node
from ibis.backends.postgres.compiler import PostgreSQLExprTranslator
from ibis.expr.types import (
    BinaryValue,
    NumericValue,
    StringValue,
    DateValue,
    TimeValue,
    TimestampValue,
)

# Do not remove these lines, they trigger patching of Ibis code.
# We patch Ibis native compilers/backends directly.
import third_party.ibis.ibis_mysql  # noqa
import third_party.ibis.ibis_postgres  # noqa

from third_party.ibis.ibis_cloud_spanner.compiler import SpannerExprTranslator
from third_party.ibis.ibis_redshift.compiler import RedShiftExprTranslator
from third_party.ibis.ibis_spanner_postgres.compiler import (
    SpannerPostgresExprTranslator,
)
from third_party.ibis.ibis_spanner_postgres import (
    registry as spanner_postgres_registry,
)

from third_party.ibis.ibis_mssql import registry as mssql_registry
from third_party.ibis.ibis_bigquery import registry as bigquery_registry
from third_party.ibis.ibis_impala import registry as impala_registry
from third_party.ibis.ibis_postgres import registry as postgres_registry

# DB2 requires ibm_db_dbi
try:
    from third_party.ibis.ibis_db2.compiler import Db2ExprTranslator
    from third_party.ibis.ibis_db2_zos.compiler import Db2zOSExprTranslator
except Exception:
    Db2ExprTranslator = None
    Db2zOSExprTranslator = None

# Oracle requires oracledb
try:
    from third_party.ibis.ibis_oracle.compiler import OracleExprTranslator
    from third_party.ibis.ibis_oracle import registry as oracle_registry
except Exception:
    OracleExprTranslator = None

# TD requires teradatasql
try:
    from third_party.ibis.ibis_teradata.compiler import TeradataExprTranslator
except Exception:
    TeradataExprTranslator = None

# Snowflake requires snowflake-sqlalchemy
try:
    from ibis.backends.snowflake import SnowflakeExprTranslator
    from third_party.ibis.ibis_snowflake import registry as snowflake_registry
except Exception:
    SnowflakeExprTranslator = None

# Sybase requires sqlalchemy_sybase package.
try:
    from third_party.ibis.ibis_sybase.compiler import SybaseExprTranslator
except Exception:
    SybaseExprTranslator = None

# Cast of datetime64 NaT to int64 and then in seconds results in the value below.
# We need to use this value in the datetime.date simulation of the datetime64 behaviour.
NAT_INT64_MIN_IN_SECONDS = np.iinfo(np.int64).min // 1_000_000_000


class BinaryLength(ops.Value):
    arg: ops.Value[Union[dt.Binary, dt.String]]
    dtype = dt.int32
    shape = rlz.shape_like("arg")


class PaddedCharLength(ops.Value):
    arg: ops.Value[dt.String]
    dtype = dt.int32
    shape = rlz.shape_like("arg")


class ToChar(ops.Value):
    arg: ops.Value[Union[dt.Decimal, dt.Float64, dt.Date, dt.Time, dt.Timestamp]]
    fmt: ops.Value[dt.String]
    dtype = dt.string
    shape = rlz.shape_like("arg")


class RawSQL(ops.Comparison):
    pass


def compile_binary_length(binary_value):
    return BinaryLength(binary_value).to_expr()


def compile_padded_char_length(char_value):
    return PaddedCharLength(char_value).to_expr()


def compile_to_char(numeric_value, fmt):
    return ToChar(numeric_value, fmt=fmt).to_expr()


@bigquery_cast.register(str, dt.Binary, dt.String)
def bigquery_cast_from_binary_generate(compiled_arg, from_, to):
    """Cast of binary to string should be hex conversion."""
    return f"TO_HEX({compiled_arg})"


@bigquery_cast.register(str, dt.String, dt.Binary)
def bigquery_cast_to_binary_generate(compiled_arg, from_, to):
    """Cast of binary to string should be hex conversion."""
    return f"FROM_HEX({compiled_arg})"


def format_hashbytes_teradata(translator, op):
    arg = translator.translate(op.arg)
    if op.how == "sha256":
        return f"rtrim(hash_sha256(TransUnicodeToUTF8({arg})))"
    elif op.how == "sha512":
        return f"rtrim(hash_sha512({arg}))"
    elif op.how == "md5":
        return f"rtrim(hash_md5({arg}))"
    else:
        raise ValueError(f"unexpected value for 'how': {op.how}")


def strftime_mysql(translator, op):
    arg = op.arg
    format_string = op.format_str
    arg_formatted = translator.translate(arg)
    arg_type = arg.dtype
    fmt_string = translator.translate(format_string)
    if isinstance(arg_type, dt.Timestamp):
        fmt_string = "%Y-%m-%d %H:%i:%S"
    return sa.func.date_format(arg_formatted, fmt_string)


def format_hashbytes_alchemy(translator, op):
    arg = translator.translate(op.arg)
    if op.how == "sha256":
        return f"sha2({arg}, 256)"
    elif op.how == "md5":
        return f"md5({arg})"
    else:
        raise ValueError(f"unexpected value for 'how': {op.how}")


def format_hashbytes_base(translator, op):
    arg = translator.translate(op.arg)
    return f"sha2({arg}, 256)"


def compile_raw_sql(table, sql):
    op = RawSQL(table[table.columns[0]].cast(dt.string), ibis.literal(sql))
    return op.to_expr()


def format_raw_sql(translator, op):
    rand_col, raw_sql = op.args
    return raw_sql.args[0]


def sa_format_raw_sql(translator, op):
    rand_col, raw_sql = op.args
    return sa.literal_column(f"({raw_sql.args[0]})")


def sa_format_hashbytes_mysql(translator, op):
    arg = translator.translate(op.arg)
    hash_func = sa.func.sha2(arg, sa.sql.literal_column("'256'"))
    return hash_func


def sa_format_hashbytes_redshift(translator, op):
    arg = translator.translate(op.arg)
    return sa.sql.literal_column(f"sha2({arg}, 256)")


def sa_format_to_char(translator, op):
    arg = translator.translate(op.arg)
    fmt = translator.translate(op.fmt)
    return sa.func.to_char(arg, fmt)


def sa_format_binary_length(translator, op):
    arg = translator.translate(op.arg)
    return sa.func.length(arg)


def sa_cast_mysql(t, op):
    # Add cast from numeric to string
    arg = op.arg
    typ = op.to
    arg_dtype = arg.dtype

    sa_arg = t.translate(arg)
    # Specialize going from numeric(p,s>0) to string
    if (
        arg_dtype.is_decimal()
        and arg_dtype.scale
        and arg_dtype.scale > 0
        and typ.is_string()
    ):
        # When casting a number to string MySQL includes the full scale, e.g.:
        #   SELECT CAST(CAST(100 AS DECIMAL(5,2)) AS CHAR);
        #     100.00
        # This doesn't match most engines which would return "100".
        # We've used a workaround from StackOverflow:
        #   https://stackoverflow.com/a/20111398
        return sa_fixed_cast(t, op) + sa.literal(0)
    elif arg_dtype.is_binary() and typ.is_string():
        # Binary to string cast is a "to hex" conversion for DVT.
        return sa.func.lower(sa.func.hex(sa_arg))
    elif arg_dtype.is_string() and typ.is_binary():
        # Binary from string cast is a "from hex" conversion for DVT.
        return sa.func.unhex(sa_arg)

    # Follow the original Ibis code path.
    return sa_fixed_cast(t, op)


def sa_format_random(t, op):
    return sa.func.RANDOM()


# Native BigQueryType/BigQuerySchema mapping is used in Ibis 7.1.0


def string_to_epoch(ts: str) -> int:
    """Function to convert string timestamp to epoch seconds"""
    try:
        if pd.isna(ts):
            # Casting datetime64 to int64 uses the minimum possible int64 when it
            # encounters NaT. Simulating the same here for when auto cast fails.
            return NAT_INT64_MIN_IN_SECONDS
        parsed_ts = dateutil.parser.isoparse(ts)
        if parsed_ts.tzinfo is None:
            parsed_ts = parsed_ts.replace(tzinfo=datetime.timezone.utc)
        parsed_ts = parsed_ts.astimezone(datetime.timezone.utc)
        return (
            parsed_ts - datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
        ).total_seconds()
    except (ValueError, OSError):
        # Support DATE '0001-01-01' which throws error when converted to UTC
        # Catching OSError above because all dates prior to 1970 fail in astimezone on Windows.
        parsed_ts = dateutil.parser.isoparse(ts)
        return (parsed_ts - datetime.datetime(1970, 1, 1)).total_seconds()


@execute_node.register(ops.ExtractEpochSeconds, (datetime.datetime, pd.Series))
def execute_epoch_seconds_new(op, data, **kwargs):
    convert = data.astype
    try:
        series = convert(np.int64)
        # We need int64 below because NaT overflows int32.
        return (series // 1_000_000_000).astype(np.int64)
    except (TypeError, ValueError):
        # Catch 'TypeError' or 'ValueError' for large timestamps beyond max datetime64[ns] as per Issue #1053
        # Cast to string instead to work around datetime64[ns] limitation
        series = data.astype("string")
        epoch_series = series.map(string_to_epoch)
        return epoch_series


def _dvt_list_tables(self, like=None, database=None) -> list:
    """Alternative to BaseAlchemyBackend.list_tables that does not include views in the result."""
    tables = self.inspector.get_table_names(schema=database)
    return self._filter_with_like(tables, like)


def _sa_whitespace_rstrip(t, op):
    sa_arg = t.translate(op.arg)
    return sa.func.rtrim(sa_arg, string.whitespace)


def _sa_coalesce_with_literal(t, op):
    """Inline literal default value in COALESCE to prevent parameterization.

    Used by engines that either do not support query parameters in this context
    (Db2 z/OS) or have strict parameter count limits (SQL Server).
    """
    sa_args = []
    for arg in op.arg:
        if (
            isinstance(arg, ops.Literal)
            and arg.dtype.is_string()
            and arg.value is not None
        ):
            check_ifnull_default_literal(arg.value)
            sa_args.append(sa.literal_column(f"'{arg.value}'"))
        else:
            sa_args.append(t.translate(arg))

    return sa.func.coalesce(*sa_args)


execute_epoch_seconds = execute_epoch_seconds_new

BinaryValue.byte_length = compile_binary_length

StringValue.padded_char_length = compile_padded_char_length

NumericValue.to_char = compile_to_char
DateValue.to_char = compile_to_char
TimeValue.to_char = compile_to_char
TimestampValue.to_char = compile_to_char

# This is an additional DVT only method. We tag this onto BaseAlchemyBackend
# so we can piggy back Ibis code rather than writing metadata queries for all engines.
BaseAlchemyBackend.dvt_list_tables = _dvt_list_tables

# Default to False for native SQL tuple/struct IN expression support.
# Backends supporting native tuple IN (e.g., PostgreSQL, MySQL, Snowflake, Oracle, Db2)
# override this method to return True in their respective packages.
BaseBackend.dvt_tuple_in_supported = lambda self: False

BigQueryExprTranslator._registry[ops.HashBytes] = bigquery_registry.format_hashbytes
BigQueryExprTranslator._registry[RawSQL] = format_raw_sql
BigQueryExprTranslator._registry[ops.Strftime] = bigquery_registry.strftime
BigQueryExprTranslator._registry[BinaryLength] = bigquery_registry.format_binary_length
BigQueryExprTranslator._registry[ops.ExtractEpochSeconds] = (
    bigquery_registry.extract_epoch_seconds
)
BigQueryExprTranslator._registry[ops.Literal] = bigquery_registry.format_literal

AlchemyExprTranslator._registry[RawSQL] = format_raw_sql
AlchemyExprTranslator._registry[ops.HashBytes] = format_hashbytes_alchemy
AlchemyExprTranslator._registry[PaddedCharLength] = AlchemyExprTranslator._registry[
    ops.StringLength
]
ExprTranslator._registry[RawSQL] = format_raw_sql
ExprTranslator._registry[ops.HashBytes] = format_hashbytes_base
# Base length of padded string is the same as for a standard string.
ExprTranslator._registry[PaddedCharLength] = ExprTranslator._registry[ops.StringLength]

ImpalaExprTranslator._registry[ops.Cast] = impala_registry.sa_cast
ImpalaExprTranslator._registry[RawSQL] = format_raw_sql
ImpalaExprTranslator._registry[ops.HashBytes] = impala_registry.sa_format_hashbytes
ImpalaExprTranslator._registry[ops.RandomScalar] = fixed_arity("RAND", 0)
ImpalaExprTranslator._registry[ops.Strftime] = impala_registry.sa_strftime
ImpalaExprTranslator._registry[BinaryLength] = fixed_arity("length", 1)
ImpalaExprTranslator._registry[ops.Literal] = impala_registry.sa_literal


def _use_fixed_point_decimal_literals(registry):
    base_literal = registry[ops.Literal]

    def literal(translator, op):
        # These dialects interpret exponent notation as floating point.
        if is_finite_decimal_literal(op):
            return sa.literal_column(format_decimal_literal(op.value))
        return base_literal(translator, op)

    registry[ops.Literal] = literal


if OracleExprTranslator:
    _use_fixed_point_decimal_literals(OracleExprTranslator._registry)
    OracleExprTranslator._registry[RawSQL] = sa_format_raw_sql
    OracleExprTranslator._registry[ops.HashBytes] = oracle_registry.format_hashbytes
    OracleExprTranslator._registry[ToChar] = sa_format_to_char
    OracleExprTranslator._registry[BinaryLength] = oracle_registry.format_binary_length
    OracleExprTranslator._registry[ops.RStrip] = _sa_whitespace_rstrip
    OracleExprTranslator._registry[PaddedCharLength] = OracleExprTranslator._registry[
        ops.StringLength
    ]

_use_fixed_point_decimal_literals(PostgreSQLExprTranslator._registry)
PostgreSQLExprTranslator._registry[ops.HashBytes] = (
    postgres_registry.sa_format_hashbytes
)
PostgreSQLExprTranslator._registry[RawSQL] = sa_format_raw_sql
PostgreSQLExprTranslator._registry[ToChar] = sa_format_to_char
PostgreSQLExprTranslator._registry[ops.Cast] = postgres_registry.sa_cast_postgres
PostgreSQLExprTranslator._registry[BinaryLength] = sa_format_binary_length
PostgreSQLExprTranslator._registry[ops.ExtractEpochSeconds] = (
    postgres_registry.sa_epoch_seconds
)
PostgreSQLExprTranslator._registry[PaddedCharLength] = (
    postgres_registry.sa_format_postgres_padded_char_length
)


MsSqlExprTranslator._registry[ops.Literal] = mssql_registry.sa_format_literal
MsSqlExprTranslator._registry[ops.HashBytes] = mssql_registry.sa_format_hashbytes
MsSqlExprTranslator._registry[RawSQL] = sa_format_raw_sql
MsSqlExprTranslator._registry[ops.StringJoin] = mssql_registry.sa_string_join
MsSqlExprTranslator._registry[ops.RandomScalar] = mssql_registry.sa_format_new_id
MsSqlExprTranslator._registry[ops.StringLength] = mssql_registry.sa_format_string_length
MsSqlExprTranslator._registry[ops.Strftime] = mssql_registry.strftime
MsSqlExprTranslator._registry[ops.Cast] = mssql_registry.sa_cast_mssql
MsSqlExprTranslator._registry[BinaryLength] = mssql_registry.sa_format_binary_length
MsSqlExprTranslator._registry[ops.TableColumn] = mssql_registry.sa_table_column
MsSqlExprTranslator._registry[ops.ExtractEpochSeconds] = mssql_registry.sa_epoch_seconds
MsSqlExprTranslator._registry[ops.RStrip] = mssql_registry.sa_whitespace_rstrip
MsSqlExprTranslator._registry[ops.Mean] = mssql_registry.sa_format_mean
MsSqlExprTranslator._registry[ops.Sum] = mssql_registry.sa_format_sum
MsSqlExprTranslator._registry[ops.Coalesce] = _sa_coalesce_with_literal
MsSqlExprTranslator._registry[PaddedCharLength] = MsSqlExprTranslator._registry[
    ops.StringLength
]

_use_fixed_point_decimal_literals(MySQLExprTranslator._registry)
MySQLExprTranslator._registry[ops.Cast] = sa_cast_mysql
MySQLExprTranslator._registry[RawSQL] = sa_format_raw_sql
MySQLExprTranslator._registry[ops.HashBytes] = sa_format_hashbytes_mysql
MySQLExprTranslator._registry[ops.Strftime] = strftime_mysql
MySQLExprTranslator._registry[BinaryLength] = sa_format_binary_length

_use_fixed_point_decimal_literals(RedShiftExprTranslator._registry)
RedShiftExprTranslator._registry[ops.HashBytes] = sa_format_hashbytes_redshift
RedShiftExprTranslator._registry[RawSQL] = sa_format_raw_sql
RedShiftExprTranslator._registry[BinaryLength] = sa_format_binary_length
RedShiftExprTranslator._registry[PaddedCharLength] = RedShiftExprTranslator._registry[
    ops.StringLength
]

if Db2ExprTranslator:
    Db2ExprTranslator._registry[RawSQL] = sa_format_raw_sql
    Db2ExprTranslator._registry[BinaryLength] = sa_format_binary_length
    Db2ExprTranslator._registry[ops.RStrip] = _sa_whitespace_rstrip
    Db2ExprTranslator._registry[PaddedCharLength] = Db2ExprTranslator._registry[
        ops.StringLength
    ]

if Db2zOSExprTranslator:
    Db2zOSExprTranslator._registry[RawSQL] = sa_format_raw_sql
    Db2zOSExprTranslator._registry[BinaryLength] = sa_format_binary_length
    Db2zOSExprTranslator._registry[ops.Coalesce] = _sa_coalesce_with_literal
    Db2zOSExprTranslator._registry[PaddedCharLength] = Db2zOSExprTranslator._registry[
        ops.StringLength
    ]

SpannerExprTranslator._registry[RawSQL] = format_raw_sql
SpannerExprTranslator._registry[ops.HashBytes] = bigquery_registry.format_hashbytes
SpannerExprTranslator._registry[BinaryLength] = fixed_arity("length", 1)

SpannerPostgresExprTranslator._registry[RawSQL] = sa_format_raw_sql
SpannerPostgresExprTranslator._registry[BinaryLength] = sa_format_binary_length
SpannerPostgresExprTranslator._registry[PaddedCharLength] = (
    spanner_postgres_registry.sa_format_padded_char_length
)

if TeradataExprTranslator:
    TeradataExprTranslator._registry[RawSQL] = format_raw_sql
    TeradataExprTranslator._registry[ops.HashBytes] = format_hashbytes_teradata
    TeradataExprTranslator._registry[BinaryLength] = fixed_arity("length", 1)
    TeradataExprTranslator._registry[PaddedCharLength] = (
        TeradataExprTranslator._registry[ops.StringLength]
    )

if SnowflakeExprTranslator:
    _use_fixed_point_decimal_literals(SnowflakeExprTranslator._registry)
    SnowflakeExprTranslator._registry[ops.Cast] = snowflake_registry.cast_snowflake
    SnowflakeExprTranslator._registry[ops.HashBytes] = (
        snowflake_registry.format_hashbytes_snowflake
    )
    SnowflakeExprTranslator._registry[RawSQL] = sa_format_raw_sql
    SnowflakeExprTranslator._registry[ops.ExtractEpochSeconds] = (
        snowflake_registry.epoch_time_snowflake
    )
    SnowflakeExprTranslator._registry[ops.RandomScalar] = sa_format_random
    SnowflakeExprTranslator._registry[BinaryLength] = sa_format_binary_length
    SnowflakeExprTranslator._registry[ops.RStrip] = _sa_whitespace_rstrip

if SybaseExprTranslator:
    SybaseExprTranslator._registry[BinaryLength] = (
        mssql_registry.sa_format_binary_length
    )
    SybaseExprTranslator._registry[RawSQL] = sa_format_raw_sql
    SybaseExprTranslator._registry[PaddedCharLength] = (
        mssql_registry.sa_format_string_length
    )
    SybaseExprTranslator._registry[ops.Mean] = mssql_registry.sa_format_mean
    SybaseExprTranslator._registry[ops.Sum] = mssql_registry.sa_format_sum


# -------------------------------------------------------------------------
# Monkey patch for Ibis Sum aggregate type inference
#
# Standard upstream Ibis implementation:
#   - ops.Sum.dtype (ibis/expr/operations/reductions.py):
#       Hardcodes scale=max(dtype.scale, 2) while capping precision=max(dtype.precision, 38),
#       stealing 2 integer digits from scale-0 decimals such as NUMBER(38, 0).
#
# PyArrow execution patches live in third_party/ibis/ibis_pyarrow/execution.py.
# -------------------------------------------------------------------------


def _sum_dtype(self):
    dtype = self.arg.dtype
    if dtype.is_boolean():
        return dt.int64
    elif dtype.is_integer():
        return dt.int64
    elif dtype.is_unsigned_integer():
        return dt.uint64
    elif dtype.is_floating():
        return dt.float64
    elif dtype.is_decimal():
        return dt.Decimal(
            precision=(
                max(dtype.precision, 38) if dtype.precision is not None else None
            ),
            scale=dtype.scale,
        )
    else:
        raise TypeError(f"Cannot compute sum of {dtype} values")


ops.Sum.__attributes__["dtype"] = attribute(_sum_dtype)
