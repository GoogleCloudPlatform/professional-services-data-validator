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

import importlib.metadata

import ibis
import pytest
from ibis.backends.bigquery.compiler import BigQueryCompiler
from ibis.backends.impala.compiler import ImpalaCompiler
from ibis.backends.mssql.compiler import MsSqlCompiler
from ibis.backends.mysql.compiler import MySQLCompiler
from ibis.backends.postgres.compiler import PostgreSQLCompiler

from data_validation import consts

# Import required in order to register DVT operations.
import third_party.ibis.ibis_addon.operations  # noqa: F401
from third_party.ibis.ibis_cloud_spanner.compiler import SpannerCompiler
from third_party.ibis.ibis_redshift.compiler import RedshiftCompiler
from third_party.ibis.ibis_spanner_postgres.compiler import SpannerPostgresCompiler

try:
    from ibis.backends.snowflake import SnowflakeCompiler
except (ImportError, importlib.metadata.PackageNotFoundError) as exc:
    SnowflakeCompiler = None
    SNOWFLAKE_SKIP_REASON = f"Snowflake compiler unavailable: {exc}"
else:
    SNOWFLAKE_SKIP_REASON = ""

# Note: We do not add pure SQLAlchemy backends (e.g., Db2) to this compiler matrix.
# This matrix uses `ibis.table(..., name="t")` to create an UnboundTable. In Ibis 7+,
# compiling an UnboundTable for an AlchemyBackend invokes `sqlglot` to resolve the
# table's fully qualified name. Because our custom Db2 backend uses a custom dialect
# name ("db2") that `sqlglot` does not natively recognize, it will throw an
# "Unknown dialect" ValueError.
#
# In an actual DVT run, tables are bound to the backend (DatabaseTable), completely
# bypassing `sqlglot` and using SQLAlchemy natively. Testing via `sqlglot` here is
# disconnected from the true execution path and requires misleading monkey patches.

try:
    from third_party.ibis.ibis_teradata.compiler import TeradataCompiler
except ImportError as exc:
    TeradataCompiler = None
    TERADATA_SKIP_REASON = f"Teradata compiler unavailable: {exc}"
else:
    TERADATA_SKIP_REASON = ""

try:
    from third_party.ibis.ibis_oracle.compiler import OracleCompiler
except ModuleNotFoundError as exc:
    OracleCompiler = None
    ORACLE_SKIP_REASON = f"Oracle compiler unavailable: missing {exc.name}"
else:
    ORACLE_SKIP_REASON = ""

TABLE = ibis.table(
    {
        "s": "string",
        "b": "binary",
        "d": "decimal(10, 2)",
        "ts": "timestamp",
    },
    name="t",
)

SPANNER_TABLE = ibis.table(
    {
        "d": "date",
        "ts": "timestamp('UTC')",
        "s": "string",
        "i": "int32",
        "u": "uuid",
    },
    name="t",
)


def _compile(compiler_class, expr):
    return str(compiler_class().to_sql(expr))


def _assert_fragments(sql, expected_fragments, unexpected_fragments):
    for fragment in expected_fragments:
        assert fragment in sql
    for fragment in unexpected_fragments:
        assert fragment not in sql


HASHBYTES_COMPILER_CASES = [
    pytest.param(
        BigQueryCompiler,
        ["TO_HEX(SHA256(t0.`s`))"],
        [],
        id="bigquery",
    ),
    pytest.param(
        PostgreSQLCompiler,
        ["encode(sha256(convert_to(t0.s, 'UTF8')), 'hex')"],
        [],
        id="postgres",
    ),
    pytest.param(
        MySQLCompiler,
        ["sha2(t0.s, '256')"],
        [],
        id="mysql",
    ),
    pytest.param(
        MsSqlCompiler,
        ["hashbytes('SHA2_256'", "convert(VARCHAR(MAX), t0.s)"],
        [],
        id="mssql",
    ),
    pytest.param(
        ImpalaCompiler,
        ["sha2(t0.`s`, 256)"],
        [],
        id="impala",
    ),
    pytest.param(
        RedshiftCompiler,
        ["sha2(t0.s, 256)"],
        [],
        id="redshift",
    ),
    pytest.param(
        SpannerCompiler,
        ["TO_HEX(SHA256(t0.`s`))"],
        [],
        id="spanner",
    ),
    pytest.param(
        SpannerPostgresCompiler,
        ["sha256(CAST(t0.s AS BYTEA))"],
        ["encode(", "convert_to("],
        id="spanner_postgres",
    ),
    pytest.param(
        SnowflakeCompiler,
        ['sha2(t0."s")'],
        [],
        id="snowflake",
        marks=pytest.mark.skipif(
            SnowflakeCompiler is None,
            reason=SNOWFLAKE_SKIP_REASON,
        ),
    ),
    pytest.param(
        TeradataCompiler,
        ['rtrim(hash_sha256(TransUnicodeToUTF8(t0."s")))'],
        [],
        id="teradata",
        marks=pytest.mark.skipif(
            TeradataCompiler is None,
            reason=TERADATA_SKIP_REASON,
        ),
    ),
    pytest.param(
        OracleCompiler,
        ["standard_hash(convert(t0.s, 'UTF8'), 'SHA256')"],
        [],
        id="oracle",
        marks=pytest.mark.skipif(
            OracleCompiler is None,
            reason=ORACLE_SKIP_REASON,
        ),
    ),
]


BINARY_LENGTH_COMPILER_CASES = [
    pytest.param(
        BigQueryCompiler,
        ["LENGTH(t0.`b`)"],
        [],
        id="bigquery",
    ),
    pytest.param(
        PostgreSQLCompiler,
        ["length(t0.b)"],
        [],
        id="postgres",
    ),
    pytest.param(
        MySQLCompiler,
        ["length(t0.b)"],
        [],
        id="mysql",
    ),
    pytest.param(
        MsSqlCompiler,
        ["datalength(t0.b)"],
        [],
        id="mssql",
    ),
    pytest.param(
        ImpalaCompiler,
        ["length(t0.`b`)"],
        [":length"],
        id="impala",
    ),
    pytest.param(
        RedshiftCompiler,
        ["length(t0.b)"],
        [],
        id="redshift",
    ),
    pytest.param(
        SpannerCompiler,
        ["length(t0.`b`)"],
        [":length"],
        id="spanner",
    ),
    pytest.param(
        SpannerPostgresCompiler,
        ["length(t0.b)"],
        [],
        id="spanner_postgres",
    ),
    pytest.param(
        SnowflakeCompiler,
        ['length(t0."b")'],
        [],
        id="snowflake",
        marks=pytest.mark.skipif(
            SnowflakeCompiler is None,
            reason=SNOWFLAKE_SKIP_REASON,
        ),
    ),
    pytest.param(
        TeradataCompiler,
        ['length(t0."b")'],
        [":length"],
        id="teradata",
        marks=pytest.mark.skipif(
            TeradataCompiler is None,
            reason=TERADATA_SKIP_REASON,
        ),
    ),
    pytest.param(
        OracleCompiler,
        ["dbms_lob.getlength(t0.b)"],
        [],
        id="oracle",
        marks=pytest.mark.skipif(
            OracleCompiler is None,
            reason=ORACLE_SKIP_REASON,
        ),
    ),
]


@pytest.mark.parametrize(
    "compiler_class,expected_fragments,unexpected_fragments",
    HASHBYTES_COMPILER_CASES,
)
def test_hashbytes_compiler_matrix(
    compiler_class, expected_fragments, unexpected_fragments
):
    sql = _compile(compiler_class, TABLE.s.hashbytes().name("h"))

    _assert_fragments(sql, expected_fragments, unexpected_fragments)


@pytest.mark.parametrize(
    "compiler_class,expected_fragments,unexpected_fragments",
    BINARY_LENGTH_COMPILER_CASES,
)
def test_binary_length_compiler_matrix(
    compiler_class, expected_fragments, unexpected_fragments
):
    sql = _compile(compiler_class, TABLE.b.byte_length().name("len"))

    _assert_fragments(sql, expected_fragments, unexpected_fragments)


def test_bigquery_epoch_seconds_compiles_timestamp_cast():
    sql = _compile(BigQueryCompiler, TABLE.ts.epoch_seconds().name("epoch"))

    assert "UNIX_SECONDS(CAST(t0.`ts` AS TIMESTAMP))" in sql


@pytest.mark.parametrize(
    "expr,expected_fragments",
    [
        pytest.param(
            SPANNER_TABLE.d.epoch_seconds(),
            ["UNIX_SECONDS(TIMESTAMP(t0.`d`, 'UTC'))"],
            id="date_epoch_seconds",
        ),
        pytest.param(
            SPANNER_TABLE.ts.epoch_seconds(),
            ["UNIX_SECONDS(t0.`ts`)"],
            id="timestamp_epoch_seconds",
        ),
        pytest.param(
            SPANNER_TABLE.d.cast("timestamp"),
            ["TIMESTAMP(t0.`d`, 'UTC')"],
            id="date_cast_naive_timestamp",
        ),
        pytest.param(
            SPANNER_TABLE.d.cast("timestamp('UTC')"),
            ["TIMESTAMP(t0.`d`, 'UTC')"],
            id="date_cast_utc_timestamp",
        ),
        pytest.param(
            SPANNER_TABLE.ts.cast("timestamp"),
            ["t0.`ts` AS `x`"],
            id="timestamp_cast_naive_timestamp",
        ),
        pytest.param(
            SPANNER_TABLE.d.cast("timestamp").epoch_seconds(),
            ["UNIX_SECONDS(TIMESTAMP(t0.`d`, 'UTC'))"],
            id="date_cast_timestamp_epoch_seconds",
        ),
        pytest.param(
            SPANNER_TABLE.ts.cast("timestamp").epoch_seconds(),
            ["UNIX_SECONDS(t0.`ts`)"],
            id="timestamp_cast_timestamp_epoch_seconds",
        ),
        pytest.param(
            SPANNER_TABLE.s.cast("timestamp"),
            ["CAST(t0.`s` AS TIMESTAMP)"],
            id="string_cast_timestamp",
        ),
        pytest.param(
            SPANNER_TABLE.i.cast("timestamp"),
            ["TIMESTAMP_SECONDS(t0.`i`)"],
            id="int_cast_naive_timestamp",
        ),
        pytest.param(
            SPANNER_TABLE.i.cast("timestamp('UTC')"),
            ["TIMESTAMP_SECONDS(t0.`i`)"],
            id="int_cast_utc_timestamp",
        ),
        pytest.param(
            SPANNER_TABLE.i.cast("int64"),
            ["CAST(t0.`i` AS INT64)"],
            id="int_cast_int64",
        ),
        pytest.param(
            SPANNER_TABLE.ts.cast("string"),
            ["CAST(t0.`ts` AS STRING)"],
            id="timestamp_cast_string",
        ),
        pytest.param(
            SPANNER_TABLE.ts.cast("date"),
            ["DATE(t0.`ts`, 'UTC')"],
            id="timestamp_cast_date",
        ),
    ],
)
def test_spanner_epoch_seconds_and_timestamp_casts(expr, expected_fragments):
    """Spanner has no DATETIME type and UNIX_SECONDS does not accept DATE (issue-1876)."""
    sql = _compile(SpannerCompiler, expr.name("x"))

    _assert_fragments(
        sql,
        expected_fragments,
        ["DATETIME", "UNIX_SECONDS(t0.`d`)", "CAST(t0.`d` AS TIMESTAMP)"],
    )


def test_spanner_cast_non_utc_timestamp_raises():
    """Spanner TIMESTAMP casts only support naive or UTC targets."""
    with pytest.raises(TypeError, match="other than 'UTC'"):
        _compile(
            SpannerCompiler,
            SPANNER_TABLE.d.cast("timestamp('Europe/London')").name("x"),
        )


def test_spanner_uuid_string_cast():
    """Spanner UUID columns are normalised to lower case strings (issue-1881)."""
    sql = _compile(
        SpannerCompiler,
        SPANNER_TABLE.u.force_cast(consts.CONFIG_CAST_UUID_STRING).name("x"),
    )

    _assert_fragments(sql, ["lower(CAST(t0.`u` AS STRING))"], ["CASE"])


def test_postgres_decimal_string_cast_compiles_to_char():
    """Bound parameters are expected here, inlining literals is SQL Server specific."""
    sql = _compile(PostgreSQLCompiler, TABLE.d.cast("string").name("dstr"))

    assert "rtrim(to_char(t0.d, :to_char_1), :rtrim_1)" in sql


def test_postgres_fillna_uses_bound_parameter():
    sql = _compile(
        PostgreSQLCompiler,
        TABLE.s.fillna("DEFAULT_REPLACEMENT_STRING").name("ifnull_s"),
    )

    _assert_fragments(
        sql,
        ["coalesce(t0.s, :param_1)"],
        ["'DEFAULT_REPLACEMENT_STRING'"],
    )


@pytest.mark.skipif(OracleCompiler is None, reason=ORACLE_SKIP_REASON)
def test_oracle_binary_uuid_string_cast_keeps_null():
    """A NULL binary UUID must stay NULL (issue 1716).

    Oracle treats NULL as an empty string in concatenation, so injecting the
    hyphens without a NULL check turned a NULL UUID into "----".
    """
    sql = _compile(
        OracleCompiler,
        TABLE.b.force_cast(consts.CONFIG_CAST_UUID_STRING).name("u"),
    )
    case_start = sql.find("CASE WHEN (t0.b IS NULL) THEN NULL ELSE concat(")
    assert case_start != -1
    # All the hyphen concatenation must be inside the CASE expression.
    assert sql.find("concat(") == case_start + len(
        "CASE WHEN (t0.b IS NULL) THEN NULL ELSE "
    )
    assert sql.split("\n")[0].strip().endswith("END AS u")


def test_string_uuid_string_cast_unchanged():
    sql = _compile(
        PostgreSQLCompiler,
        TABLE.s.force_cast(consts.CONFIG_CAST_UUID_STRING).name("u"),
    )
    assert "lower(CAST(t0.s AS TEXT))" in sql
    assert "CASE" not in sql


@pytest.mark.parametrize(
    "expr,expected_fragments,unexpected_fragments",
    [
        pytest.param(
            SPANNER_TABLE.d.epoch_seconds(),
            ["(t0.d - DATE '1970-01-01')"],
            ["date_trunc"],
            id="date_epoch_seconds",
        ),
        pytest.param(
            SPANNER_TABLE.ts.epoch_seconds(),
            ["CAST(EXTRACT(epoch FROM date_trunc('second', t0.ts)) AS BIGINT)"],
            [],
            id="timestamp_epoch_seconds",
        ),
        pytest.param(
            SPANNER_TABLE.d.cast("timestamp"),
            ["CAST(CAST(t0.d AS TEXT) || ", "AS timestamptz)"],
            [],
            id="date_cast_timestamp",
        ),
        pytest.param(
            SPANNER_TABLE.ts.cast("date"),
            ["spanner.date(t0.ts,"],
            ["CAST(t0.ts AS DATE)"],
            id="timestamp_cast_date",
        ),
        pytest.param(
            SPANNER_TABLE.ts.cast("timestamp"),
            ["t0.ts AS x"],
            ["CAST("],
            id="timestamp_cast_timestamp_noop",
        ),
        pytest.param(
            SPANNER_TABLE.s.cast("timestamp"),
            ["CAST(t0.s AS timestamptz)"],
            [],
            id="string_cast_timestamp",
        ),
        pytest.param(
            SPANNER_TABLE.u.force_cast(consts.CONFIG_CAST_UUID_STRING),
            ["lower(CAST(t0.u AS TEXT))"],
            ["CASE"],
            id="uuid_string_cast",
        ),
        pytest.param(
            TABLE.d.cast("string"),
            ["strpos(CAST(t0.d AS TEXT)", "rtrim(rtrim(CAST(t0.d AS TEXT)"],
            ["trim_scale", "to_char"],
            id="decimal_cast_string",
        ),
        pytest.param(
            TABLE.d.count(),
            ["count(CAST(t0.d AS TEXT))"],
            [],
            id="count_decimal",
        ),
        pytest.param(
            TABLE.d.std(),
            ["CASE WHEN (count(CAST(t0.d AS TEXT)) >", "sqrt(CAST(greatest("],
            ["stddev"],
            id="std_decimal",
        ),
        pytest.param(
            ibis.literal("|").join([TABLE.s, TABLE.s]),
            ["array_to_string(ARRAY[t0.s, t0.s]"],
            ["concat_ws"],
            id="string_join",
        ),
        pytest.param(
            SPANNER_TABLE.s.padded_char_length(),
            ["char_length(t0.s)"],
            [],
            id="padded_char_length",
        ),
    ],
)
def test_spanner_postgres_compiler_matrix(
    expr, expected_fragments, unexpected_fragments
):
    sql = _compile(SpannerPostgresCompiler, expr.name("x"))

    _assert_fragments(sql, expected_fragments, unexpected_fragments)
