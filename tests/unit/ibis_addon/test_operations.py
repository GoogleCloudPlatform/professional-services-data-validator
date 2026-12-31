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

import datetime
import decimal
from unittest import mock

import ibis
import ibis.expr.datatypes as dt
import pandas
import pytest
import sqlalchemy as sa
from ibis.backends.bigquery.compiler import BigQueryCompiler
from ibis.backends.impala.compiler import ImpalaCompiler
from ibis.backends.mssql.compiler import MsSqlCompiler

from third_party.ibis.ibis_addon import operations

try:
    from third_party.ibis.ibis_db2.compiler import Db2Compiler
except Exception as exc:
    Db2Compiler = None
    DB2_SKIP_REASON = f"Db2 compiler unavailable: {exc}"
else:
    DB2_SKIP_REASON = ""

try:
    from third_party.ibis.ibis_sybase.compiler import SybaseCompiler
except Exception as exc:
    SybaseCompiler = None
    SYBASE_SKIP_REASON = f"Sybase compiler unavailable: {exc}"
else:
    SYBASE_SKIP_REASON = ""

try:
    from third_party.ibis.ibis_teradata.compiler import TeradataCompiler
except Exception as exc:
    TeradataCompiler = None
    TERADATA_SKIP_REASON = f"Teradata compiler unavailable: {exc}"
else:
    TERADATA_SKIP_REASON = ""

TABLE_DF = pandas.DataFrame([{"column": "value"}])
CLIENT = ibis.pandas.connect({"table": TABLE_DF})
WHERE_FILTER = "id > 100"

SECONDS_IN_A_DAY = 60 * 60 * 24

INT64_MIN = int("-9223372036854775808")


@pytest.fixture
def module_under_test():
    from third_party.ibis.ibis_addon import operations

    return operations


def test_import(module_under_test):
    assert module_under_test is not None


def test_format_raw_sql_expr(module_under_test):
    ibis_table = CLIENT.table("table")

    filters = [operations.compile_raw_sql(ibis_table, WHERE_FILTER)]
    query = ibis_table.filter(filters)

    # Recurse to the boolean filter column expression
    raw_sql_column_expr = query.op().to_expr().op().predicates[0]
    raw_sql = operations.format_raw_sql(ibis_table.column, raw_sql_column_expr)

    assert raw_sql == WHERE_FILTER


@pytest.mark.parametrize(
    "test_input,expected",
    [
        (
            "1970-01-01",
            0,
        ),
        (
            "1970-01-01 00:00:01",
            1,
        ),
        (
            "1970-01-02",
            SECONDS_IN_A_DAY,
        ),
        (
            "1970-02-01 00:00:01",
            (SECONDS_IN_A_DAY * 31) + 1,
        ),
        (
            "1969-12-31",
            -SECONDS_IN_A_DAY,
        ),
        (
            "1969-12-31 23:59:00",
            -60,
        ),
        (
            "1969-12-31 23:59:00Z",
            -60,
        ),
        (
            "1970-01-01T00:00:00Z",
            0,
        ),
        (
            "1970-01-01T01:00:00+01:00",
            0,
        ),
        (
            "1969-12-31T23:00:00-01:00",
            0,
        ),
    ],
)
def test_string_to_epoch(module_under_test, test_input: str, expected: int):
    result = module_under_test.string_to_epoch(test_input)
    assert result == expected


@pytest.mark.parametrize(
    "test_input,expected",
    [
        # Simple input.
        (
            pandas.Series(
                [
                    pandas.to_datetime("1970-01-01 00:00:10"),
                ]
            ),
            pandas.Series(
                [
                    10,
                ]
            ),
        ),
        (
            pandas.Series(
                [
                    pandas.to_datetime("1969-12-31 23:59:50"),
                ]
            ),
            pandas.Series(
                [
                    -10,
                ]
            ),
        ),
        # With NaT.
        (
            pandas.Series(
                [
                    pandas.to_datetime("1970-01-01 00:00:10"),
                    pandas.to_datetime(None),
                ]
            ),
            pandas.Series(
                [
                    10,
                    INT64_MIN // 1_000_000_000,
                ]
            ),
        ),
        # With datetime which is what happens when datetime64[ns] overflows.
        (
            pandas.Series(
                [
                    pandas.to_datetime("1970-01-01 00:00:10"),
                    datetime.date(1000, 1, 1),
                ]
            ),
            pandas.Series(
                [
                    10,
                    -30610224000,
                ]
            ),
        ),
        # With datetime and NaT.
        (
            pandas.Series(
                [
                    datetime.date(1000, 1, 1),
                    pandas.to_datetime(None),
                ]
            ),
            pandas.Series(
                [
                    -30610224000,
                    INT64_MIN // 1_000_000_000,
                ]
            ),
        ),
    ],
)
def test_execute_epoch_seconds_new(
    module_under_test, test_input: pandas.Series, expected: pandas.Series
):
    result = module_under_test.execute_epoch_seconds_new(None, test_input)
    assert list(result) == list(expected)


def test_bigquery_decimal_literal_compiles_without_scientific_notation():
    schema = ibis.schema(
        {
            "id": dt.Decimal(76, 38),
            "small_dec": dt.Decimal(38, 9),
        }
    )
    t = ibis.table(schema, name="dvt_large_decimals")
    large_vals = [
        decimal.Decimal("323456789012345678901234567890"),
        decimal.Decimal("223456789012345678901234567890"),
    ]
    small_vals = [
        decimal.Decimal("123.456"),
        decimal.Decimal("789.012"),
    ]

    sql_large = str(BigQueryCompiler().to_sql(t.filter(t.id.isin(large_vals))))
    sql_small = str(BigQueryCompiler().to_sql(t.filter(t.small_dec.isin(small_vals))))

    assert "BIGNUMERIC '323456789012345678901234567890'" in sql_large
    assert "E+" not in sql_large

    # "NUMERIC" is a substring of "BIGNUMERIC" so check both.
    assert "NUMERIC '123.456'" in sql_small
    assert "BIGNUMERIC" not in sql_small


def _compile_alchemy_where(compiler, table, expr, dialect=None) -> str:
    """Compile the WHERE clause of a SQLAlchemy based Ibis expression with literals inlined.

    table is the unbound ibis.table() used in expr, all of its columns must be decimals.
    Bind parameters are rendered inline so the tests can see how literals are formatted.
    """
    query = compiler.to_ast(expr.op()).queries[0]
    columns = []
    for name, dtype in table.schema().items():
        assert dtype.is_decimal(), f"Unsupported column type in helper: {dtype}"
        columns.append(sa.Column(name, sa.DECIMAL(dtype.precision, dtype.scale)))
    query.context.set_ref(
        table.op(), sa.Table(table.get_name(), sa.MetaData(), *columns)
    )
    where = query._translate(query.where[0])
    return str(where.compile(dialect=dialect, compile_kwargs={"literal_binds": True}))


@pytest.mark.skipif(Db2Compiler is None, reason=DB2_SKIP_REASON)
def test_db2_decimal_literal_compiles_without_scientific_notation():
    schema = ibis.schema({"id": dt.Decimal(31, 0)})
    t = ibis.table(schema, name="dvt_large_decimals")
    vals = [decimal.Decimal("223456789012345678901234567890")]
    expr = t.filter(t.id.isin(vals))

    compiled = _compile_alchemy_where(Db2Compiler, t, expr)
    assert "223456789012345678901234567890" in compiled
    assert "E+" not in compiled


def test_mssql_decimal_literal_compiles_without_scientific_notation():
    schema = ibis.schema({"id": dt.Decimal(38, 0)})
    t = ibis.table(schema, name="dvt_large_decimals")
    vals = [decimal.Decimal("223456789012345678901234567890")]
    expr = t.filter(t.id.isin(vals))

    compiled = _compile_alchemy_where(
        MsSqlCompiler, t, expr, dialect=sa.dialects.mssql.dialect()
    )
    assert "223456789012345678901234567890" in compiled
    assert "E+" not in compiled


@pytest.mark.skipif(SybaseCompiler is None, reason=SYBASE_SKIP_REASON)
def test_sybase_decimal_literal_compiles_without_scientific_notation():
    schema = ibis.schema({"id": dt.Decimal(38, 0)})
    t = ibis.table(schema, name="dvt_large_decimals")
    vals = [decimal.Decimal("223456789012345678901234567890")]
    expr = t.filter(t.id.isin(vals))

    compiled = _compile_alchemy_where(SybaseCompiler, t, expr)
    assert "223456789012345678901234567890" in compiled
    assert "E+" not in compiled


@pytest.mark.skipif(TeradataCompiler is None, reason=TERADATA_SKIP_REASON)
def test_teradata_decimal_literal_compiles():
    schema = ibis.schema({"id": dt.Decimal(38, 0)})
    t = ibis.table(schema, name="dvt_large_decimals")
    vals = [
        decimal.Decimal("523456789012345678901234567891"),
        decimal.Decimal("5.2E+3"),
        # Untyped literals are normalized by Ibis, typed literals are quantized to the
        # type's scale, so this reaches the formatter as Decimal("12.3400").
        ibis.literal(decimal.Decimal("12.34"), type=dt.Decimal(38, 4)),
    ]
    expr = t.filter(t.id.isin(vals))

    sql = TeradataCompiler.to_ast(expr.op()).queries[0].compile()
    assert "Decimal(" not in sql
    assert "E+" not in sql
    assert "523456789012345678901234567891" in sql
    assert "5200" in sql
    assert "12.34" in sql
    assert "12.340" not in sql


@pytest.mark.parametrize(
    "backend_name", ["mysql", "redshift", "snowflake", "postgresql", "oracle"]
)
@pytest.mark.parametrize(
    "text, expected",
    [
        ("1234567890123456789012345678900", "1234567890123456789012345678900"),
        ("0.000000001", "0.000000001"),
        ("12345678901234567890.1200", "12345678901234567890.12"),
        (
            "123456789012345678901234567890.123456789",
            "123456789012345678901234567890.123456789",
        ),
    ],
)
def test_decimal_partition_comparison_compiles_with_fixed_point_literals(
    backend_name, text, expected
):
    if backend_name == "mysql":
        from ibis.backends.mysql.compiler import MySQLCompiler

        compiler = MySQLCompiler
        dialect = sa.dialects.mysql.dialect()
    elif backend_name == "redshift":
        from third_party.ibis.ibis_redshift.compiler import RedshiftCompiler

        compiler = RedshiftCompiler
        dialect = sa.dialects.postgresql.dialect()
    elif backend_name == "postgresql":
        from ibis.backends.postgres import Backend as PostgresBackend

        compiler = PostgresBackend.compiler
        dialect = sa.dialects.postgresql.dialect()
    elif backend_name == "oracle":
        if operations.OracleExprTranslator is None:
            pytest.skip("Oracle compiler unavailable")
        from third_party.ibis.ibis_oracle.compiler import OracleCompiler

        compiler = OracleCompiler
        dialect = sa.dialects.oracle.dialect()
    else:
        from importlib.metadata import PackageNotFoundError

        try:
            from ibis.backends.snowflake import SnowflakeCompiler
            from snowflake.sqlalchemy import dialect as snowflake_dialect
        except (ImportError, PackageNotFoundError):
            pytest.skip("Snowflake compiler unavailable")
        compiler = SnowflakeCompiler
        dialect = snowflake_dialect()

    value = decimal.Decimal(text)
    tup = value.as_tuple()
    scale = max(0, -tup.exponent)
    precision = max(len(tup.digits), scale, 1)
    table = ibis.table(
        {"id": dt.Decimal(max(precision, 38), scale)}, name="dvt_large_decimals"
    )
    # Also verify exact precision when passed with explicit Decimal type (as to_key_literal does).
    expr = table.filter(
        table.id >= ibis.literal(value, type=dt.Decimal(precision, scale))
    )
    where = _compile_alchemy_where(compiler, table, expr, dialect=dialect)
    assert where.endswith(f" >= {expected}")
    # Also verify untyped Decimal literal (up to 38 digits) formats as fixed-point SQL.
    if len(tup.digits) <= 38:
        expr_untyped = table.filter(table.id >= ibis.literal(value))
        where_untyped = _compile_alchemy_where(
            compiler, table, expr_untyped, dialect=dialect
        )
        assert where_untyped.endswith(f" >= {expected}")


def test_bigquery_decimal_literal_trims_trailing_zeros():
    """Typed decimal literals carry trailing zeros to the formatter, literals should not.

    Untyped literals (e.g. t.id.isin([Decimal(...)])) are normalized by Ibis before they
    reach the formatter, so typed literals are needed to exercise the trimming.
    """
    t = ibis.table(
        ibis.schema({"id": dt.Decimal(76, 38), "small_dec": dt.Decimal(38, 9)}),
        name="dvt_large_decimals",
    )
    big = ibis.literal(
        decimal.Decimal("323456789012345678901234567891"), type=dt.Decimal(76, 38)
    )
    small = ibis.literal(decimal.Decimal("12.34"), type=dt.Decimal(38, 9))
    # Confirm Ibis preserved the trailing zeros, otherwise this test proves nothing.
    assert big.op().value.as_tuple().exponent == -38
    assert small.op().value.as_tuple().exponent == -9

    sql = str(
        BigQueryCompiler().to_sql(t.filter((t.id == big) & (t.small_dec == small)))
    )

    assert "BIGNUMERIC '323456789012345678901234567891'" in sql
    assert "NUMERIC '12.34'" in sql
    assert "BIGNUMERIC '12.34'" not in sql
    assert "12.340" not in sql
    assert "567891.0" not in sql


def test_mssql_decimal_literal_trims_trailing_zeros():
    schema = ibis.schema({"id": dt.Decimal(38, 0)})
    t = ibis.table(schema, name="dvt_large_decimals")
    # Typed literals are quantized to the type's scale, untyped literals would be
    # normalized by Ibis before reaching the formatter.
    big = ibis.literal(
        decimal.Decimal("223456789012345678901234567890"), type=dt.Decimal(38, 4)
    )
    small = ibis.literal(decimal.Decimal("12.34"), type=dt.Decimal(38, 9))
    assert big.op().value.as_tuple().exponent == -4
    assert small.op().value.as_tuple().exponent == -9
    expr = t.filter(t.id.isin([big, small]))

    compiled = _compile_alchemy_where(
        MsSqlCompiler, t, expr, dialect=sa.dialects.mssql.dialect()
    )
    assert "IN (223456789012345678901234567890, 12.34)" in compiled
    assert "E+" not in compiled


def test_impala_decimal_literal_compiles():
    """Impala's base literal formatter used repr(), rendering Decimal('...') in SQL."""
    t = ibis.table(ibis.schema({"id": dt.Decimal(38, 0)}), name="dvt_large_decimals")
    sql = ImpalaCompiler.to_sql(
        t.filter(
            t.id.isin(
                [
                    decimal.Decimal("523456789012345678901234567891"),
                    decimal.Decimal("5.2E+3"),
                    decimal.Decimal("12.3400"),
                ]
            )
        )
    )
    assert "Decimal(" not in sql
    assert "E+" not in sql
    assert "IN (523456789012345678901234567891, 5200, 12.34)" in sql


def test_impala_non_decimal_literals_unchanged():
    """Only decimals use the DVT formatter, other literals use the base Impala formatter."""
    t = ibis.table(
        ibis.schema(
            {"i": "int64", "f": "float64", "s": "string", "d": dt.Decimal(38, 2)}
        ),
        name="t",
    )
    sql = ImpalaCompiler.to_sql(
        t.filter((t.i == 1) & (t.f == 1.5) & (t.s == "a'b") & t.d.notnull())
    )
    assert "t0.`i` = 1" in sql
    assert "t0.`f` = 1.5" in sql
    assert "t0.`s` = 'a\\'b'" in sql


def test_impala_non_finite_decimal_literal():
    """Non-finite decimals fall through to the base Impala formatter.

    Ibis will not build a NaN decimal literal expression so we call the formatter directly.
    """
    from third_party.ibis.ibis_impala import registry as impala_registry

    op = mock.Mock(dtype=dt.Decimal(38, 2), value=decimal.Decimal("NaN"))
    assert impala_registry.sa_literal(None, op) == "CAST('NaN' AS DOUBLE)"


@pytest.mark.parametrize(
    "value,dtype",
    [
        (1, dt.int64),
        (1.5, dt.float64),
        ("a'b", dt.string),
        (True, dt.boolean),
        (datetime.date(2026, 12, 2), dt.date),
        (datetime.datetime(2026, 12, 2, 11, 9, 0), dt.timestamp),
        (None, dt.Decimal(38, 2)),
        (decimal.Decimal("NaN"), dt.Decimal(38, 2)),
    ],
)
def test_mssql_literal_delegates_to_base_literal(value, dtype):
    """Only finite decimals get DVT formatting, everything else matches upstream Ibis."""
    from ibis.backends.base.sql.alchemy.registry import _literal as base_literal
    from third_party.ibis.ibis_mssql import registry as mssql_registry

    op = mock.Mock(dtype=dtype, value=value)
    dialect = sa.dialects.mssql.dialect()
    expected = base_literal(None, op).compile(dialect=dialect)
    actual = mssql_registry.sa_format_literal(None, op).compile(dialect=dialect)
    assert str(actual) == str(expected)
    # Compare as strings because Decimal("NaN") != Decimal("NaN").
    assert {k: str(v) for k, v in actual.params.items()} == {
        k: str(v) for k, v in expected.params.items()
    }


def test_mssql_non_finite_decimal_literal_not_bare_identifier():
    """NaN/Infinity must not be rendered as bare words, which SQL Server parses as identifiers.

    They fall back to the standard SQLAlchemy literal, i.e. a bind parameter.
    """
    for v in ("NaN", "Infinity", "-Infinity"):
        sel = MsSqlCompiler.to_sql(ibis.literal(decimal.Decimal(v)))
        compiled = sel.compile(dialect=sa.dialects.mssql.dialect())
        assert str(compiled).startswith("SELECT :param_1 AS")
        assert str(compiled.params["param_1"]) == v


@pytest.mark.parametrize(
    "value,dtype,expected",
    [
        # NULLs fall through to the upstream formatter.
        (None, dt.Decimal(38, 9), "CAST(NULL AS NUMERIC)"),
        (None, dt.Decimal(76, 38), "CAST(NULL AS BIGNUMERIC)"),
        (None, None, "NULL"),
        # Non-finite values cannot be NUMERIC/BIGNUMERIC so are cast to FLOAT64.
        (decimal.Decimal("NaN"), None, "CAST('NaN' AS FLOAT64)"),
        (decimal.Decimal("Infinity"), None, "CAST('inf' AS FLOAT64)"),
        (decimal.Decimal("-Infinity"), None, "CAST('-inf' AS FLOAT64)"),
        # NUMERIC holds at most 29 integer digits.
        (decimal.Decimal("1" * 29), None, "NUMERIC '" + "1" * 29 + "'"),
        (decimal.Decimal("1" * 30), None, "BIGNUMERIC '" + "1" * 30 + "'"),
        (decimal.Decimal("-" + "1" * 29), None, "NUMERIC '-" + "1" * 29 + "'"),
        (decimal.Decimal("-" + "1" * 30), None, "BIGNUMERIC '-" + "1" * 30 + "'"),
        # NUMERIC holds at most 9 fractional digits.
        (decimal.Decimal("0." + "1" * 9), None, "NUMERIC '0." + "1" * 9 + "'"),
        (decimal.Decimal("0." + "1" * 10), None, "BIGNUMERIC '0." + "1" * 10 + "'"),
        (decimal.Decimal("-0." + "1" * 10), None, "BIGNUMERIC '-0." + "1" * 10 + "'"),
        # The literal's type can force BIGNUMERIC for a value that would fit NUMERIC.
        (decimal.Decimal("1"), dt.Decimal(39, 0), "BIGNUMERIC '1'"),
        (decimal.Decimal("1.5"), dt.Decimal(38, 10), "BIGNUMERIC '1.5'"),
        (decimal.Decimal("1.5"), dt.Decimal(38, 9), "NUMERIC '1.5'"),
    ],
)
def test_bigquery_format_literal_branches(value, dtype, expected):
    lit = ibis.literal(value) if dtype is None else ibis.literal(value, type=dtype)
    sql = str(BigQueryCompiler().to_sql(lit.name("x")))
    # Match the whole select expression because NUMERIC is a substring of BIGNUMERIC.
    assert f"SELECT {expected} AS `x`" in sql


@pytest.mark.parametrize(
    "value,dtype,expected",
    [
        # Normalized untyped literals can carry an exponent, e.g. 2.234...78E+28.
        (
            decimal.Decimal("22345678901234567890123456780"),
            None,
            "NUMERIC '22345678901234567890123456780'",
        ),
        (decimal.Decimal("5.2E+3"), None, "NUMERIC '5200'"),
        # Typed literals carry trailing zeros to the formatter.
        (decimal.Decimal("12.34"), dt.Decimal(38, 9), "NUMERIC '12.34'"),
        # Spanner has no BIGNUMERIC, and upstream raises for non (38, 9)/(76, 38) types.
        (decimal.Decimal("1.5"), dt.Decimal(76, 38), "NUMERIC '1.5'"),
        (decimal.Decimal("1"), dt.Decimal(10, 2), "NUMERIC '1'"),
        (
            decimal.Decimal("323456789012345678901234567891"),
            None,
            "NUMERIC '323456789012345678901234567891'",
        ),
        # Non-decimal, NULL and non-finite literals use the upstream formatter.
        (None, dt.Decimal(38, 9), "CAST(NULL AS NUMERIC)"),
        (decimal.Decimal("NaN"), None, "CAST('NaN' AS FLOAT64)"),
        (1, dt.int64, "1"),
        ("a'b", dt.string, "'a\\'b'"),
    ],
)
def test_spanner_literal(value, dtype, expected):
    from third_party.ibis.ibis_cloud_spanner.compiler import SpannerCompiler

    lit = ibis.literal(value) if dtype is None else ibis.literal(value, type=dtype)
    sql = SpannerCompiler.to_sql(lit.name("x"))
    assert f"SELECT {expected} AS `x`" in sql
    assert "BIGNUMERIC" not in sql


def test_null_decimal_literal():
    expr = ibis.literal(None, type=dt.Decimal(10, 2))
    # Test that compiling NULL decimal literal does not raise TypeError
    mssql_res = MsSqlCompiler.to_ast(expr.op()).queries[0]._translate(expr.op())
    assert str(mssql_res) == "NULL"

    if Db2Compiler is not None:
        db2_res = Db2Compiler.to_ast(expr.op()).queries[0]._translate(expr.op())
        assert str(db2_res) == "NULL"

    if SybaseCompiler is not None:
        sybase_res = SybaseCompiler.to_ast(expr.op()).queries[0]._translate(expr.op())
        assert str(sybase_res) == "NULL"

    if TeradataCompiler is not None:
        teradata_res = (
            TeradataCompiler.to_ast(expr.op()).queries[0]._translate(expr.op())
        )
        assert str(teradata_res) == "NULL"


def test_sum_decimal_dtype_preserves_scale(module_under_test):
    t = ibis.table(
        [
            ("d0", "decimal(38, 0)"),
            ("d1", "decimal(10, 1)"),
            ("d5", "decimal(20, 5)"),
        ],
        name="t",
    )
    assert t.d0.sum().type() == ibis.dtype("decimal(38, 0)")
    assert t.d1.sum().type() == ibis.dtype("decimal(38, 1)")
    assert t.d5.sum().type() == ibis.dtype("decimal(38, 5)")
