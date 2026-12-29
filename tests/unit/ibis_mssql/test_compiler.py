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

"""SQL Server only compiler tests.

Tests that compare compiled SQL across multiple engines belong in
tests/unit/ibis_addon/test_compiler_matrix.py.
"""

from unittest import mock

import ibis
import pytest
import sqlalchemy as sa
from ibis.backends.mssql.compiler import MsSqlCompiler
from sqlalchemy.dialects import mssql

from data_validation import consts
from third_party.ibis.ibis_mssql import Backend

# Import required in order to register DVT operations.
import third_party.ibis.ibis_addon.operations  # noqa: F401

TABLE = ibis.table(
    {
        "f32": "float32",
        "f64": "float64",
        "d": "decimal(10, 2)",
        "d0": "decimal(10, 0)",
        "dt": "date",
        "ts": "timestamp",
        "b": "binary",
        "bo": "boolean",
        "s": "string",
    },
    name="t",
)

INLINE_LITERAL_CASES = [
    pytest.param(
        TABLE.f32.cast("string"), "format(t0.f32, 'G')", id="float32_to_string"
    ),
    pytest.param(
        TABLE.f64.cast("string"), "format(t0.f64, 'G')", id="float64_to_string"
    ),
    pytest.param(
        TABLE.d.cast("string"), "format(t0.d, '0.##')", id="decimal_to_string"
    ),
    pytest.param(
        TABLE.dt.strftime("%Y-%m-%d"),
        "convert(VARCHAR, t0.dt, 23)",
        id="date_strftime",
    ),
    pytest.param(
        TABLE.ts.strftime("%Y-%m-%d %H:%M:%S"),
        "convert(VARCHAR, t0.ts, 20)",
        id="timestamp_strftime",
    ),
    pytest.param(
        TABLE.ts.strftime("%Y-%m-%d %H:%M:%S.%f"),
        "convert(VARCHAR, t0.ts, 21)",
        id="timestamp_fraction_strftime",
    ),
    pytest.param(
        TABLE.b.cast("string"),
        "lower(convert(VARCHAR(MAX), t0.b, 2))",
        id="binary_to_string",
    ),
    pytest.param(
        TABLE.s.cast("binary"),
        "convert(VARBINARY(MAX), t0.s, 2)",
        id="string_to_binary",
    ),
    pytest.param(
        TABLE.bo.cast("string"),
        "CASE WHEN (t0.bo = 0) THEN 'false' WHEN (t0.bo = 1) THEN 'true' ELSE NULL END",
        id="boolean_to_string",
    ),
]


def _compile(expr):
    return MsSqlCompiler().to_sql(expr)


def _compile_sql(expr) -> str:
    return str(_compile(expr))


def _money_table():
    """Table with columns as reflected by SQLAlchemy."""
    backend = Backend()
    backend._schemas = {}
    backend._get_sqla_table = mock.Mock(
        return_value=sa.Table(
            "t",
            sa.MetaData(),
            sa.Column("col_money", mssql.MONEY()),
            sa.Column("col_smallmoney", mssql.SMALLMONEY()),
            sa.Column("col_dec_19_4", sa.NUMERIC(19, 4)),
            sa.Column("col_dec_10_4", sa.NUMERIC(10, 4)),
        )
    )
    return backend.table("t")


def _money_custom_query():
    """Custom query with columns as described by sp_describe_first_result_set."""
    columns = [
        ("col_money", "money", 19),
        ("col_smallmoney", "smallmoney", 10),
        ("col_dec_19_4", "decimal(19,4)", 19),
        ("col_dec_10_4", "decimal(10,4)", 10),
    ]
    backend = Backend()
    backend.list_tables = mock.Mock(return_value=[])
    backend.begin = mock.MagicMock()
    backend.begin().__enter__().execute().mappings.return_value = [
        {
            "name": name,
            "system_type_name": type_name,
            "precision": precision,
            "scale": 4,
            "is_nullable": True,
        }
        for name, type_name, precision in columns
    ]
    return backend.sql("SELECT * FROM t")


@pytest.mark.parametrize("get_table", [_money_table, _money_custom_query])
@pytest.mark.parametrize(
    "column,expected_mean,expected_sum",
    [
        (
            "col_money",
            "avg(CAST(t0.col_money AS NUMERIC(38, 14)))",
            "sum(CAST(t0.col_money AS NUMERIC(38, 4)))",
        ),
        (
            "col_smallmoney",
            "avg(CAST(t0.col_smallmoney AS NUMERIC(38, 14)))",
            "sum(CAST(t0.col_smallmoney AS NUMERIC(38, 4)))",
        ),
        # Decimals with the same precision and scale as money types are not cast.
        ("col_dec_19_4", "avg(t0.col_dec_19_4)", "sum(t0.col_dec_19_4)"),
        ("col_dec_10_4", "avg(t0.col_dec_10_4)", "sum(t0.col_dec_10_4)"),
    ],
)
def test_mean_and_sum_cast_money_to_numeric(
    get_table, column, expected_mean, expected_sum
):
    """AVG(money) and SUM(money) return money, which truncates averages and can overflow."""
    table = get_table()

    assert expected_mean in _compile_sql(table[column].mean())
    assert expected_sum in _compile_sql(table[column].sum())


def test_fillna_inlines_literal():
    sql = _compile_sql(TABLE.s.fillna("DEFAULT_REPLACEMENT_STRING").name("ifnull_s"))

    assert "coalesce(t0.s, 'DEFAULT_REPLACEMENT_STRING')" in sql
    assert ":param_1" not in sql


def test_fillna_rejects_invalid_replacement_string():
    with pytest.raises(ValueError, match="contains invalid characters"):
        _compile_sql(TABLE.s.fillna("bad'val").name("ifnull_s"))


def test_fillna_numeric_literal_not_inlined():
    sql = _compile_sql(TABLE.d.fillna(0).name("ifnull_d"))

    assert "coalesce(t0.d, :param_1)" in sql


def test_coalesce_multi_argument():
    sql_cols = _compile_sql(ibis.coalesce(TABLE.s, TABLE.s, "X").name("coal"))
    sql_lits = _compile_sql(ibis.coalesce(TABLE.s, "A", "X").name("coal"))
    sql_null = _compile_sql(
        ibis.coalesce(TABLE.s, ibis.literal(None, type="string"), "X").name("coal"),
    )

    assert "coalesce(t0.s, t0.s, 'X')" in sql_cols
    assert "coalesce(t0.s, 'A', 'X')" in sql_lits
    assert "coalesce(t0.s, NULL, 'X')" in sql_null
    with pytest.raises(ValueError, match="contains invalid characters"):
        _compile_sql(ibis.coalesce(TABLE.s, "bad'val", "X").name("coal"))


def test_coalesce_column_only():
    sql = _compile_sql(ibis.coalesce(TABLE.s, TABLE.s).name("coal"))

    assert "coalesce(t0.s, t0.s)" in sql


def test_coalesce_single_argument():
    sql = _compile_sql(ibis.coalesce(TABLE.s).name("coal"))

    assert "coalesce(t0.s)" in sql


def test_fillna_empty_string_inlined():
    sql = _compile_sql(TABLE.s.fillna("").name("ifnull_s"))

    assert "coalesce(t0.s, '')" in sql


@pytest.mark.parametrize(("expr", "expected_fragment"), INLINE_LITERAL_CASES)
def test_cast_inlines_literals(expr, expected_fragment):
    """SQL Server casts should not consume query parameters (issue 1865)."""
    compiled = _compile(expr.name("x"))

    assert expected_fragment in str(compiled)
    assert compiled.compile().params == {}


def test_row_hash_projection_has_no_bound_parameters():
    """A wide row hash style projection should not consume query parameters (issue 1865).

    SQL Server has a 2,100 query parameter limit which is shared with random row
    primary key values, therefore per column expressions should not bind parameters.
    """
    exprs = [
        TABLE.f32.cast("string"),
        TABLE.f64.cast("string"),
        TABLE.d.cast("string"),
        TABLE.d0.cast("string"),
        TABLE.dt.strftime("%Y-%m-%d"),
        TABLE.ts.strftime("%Y-%m-%d %H:%M:%S"),
        TABLE.b.cast("string"),
        TABLE.bo.cast("string"),
        TABLE.s.rstrip(),
    ]
    concat = ibis.literal("").join(
        [_.fillna(consts.CALC_FIELD_IFNULL_DEFAULT_STRING) for _ in exprs]
    )
    compiled = _compile(concat.hashbytes().name("hash__all"))

    assert compiled.compile().params == {}
