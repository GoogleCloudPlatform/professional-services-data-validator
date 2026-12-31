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

import datetime
import decimal
from unittest import mock

import ibis

from data_validation.query_builder.query_builder import FilterField

from third_party.ibis.ibis_bigquery import Backend as BigQueryBackend
from third_party.ibis.ibis_cloud_spanner import Backend as SpannerBackend
from third_party.ibis.ibis_spanner_postgres import Backend as SpannerPostgresBackend


def test_filter_field_and():
    field1 = FilterField.equal_to("col1", "val1")
    field2 = FilterField.equal_to("col2", 2)
    and_field = FilterField.and_([field1, field2])

    assert and_field.expr == ibis.and_
    assert and_field.left == [field1, field2]


def test_filter_field_is_null():
    null_field = FilterField.is_null("col1")
    assert null_field.expr == ibis.expr.types.ColumnExpr.isnull
    assert null_field.left_field == "col1"


def test_composite_isin_tuple_in_path():
    mock_client = mock.MagicMock()
    mock_client.name = "postgres"
    mock_client.dvt_tuple_in_supported.return_value = True

    rows = [("a", 1), ("b", 2)]
    ff = FilterField.composite_isin(mock_client, ["col1", "col2"], rows)

    assert ff.expr == "tuple_in"
    assert ff.left == ["col1", "col2"]
    assert ff.right == [("a", 1), ("b", 2)]


def test_composite_isin_or_of_ands_fallback():
    mock_client = mock.MagicMock()
    mock_client.name = "mssql"
    mock_client.dvt_tuple_in_supported.return_value = False

    rows = [("a", 1), ("b", None)]
    ff = FilterField.composite_isin(mock_client, ["col1", "col2"], rows)

    assert ff.expr == ibis.or_
    assert len(ff.left) == 2

    # First row: col1='a' AND col2=1
    row1_and = ff.left[0]
    assert row1_and.expr == ibis.and_
    assert row1_and.left[0].left_field == "col1"
    assert row1_and.left[0].right == "a"
    assert row1_and.left[1].left_field == "col2"
    assert row1_and.left[1].right == 1

    # Second row: col1='b' AND col2 IS NULL
    row2_and = ff.left[1]
    assert row2_and.expr == ibis.and_
    assert row2_and.left[0].left_field == "col1"
    assert row2_and.left[0].right == "b"
    assert row2_and.left[1].expr == ibis.expr.types.ColumnExpr.isnull
    assert row2_and.left[1].left_field == "col2"


@mock.patch("data_validation.clients.get_max_in_list_size", return_value=2)
def test_composite_isin_chunking(mock_get_max_in):
    mock_client = mock.MagicMock()
    mock_client.name = "teradata"
    mock_client.dvt_tuple_in_supported.return_value = False

    rows = [("a", 1), ("b", 2), ("c", 3), ("d", 4), ("e", 5)]
    ff = FilterField.composite_isin(mock_client, ["col1", "col2"], rows)

    assert ff.expr == ibis.or_
    # Chunked into sub-batches of 2
    assert len(ff.left) == 3
    for sub_batch in ff.left:
        assert sub_batch.expr == ibis.or_


@mock.patch("data_validation.clients.get_max_in_list_size", return_value=2)
def test_composite_isin_tuple_in_chunking(mock_get_max_in):
    mock_client = mock.MagicMock()
    mock_client.name = "postgres"
    mock_client.dvt_tuple_in_supported.return_value = True

    rows = [("a", 1), ("b", 2), ("c", 3), ("d", 4), ("e", 5)]
    ff = FilterField.composite_isin(mock_client, ["col1", "col2"], rows)

    assert ff.expr == ibis.or_
    # Chunked into sub-batches of 2
    assert len(ff.left) == 3
    for sub_batch in ff.left:
        assert sub_batch.expr == "tuple_in"


def test_backend_class_tuple_in_supported():
    try:
        from third_party.ibis.ibis_oracle import Backend as OracleBackend

        assert OracleBackend().dvt_tuple_in_supported() is True
    except ImportError:
        pass

    try:
        from third_party.ibis.ibis_db2 import Backend as Db2Backend

        assert Db2Backend().dvt_tuple_in_supported() is False
    except ImportError:
        pass

    try:
        from third_party.ibis.ibis_db2_zos import Backend as Db2zOSBackend

        assert Db2zOSBackend().dvt_tuple_in_supported() is False
    except ImportError:
        pass

    try:
        from third_party.ibis.ibis_mssql import Backend as MsSqlBackend

        assert MsSqlBackend().dvt_tuple_in_supported() is False
    except ImportError:
        pass

    try:
        from ibis.backends.postgres import Backend as PostgresBackend

        assert PostgresBackend().dvt_tuple_in_supported() is True
    except ImportError:
        pass

    try:
        from ibis.backends.mysql import Backend as MySQLBackend

        assert MySQLBackend().dvt_tuple_in_supported() is True
    except ImportError:
        pass

    try:
        from ibis.backends.snowflake import Backend as SnowflakeBackend

        assert SnowflakeBackend().dvt_tuple_in_supported() is True
    except ImportError:
        pass

    assert BigQueryBackend().dvt_tuple_in_supported() is True
    assert SpannerBackend().dvt_tuple_in_supported() is True
    assert SpannerPostgresBackend().dvt_tuple_in_supported() is True

    try:
        from third_party.ibis.ibis_sybase import Backend as SybaseBackend

        assert SybaseBackend().dvt_tuple_in_supported() is False
    except ImportError:
        pass

    try:
        from third_party.ibis.ibis_teradata import Backend as TeradataBackend

        assert TeradataBackend().dvt_tuple_in_supported() is False
    except ImportError:
        pass

    try:
        from third_party.ibis.ibis_redshift import Backend as RedshiftBackend

        assert RedshiftBackend().dvt_tuple_in_supported() is False
    except ImportError:
        pass


def test_filter_field_large_or_compilation():
    """Verify that compiling a large OR tree doesn't raise RecursionError.
    This ensures our balanced binary tree mitigation works."""
    table = ibis.table([("a", "int64"), ("b", "int64")], name="my_table")

    # 1000 items would typically trigger recursion error in sqlglot if parsed linearly
    eq_filters = []
    for i in range(1000):
        # We simulate the fallback row condition: (a=i AND b=i)
        f = FilterField.and_(
            [FilterField.equal_to("a", i), FilterField.equal_to("b", i)]
        )
        eq_filters.append(f)

    large_or = FilterField.or_(eq_filters)

    try:
        # Compilation should succeed via balanced binary tree
        compiled = large_or.compile(table)
        assert compiled is not None
    except RecursionError:
        import pytest

        pytest.fail("RecursionError encountered while compiling large OR condition.")


def test_compile_tuple_in_timestamps_and_dates():
    rows = [
        (1, datetime.datetime(2026, 8, 4, 7, 12, 44)),
        (2, datetime.date(2026, 8, 4)),
        (3, None),
    ]

    for client_name in ["postgres", "oracle", "mssql"]:
        mock_client = mock.MagicMock()
        mock_client.name = client_name
        mock_client.dvt_tuple_in_supported.return_value = True

        ff = FilterField.composite_isin(mock_client, ["id", "ts"], rows)
        table = ibis.table([("id", "int64"), ("ts", "timestamp")], name="t")
        compiled = ff.compile(table)
        sql_str = str(compiled)

        if client_name == "oracle":
            assert (
                "TO_TIMESTAMP('2026-08-04 07:12:44.000000', 'YYYY-MM-DD HH24:MI:SS.FF6')"
                in sql_str
            )
            assert "TO_DATE('2026-08-04', 'YYYY-MM-DD')" in sql_str
            assert "NULL" in sql_str
        else:
            assert "'2026-08-04 07:12:44'" in sql_str
            assert "'2026-08-04'" in sql_str
            assert "NULL" in sql_str


def test_compile_tuple_in_timestamps_and_dates_spanner_postgres():
    """Spanner PG attaches UTC to naive timestamps and casts to timestamptz."""
    tz_plus_2 = datetime.timezone(datetime.timedelta(hours=2))
    rows = [
        (1, datetime.datetime(2026, 8, 4, 7, 12, 44)),
        (2, datetime.datetime(2026, 8, 4, 7, 12, 44, 123456, tzinfo=tz_plus_2)),
        (3, datetime.date(2026, 8, 4)),
        (4, None),
    ]
    mock_client = mock.MagicMock()
    mock_client.name = "spanner_postgres"
    mock_client.dvt_tuple_in_supported.return_value = True

    ff = FilterField.composite_isin(mock_client, ["id", "ts"], rows)
    table = ibis.table([("id", "int64"), ("ts", "timestamp('UTC')")], name="t")
    sql_str = str(ff.compile(table))

    assert "'2026-08-04 07:12:44+00:00'::timestamptz" in sql_str
    assert "'2026-08-04 07:12:44.123456+02:00'::timestamptz" in sql_str
    assert "(3, '2026-08-04')" in sql_str
    assert "(4, NULL)" in sql_str


def test_compile_tuple_in_decimals():
    """Decimal values must be rendered as fixed-point literals without precision loss.

    str(Decimal) can produce scientific notation (e.g. 5.2E+29) and PyArrow sourced values
    carry the full column scale (e.g. 38 trailing zeros for BigQuery BIGNUMERIC).
    """
    rows = [
        (decimal.Decimal("323456789012345678901234567891"), "a"),
        (
            decimal.Decimal(
                "223456789012345678901234567890.00000000000000000000000000000000000000"
            ),
            "b",
        ),
        (decimal.Decimal("5.2E+3"), "c"),
        (decimal.Decimal("-12.3400"), "d"),
    ]
    mock_client = mock.MagicMock()
    mock_client.name = "postgres"
    mock_client.dvt_tuple_in_supported.return_value = True

    ff = FilterField.composite_isin(mock_client, ["id", "col2"], rows)
    table = ibis.table([("id", "decimal(38, 0)"), ("col2", "string")], name="t")
    sql_str = str(ff.compile(table))

    assert "(323456789012345678901234567891, 'a')" in sql_str
    assert "(223456789012345678901234567890, 'b')" in sql_str
    assert "(5200, 'c')" in sql_str
    assert "(-12.34, 'd')" in sql_str
    assert "E+" not in sql_str


def test_compile_tuple_in_non_finite_decimal_raises():
    """There is no portable unquoted SQL literal for NaN, so fail clearly rather than
    emitting a bare NaN identifier. PyArrow cannot hold non-finite decimals so random row
    sampling cannot produce these values in practice.
    """
    import pytest

    mock_client = mock.MagicMock()
    mock_client.name = "postgres"
    mock_client.dvt_tuple_in_supported.return_value = True

    ff = FilterField.composite_isin(
        mock_client, ["id", "col2"], [(decimal.Decimal("NaN"), "a")]
    )
    table = ibis.table([("id", "decimal(38, 0)"), ("col2", "string")], name="t")
    with pytest.raises(ValueError, match="non-finite"):
        ff.compile(table)


def test_compile_tuple_in_decimals_googlesql():
    """BigQuery and Spanner need typed NUMERIC/BIGNUMERIC literals in tuple IN filters.

    GoogleSQL parses unquoted decimal-point literals as FLOAT64 (losing precision) and
    rejects unquoted integers beyond INT64.
    """
    rows = [
        (decimal.Decimal("323456789012345678901234567891"), "a"),  # 30 int digits
        (decimal.Decimal("12345678901234567890123456789"), "b"),  # 29 int digits
        (decimal.Decimal("12.3400"), "c"),
        (decimal.Decimal("0.1234567891"), "d"),  # 10 fractional digits
        (decimal.Decimal("-5.2E+3"), "e"),
    ]
    table = ibis.table([("id", "decimal(76, 38)"), ("col2", "string")], name="t")

    expected = {
        "bigquery": [
            "(BIGNUMERIC '323456789012345678901234567891', 'a')",
            "(NUMERIC '12345678901234567890123456789', 'b')",
            "(NUMERIC '12.34', 'c')",
            "(BIGNUMERIC '0.1234567891', 'd')",
            "(NUMERIC '-5200', 'e')",
        ],
        # Spanner has no BIGNUMERIC type.
        "spanner": [
            "(NUMERIC '323456789012345678901234567891', 'a')",
            "(NUMERIC '12345678901234567890123456789', 'b')",
            "(NUMERIC '12.34', 'c')",
            "(NUMERIC '0.1234567891', 'd')",
            "(NUMERIC '-5200', 'e')",
        ],
    }
    for backend_name, expected_tuples in expected.items():
        mock_client = mock.MagicMock()
        mock_client.name = backend_name
        mock_client.dvt_tuple_in_supported.return_value = True

        ff = FilterField.composite_isin(mock_client, ["id", "col2"], rows)
        sql_str = str(ff.compile(table))

        for expected_tuple in expected_tuples:
            assert expected_tuple in sql_str, (backend_name, sql_str)
        if backend_name == "spanner":
            assert "BIGNUMERIC" not in sql_str
