# Copyright 2025 Google LLC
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
import pytest
from ibis.expr import operations as ops

from data_validation.query_builder.partition_row_builder import PartitionRowBuilder
from data_validation.query_builder.query_builder import QueryBuilder

DVT_CORE_TYPES_CURS = [
    ["id", int, None, 8, None, None, False],
    ["col_int8", int, None, 1, None, None, True],
    ["col_int16", int, None, 2, None, None, True],
    ["col_int32", int, None, 4, None, None, True],
    ["col_int64", int, None, 8, None, None, True],
    ["col_dec_20", decimal.Decimal, None, 18, 20, 0, True],
    ["col_dec_38", decimal.Decimal, None, 18, 38, 0, True],
    ["col_dec_10_2", decimal.Decimal, None, 18, 10, 2, True],
    ["col_float32", float, None, 8, None, None, True],
    ["col_float64", float, None, 8, None, None, True],
    ["col_varchar_30", str, None, 60, None, None, True],
    ["col_char_2", str, None, 4, None, None, True],
    ["col_string", str, None, 64000, None, None, True],
    ["col_date", datetime.date, None, 4, None, None, True],
    ["col_datetime", datetime.datetime, None, 23, 0, 3, True],
    ["col_tstz", datetime.datetime, None, 29, 0, 3, True],
]

DVT_CORE_TYPES_TD_TYPES = [
    "BIGINT",
    "BYTEINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "NUMBER",
    "NUMBER",
    "NUMBER",
    "FLOAT",
    "FLOAT",
    "VARCHAR",
    "CHAR",
    "LONG VARCHAR",
    "DATE",
    "TIMESTAMP",
    "TIMESTAMP WITH TIME ZONE",
]


def get_module_under_test():
    try:
        from third_party.ibis import ibis_teradata
    except ModuleNotFoundError:
        # We don't necessarily have the Teradata client installed.
        # Tests will be skipped when the client is missing.
        ibis_teradata = None

    return ibis_teradata


@pytest.fixture
def module_under_test():
    return get_module_under_test()


@pytest.mark.skipif(not get_module_under_test(), reason="No Teradata driver")
def test_import(module_under_test):
    assert module_under_test is not None


@pytest.mark.skipif(not get_module_under_test(), reason="No Teradata driver")
@mock.patch("third_party.ibis.ibis_teradata.teradatasql.connect")
def test_connect_uses_driver_defaults(mock_connect, module_under_test):
    backend = module_under_test.Backend()

    backend.do_connect(host="teradata.example", user_name="dvt_user")

    mock_connect.assert_called_once_with(
        host="teradata.example",
        user="dvt_user",
    )


@pytest.mark.skipif(not get_module_under_test(), reason="No Teradata driver")
@mock.patch("third_party.ibis.ibis_teradata.teradatasql.connect")
def test_connect_explicit_params_override_json_params(mock_connect, module_under_test):
    backend = module_under_test.Backend()

    backend.do_connect(
        host="teradata-staging",
        user_name="cli_user",
        password="cli_password",
        port=2345,
        logmech="LDAP",
        json_params={
            "host": "teradata-dev",
            "user": "json_user",
            "password": "json_password",
            "dbs_port": 1234,
            "logmech": "TD2",
            "connect_timeout": 30,
        },
    )

    mock_connect.assert_called_once_with(
        host="teradata-staging",
        user="cli_user",
        password="cli_password",
        dbs_port=2345,
        logmech="LDAP",
        connect_timeout=30,
    )


@pytest.mark.skipif(not get_module_under_test(), reason="No Teradata driver")
def test_raw_column_metadata_no_args(module_under_test):
    backend = module_under_test.Backend()
    with pytest.raises(AssertionError):
        _ = list(backend.raw_column_metadata(database=None, table=None, query=None))


@pytest.mark.skipif(not get_module_under_test(), reason="No Teradata driver")
@mock.patch("third_party.ibis.ibis_teradata.Backend.raw_sql")
def test_raw_column_metadata_core_types(mock_raw_sql, module_under_test):
    mock_raw_sql().description = DVT_CORE_TYPES_CURS
    mock_raw_sql().columntypename = DVT_CORE_TYPES_TD_TYPES
    backend = module_under_test.Backend()
    backend.con = mock.Mock()
    raw_types = list(
        backend.raw_column_metadata(database="udf", table="dvt_core_types")
    )
    # Assert that we have str data types and not Python types.
    assert all(not isinstance(_[1], type) for _ in raw_types)
    assert all(isinstance(_[1], str) for _ in raw_types)
    # Ensure we have 7 attributes.
    assert all(len(_) == 7 for _ in raw_types)


@pytest.mark.skipif(not get_module_under_test(), reason="No Teradata driver")
@mock.patch("third_party.ibis.ibis_teradata.Backend.raw_sql")
def test_raw_column_metadata_qry(mock_raw_sql, module_under_test):
    mock_raw_sql().description = DVT_CORE_TYPES_CURS
    mock_raw_sql().columntypename = DVT_CORE_TYPES_TD_TYPES
    backend = module_under_test.Backend()
    backend.con = mock.Mock()
    raw_types = list(
        backend.raw_column_metadata(
            query="SELECT * FROM udf.dvt_core_types",
        )
    )
    # Assert that we have str data types and not Python types.
    assert all(not isinstance(_[1], type) for _ in raw_types)
    assert all(isinstance(_[1], str) for _ in raw_types)
    # Ensure we have 7 attributes.
    assert all(len(_) == 7 for _ in raw_types)


@pytest.mark.skipif(not get_module_under_test(), reason="No Teradata driver")
@pytest.mark.parametrize(
    "database,table,expected_source",
    [
        ("udf", "dvt_core_types", '"UDF"."DVT_CORE_TYPES"'),
        ('my"db', 'my"table', '"MY""DB"."MY""TABLE"'),
    ],
)
@mock.patch("third_party.ibis.ibis_teradata.Backend.raw_sql")
def test_raw_column_metadata_quotes_identifiers(
    mock_raw_sql, module_under_test, database, table, expected_source
):
    """Test that a double quote in a database or table name is escaped."""
    mock_raw_sql().description = []
    mock_raw_sql().columntypename = []
    backend = module_under_test.Backend()
    backend.con = mock.Mock()
    assert list(backend.raw_column_metadata(database=database, table=table)) == []
    assert mock_raw_sql.call_args.args[0] == f"SELECT TOP 1 * FROM {expected_source} t0"


@pytest.mark.skipif(not get_module_under_test(), reason="No Teradata driver")
def test_adapt_types_preserves_decimal_precision_and_scale(module_under_test):
    """Test that _adapt_types preserves precision and scale for decimal columns."""
    import ibis.expr.datatypes as dt

    backend = module_under_test.Backend()
    descr = [
        ["id", int, None, 4, None, None, False],
        ["col_dec_16_8", decimal.Decimal, None, 18, 16, 8, False],
        ["col_dec_38_0", decimal.Decimal, None, 18, 38, 0, True],
    ]
    assert backend._adapt_types(descr) == {
        "id": dt.int64,
        "col_dec_16_8": dt.Decimal(16, 8),
        "col_dec_38_0": dt.Decimal(38, 0),
    }


@pytest.mark.skipif(not get_module_under_test(), reason="No Teradata driver")
@pytest.mark.parametrize("count, use_access_lock", [(0, False), (2**40, True)])
def test_partition_count_uses_arrow_scalar(
    module_under_test, monkeypatch, count, use_access_lock
):
    backend = module_under_test.Backend()
    backend.use_no_lock_tables = use_access_lock
    table = ops.DatabaseTable(
        "test_table", ibis.schema({"id": "int64"}), backend
    ).to_expr()
    backend.con = mock.Mock()
    backend.con.execute.return_value.fetchmany.side_effect = [[(count,)], []]
    monkeypatch.setattr("data_validation.clients.get_ibis_table", lambda *_: table)
    query_builder = QueryBuilder(
        aggregate_fields=[],
        calculated_fields=[],
        filters=[],
        grouped_fields=[],
        comparison_fields=[],
    )
    row_builder = PartitionRowBuilder(
        ["id"], backend, None, "test_table", None, query_builder
    )

    result = row_builder.get_count()
    assert type(result) is int
    assert result == count
    query = backend.con.execute.call_args.args[0]
    assert "count(" in query.lower()
    assert query.startswith(backend.NO_LOCK_SQL) is use_access_lock


@pytest.mark.skipif(not get_module_under_test(), reason="No Teradata driver")
def test_inherited_execute_preserves_decimal_and_reuses_cursor(module_under_test):
    backend = module_under_test.Backend()
    backend.con = mock.Mock()
    backend.use_no_lock_tables = True
    table = ibis.table({"id": "decimal(31, 0)"}, name="items")
    key = decimal.Decimal("1234567890123456789012345678901")
    cursor = backend.con.execute.return_value
    cursor.fetchall.side_effect = [RuntimeError("fetch failed"), [(key,)], []]

    with pytest.raises(RuntimeError, match="fetch failed"):
        backend.execute(table)
    assert backend.execute(table)["id"].tolist() == [key]
    assert backend.execute(table).empty
    for call in backend.con.execute.call_args_list:
        assert call.args[0].count(backend.NO_LOCK_SQL) == 1
    cursor.close.assert_not_called()
