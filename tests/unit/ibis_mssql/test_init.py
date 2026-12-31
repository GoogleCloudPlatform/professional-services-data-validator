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

from unittest import mock

import pytest
from sqlalchemy.dialects import mssql


@pytest.fixture
def module_under_test():
    from third_party.ibis import ibis_mssql

    return ibis_mssql


def test_raw_column_metadata_no_args(module_under_test):
    backend = module_under_test.Backend()
    with pytest.raises(AssertionError):
        _ = list(backend.raw_column_metadata(database=None, table=None, query=None))


@pytest.mark.parametrize(
    "database,table,expected_source",
    [
        ("dbo", "dvt_core_types", "[dbo].[dvt_core_types]"),
        ("My]Schema", "my]table", "[My]]Schema].[my]]table]"),
    ],
)
@mock.patch("third_party.ibis.ibis_mssql.Backend.begin")
def test_raw_column_metadata_quotes_identifiers(
    mock_begin, module_under_test, database, table, expected_source
):
    """Test that a closing bracket in a schema or table name is escaped."""
    mock_execute = mock_begin().__enter__().execute
    mock_execute().mappings.return_value = []
    backend = module_under_test.Backend()
    backend.con = mock.Mock(dialect=mssql.dialect())
    assert list(backend.raw_column_metadata(database=database, table=table)) == []
    query = mock_execute.call_args.args[0]
    assert query.compile().params == {"query": f"SELECT TOP 1 * FROM {expected_source}"}


@mock.patch("third_party.ibis.ibis_mssql.Backend.begin")
def test_metadata_quotes_table_name(mock_begin, module_under_test):
    """Test that a closing bracket in a table name is escaped."""
    mock_execute = mock_begin().__enter__().execute
    mock_execute().mappings.return_value = []
    backend = module_under_test.Backend()
    backend.con = mock.Mock(dialect=mssql.dialect())
    backend.list_tables = mock.Mock(return_value=["my]table"])
    assert list(backend._metadata("my]table")) == []
    query = mock_execute.call_args.args[0]
    assert query.compile().params == {"query": "SELECT * FROM [my]]table]"}
