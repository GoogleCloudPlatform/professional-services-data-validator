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

import ibis.expr.datatypes as dt
import pytest
from ibis.backends.snowflake import Backend as SnowflakeBackend
from ibis.backends.snowflake.datatypes import SnowflakeType
from snowflake.sqlalchemy import BINARY, NUMBER
from snowflake.sqlalchemy.snowdialect import SnowflakeDialect

import third_party.ibis.ibis_snowflake.datatypes  # noqa: F401


def test_snowflake_number_maps_to_decimal():
    dtype = SnowflakeType.to_ibis(NUMBER(10, 0), nullable=False)

    assert isinstance(dtype, dt.Decimal)
    assert dtype.precision == 10
    assert dtype.scale == 0
    assert not dtype.nullable


def test_snowflake_binary_maps_to_binary():
    dtype = SnowflakeType.to_ibis(BINARY(), nullable=False)

    assert isinstance(dtype, dt.Binary)
    assert not dtype.nullable


@pytest.mark.parametrize(
    "database,table,expected_source",
    [
        ("pso_data_validator", "dvt_core_types", "pso_data_validator.dvt_core_types"),
        (
            "dvt.pso_data_validator",
            "dvt_core_types",
            "dvt.pso_data_validator.dvt_core_types",
        ),
        ('my"schema', 'my"table', '"my""schema"."my""table"'),
    ],
)
@mock.patch("third_party.ibis.ibis_snowflake.datatypes.SnowflakeBackend.begin")
def test_list_primary_key_columns_quotes_identifiers(
    mock_begin, database, table, expected_source
):
    """Test that names are only quoted when needed and that double quotes are escaped."""
    mock_execute = mock_begin().__enter__().exec_driver_sql
    mock_execute().cursor.fetchall.return_value = [(None, None, None, None, "ID")]
    backend = SnowflakeBackend()
    backend.con = mock.Mock(dialect=SnowflakeDialect())
    assert backend.list_primary_key_columns(database, table) == ["ID"]
    assert mock_execute.call_args.args[0] == f"SHOW PRIMARY KEYS IN {expected_source};"
