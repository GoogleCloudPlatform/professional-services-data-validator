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

"""System tests for Spanner databases using the PostgreSQL dialect."""

import os
from unittest import mock

from data_validation import clients, consts
from tests.system.data_sources.common_functions import column_validation_test

PROJECT_ID = os.environ["PROJECT_ID"]
SPANNER_INSTANCE = os.getenv("SPANNER_INSTANCE", "span1")
SPANNER_PG_DATABASE = os.getenv("SPANNER_PG_DATABASE", "pso_data_validator_postgres")

SPANNER_PG_CONN = {
    consts.SOURCE_TYPE: consts.SOURCE_TYPE_SPANNER,
    "project_id": PROJECT_ID,
    "instance_id": SPANNER_INSTANCE,
    "database_id": SPANNER_PG_DATABASE,
}


def mock_get_connection_config(*args):
    if args[1] in ("spanner-pg-conn", "mock-conn"):
        return SPANNER_PG_CONN


def test_get_data_client_postgresql_dialect():
    """Connecting to a PostgreSQL dialect database returns SpannerPostgresBackend."""
    client = clients.get_data_client(SPANNER_PG_CONN, verify_connection=True)
    assert client.name == "spanner_postgres"
    assert "public" in client.list_databases()
    assert "dvt_core_types" in client.list_tables(database="public")


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_postgresql_dialect():
    """Column validation smoke test against public.dvt_core_types."""
    column_validation_test(
        tables="public.dvt_core_types",
        tc="mock-conn",
        count_cols="*",
        sum_cols="*",
        min_cols="*",
        max_cols="*",
        avg_cols="*",
        std_cols="*",
        wildcard_include_string=True,
        wildcard_include_timestamp=True,
    )
