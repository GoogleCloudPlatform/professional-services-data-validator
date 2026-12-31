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

import time
from unittest import mock

import pytest

from google.auth import credentials
import pandas
import ibis.backends.pandas
from ibis.backends.pandas import BasePandasBackend as PandasBackend

from data_validation import clients, consts, exceptions
from third_party.ibis.ibis_bigquery import DVT_PING_TIMEOUT_SECONDS
from third_party.ibis.ibis_spanner_postgres import SpannerPostgresBackend

try:
    import ibm_db_sa
except Exception:
    ibm_db_sa = None

try:
    import oracledb
except Exception:
    oracledb = None


TABLE_NAME = "my_table"
DATA = [{"a": 1, "b": 2}]
TABLES_RESULT = [(None, TABLE_NAME)]

SOURCE_TABLE_FILE_PATH = "source_table_data.json"
JSON_DATA = """[{"col_a":0,"col_b":"a"},{"col_a":1,"col_b":"b"}]"""
SOURCE_CONN_CONFIG = {
    consts.SOURCE_TYPE: consts.SOURCE_TYPE_FILESYSTEM,
    "table_name": "my_table",
    "file_path": SOURCE_TABLE_FILE_PATH,
    "file_type": "json",
}

DB2_CONN_CONFIG = {
    consts.SOURCE_TYPE: consts.SOURCE_TYPE_DB2,
    "database": "db",
    "host": "127.0.0.1",
    "user": "u",
    "password": "p",
}

ORACLE_CONN_CONFIG = {
    consts.SOURCE_TYPE: consts.SOURCE_TYPE_ORACLE,
    "host": "127.0.0.1",
    "port": 1521,
}

MSSQL_CONN_CONFIG = {
    consts.SOURCE_TYPE: consts.SOURCE_TYPE_MSSQL,
    "host": "127.0.0.1",
    "port": 1433,
    "user": "u",
    "password": "p",
    "database": "db",
}


class RecordingBigQueryClient:
    name = "bigquery"

    def table(self, table_name, database=None, schema=None):
        return table_name, database, schema

    def get_schema(self, table_name, database=None, schema=None):
        return table_name, database, schema


class RecordingSnowflakeTable:
    def __init__(self, table_name, database=None, schema=None):
        self.table_name = table_name
        self.database = database
        self.schema_name = schema

    def schema(self):
        return self.table_name, self.database, self.schema_name


class RecordingSnowflakeClient:
    name = "snowflake"

    def table(self, table_name, database=None, schema=None):
        return RecordingSnowflakeTable(table_name, database=database, schema=schema)


class RecordingSpannerClient:
    name = "spanner"

    def table(self, table_name):
        return table_name

    def get_schema(self, table_name):
        return table_name


class RecordingSpannerPostgresClient:
    name = "spanner_postgres"

    def table(self, table_name, database=None, schema=None):
        return table_name, database, schema

    def get_schema(self, table_name, schema=None):
        return table_name, schema

    def _get_schema_using_query(self, query_str):
        return query_str


def _create_table_file(table_path, data):
    """Write JSON data to given file."""
    with open(table_path, "w") as f:
        f.write(data)


def _get_pandas_client():
    df = pandas.DataFrame(DATA)
    pandas_client = ibis.pandas.connect({TABLE_NAME: df})

    return pandas_client


def test_get_all_tables():
    """Test get all tables util."""
    pytest.skip("Skipping test_get_all_tables due to issue 1788")
    client = _get_pandas_client()
    all_tables = clients.get_all_tables(client)

    assert all_tables == TABLES_RESULT


def test_get_bigquery_client_sets_user_agent():
    mock_credentials = mock.create_autospec(credentials.Credentials)
    mock_credentials.universe_domain = "googleapis.com"
    ibis_client = clients.get_bigquery_client(
        "test-project",
        dataset_id="some_dataset",
        credentials=mock_credentials,
        billing_project_id="test-billing-project",
    )
    user_agent = ibis_client.client._connection._client_info.to_user_agent()
    assert "google-pso-tool/data-validator" in user_agent


def test_get_ibis_table_splits_bigquery_project_and_dataset():
    client = RecordingBigQueryClient()

    table = clients.get_ibis_table(client, "source-project.source_dataset", TABLE_NAME)

    assert table == (TABLE_NAME, "source-project", "source_dataset")


def test_get_ibis_table_uses_explicit_bigquery_database():
    client = RecordingBigQueryClient()

    table = clients.get_ibis_table(
        client, "source_dataset", TABLE_NAME, database_name="source-project"
    )

    assert table == (TABLE_NAME, "source-project", "source_dataset")


def test_get_ibis_table_schema_splits_bigquery_project_and_dataset():
    client = RecordingBigQueryClient()

    schema = clients.get_ibis_table_schema(
        client, "source-project.source_dataset", TABLE_NAME
    )

    assert schema == (TABLE_NAME, "source-project", "source_dataset")


def test_get_ibis_table_schema_uses_explicit_bigquery_database():
    client = RecordingBigQueryClient()

    schema = clients.get_ibis_table_schema(
        client, "source_dataset", TABLE_NAME, database_name="source-project"
    )

    assert schema == (TABLE_NAME, "source-project", "source_dataset")


def test_get_ibis_table_splits_snowflake_database_and_schema():
    client = RecordingSnowflakeClient()

    table = clients.get_ibis_table(client, "SOURCE_DATABASE.PUBLIC", TABLE_NAME)

    assert table.schema() == (TABLE_NAME, "SOURCE_DATABASE", "PUBLIC")


def test_get_ibis_table_uses_explicit_snowflake_database():
    client = RecordingSnowflakeClient()

    table = clients.get_ibis_table(
        client, "PUBLIC", TABLE_NAME, database_name="SOURCE_DATABASE"
    )

    assert table.schema() == (TABLE_NAME, "SOURCE_DATABASE", "PUBLIC")


def test_get_ibis_table_schema_splits_snowflake_database_and_schema():
    client = RecordingSnowflakeClient()

    schema = clients.get_ibis_table_schema(client, "SOURCE_DATABASE.PUBLIC", TABLE_NAME)

    assert schema == (TABLE_NAME, "SOURCE_DATABASE", "PUBLIC")


def test_get_ibis_table_schema_uses_explicit_snowflake_database():
    client = RecordingSnowflakeClient()

    schema = clients.get_ibis_table_schema(
        client, "PUBLIC", TABLE_NAME, database_name="SOURCE_DATABASE"
    )

    assert schema == (TABLE_NAME, "SOURCE_DATABASE", "PUBLIC")


def test_get_ibis_table_ignores_spanner_schema():
    client = RecordingSpannerClient()

    table = clients.get_ibis_table(client, "ignored_schema", TABLE_NAME)

    assert table == TABLE_NAME


def test_get_ibis_table_schema_ignores_spanner_schema():
    client = RecordingSpannerClient()

    schema = clients.get_ibis_table_schema(client, "ignored_schema", TABLE_NAME)

    assert schema == TABLE_NAME


def test_spanner_postgres_not_sqlalchemy_backend():
    """SpannerPostgresBackend subclasses BaseAlchemyBackend but has no Engine.

    If DVT treated it as a SQLAlchemy backend it would call methods on con, which is None.
    """
    client = SpannerPostgresBackend()

    assert client.con is None
    assert clients.is_sqlalchemy_backend(client) is False


def test_get_ibis_table_passes_spanner_postgres_schema():
    client = RecordingSpannerPostgresClient()

    table = clients.get_ibis_table(client, "pso_data_validator", TABLE_NAME)

    assert table == (TABLE_NAME, None, "pso_data_validator")


def test_get_ibis_table_schema_passes_spanner_postgres_schema():
    client = RecordingSpannerPostgresClient()

    schema = clients.get_ibis_table_schema(client, "pso_data_validator", TABLE_NAME)

    assert schema == (TABLE_NAME, "pso_data_validator")


def test_get_ibis_query_schema_calls_spanner_postgres_private_method():
    client = RecordingSpannerPostgresClient()

    assert clients.get_ibis_query_schema(client, "SELECT 1") == "SELECT 1"


def test_import_oracle_client():
    try:
        from third_party.ibis.ibis_oracle.api import oracle_connect  # noqa: F401
    except ModuleNotFoundError as e:
        # If we cannot import the Oracle api then assert oracledb is mentioned in the exception text.
        assert "No module named 'oracledb'" in str(e)


if oracledb is None:

    def test_get_oracle_data_client_when_no_driver():
        with pytest.raises(
            exceptions.DataClientConnectionFailure, match=r".*pip install oracledb"
        ):
            clients.get_data_client(ORACLE_CONN_CONFIG)


def test_get_pandas_data_client():
    conn_config = SOURCE_CONN_CONFIG
    _create_table_file(SOURCE_TABLE_FILE_PATH, JSON_DATA)
    ibis_client = clients.get_data_client(conn_config)

    assert isinstance(ibis_client, PandasBackend)


if ibm_db_sa:

    @mock.patch("ibm_db.connect", return_value=mock.Mock())
    @mock.patch("ibm_db_dbi.Connection", return_value=mock.MagicMock())
    @mock.patch.object(ibm_db_sa.ibm_db.DB2Dialect_ibm_db, "get_isolation_level")
    def test_get_db2_data_client(fn_mock, connection_mock, connect_mock):
        # The import is good, we can test the code.
        clients.get_data_client(DB2_CONN_CONFIG)

else:

    def test_get_db2_data_client_when_no_driver():
        with pytest.raises(
            exceptions.DataClientConnectionFailure, match=r".*pip install ibm_db_sa"
        ):
            clients.get_data_client(DB2_CONN_CONFIG)


def test_verify_connection_uses_dvt_ping():
    data_client = mock.MagicMock(spec=["dvt_ping"])

    clients._verify_connection(data_client)

    data_client.dvt_ping.assert_called_once_with()


@mock.patch("google.cloud.bigquery.Client.query")
def test_get_bigquery_data_client_verify_connection(mock_query):
    mock_credentials = mock.create_autospec(credentials.Credentials)
    mock_credentials.universe_domain = "googleapis.com"
    conn_config = {
        consts.SOURCE_TYPE: consts.SOURCE_TYPE_BIGQUERY,
        consts.PROJECT_ID: "test-project",
        consts.BILLING_PROJECT_ID: "test-project",
    }

    with mock.patch(
        "google.auth.default", return_value=(mock_credentials, "test-project")
    ):
        clients.get_data_client(conn_config, verify_connection=True)

    mock_query.assert_called_once()
    assert mock_query.call_args.args == ("SELECT 1",)
    job_config = mock_query.call_args.kwargs["job_config"]
    assert job_config.dry_run is True
    assert job_config.use_query_cache is False
    assert mock_query.call_args.kwargs["timeout"] == DVT_PING_TIMEOUT_SECONDS
    assert mock_query.call_args.kwargs["retry"].timeout == DVT_PING_TIMEOUT_SECONDS
    assert mock_query.call_args.kwargs["job_retry"] is None


@mock.patch("third_party.ibis.ibis_bigquery.DVT_PING_TIMEOUT_SECONDS", 1)
def test_get_bigquery_data_client_verify_connection_does_not_wait_long():
    mock_credentials = mock.create_autospec(credentials.Credentials)
    mock_credentials.universe_domain = "googleapis.com"
    conn_config = {
        consts.SOURCE_TYPE: consts.SOURCE_TYPE_BIGQUERY,
        consts.PROJECT_ID: "test-project",
        consts.BILLING_PROJECT_ID: "test-project",
        # Nothing listens on this port, so every call fails.
        consts.API_ENDPOINT: "http://127.0.0.1:9",
    }

    start = time.monotonic()
    with mock.patch(
        "google.auth.default", return_value=(mock_credentials, "test-project")
    ):
        with pytest.raises(exceptions.DataClientConnectionFailure):
            clients.get_data_client(conn_config, verify_connection=True)

    assert time.monotonic() - start < 15


@mock.patch("google.cloud.bigquery.Client.query")
def test_get_bigquery_data_client_connection_failure(mock_query):
    mock_query.side_effect = Exception("Not found: Project invalid-project")
    mock_credentials = mock.create_autospec(credentials.Credentials)
    mock_credentials.universe_domain = "googleapis.com"
    conn_config = {
        consts.SOURCE_TYPE: consts.SOURCE_TYPE_BIGQUERY,
        consts.PROJECT_ID: "invalid-project",
        consts.BILLING_PROJECT_ID: "invalid-project",
    }

    with mock.patch(
        "google.auth.default", return_value=(mock_credentials, "test-project")
    ):
        with pytest.raises(
            exceptions.DataClientConnectionFailure,
            match=r'Connection Type "BigQuery" could not connect: Not found',
        ):
            clients.get_data_client(conn_config, verify_connection=True)


@mock.patch("third_party.ibis.ibis_mssql.sa.event.listens_for")
@mock.patch("third_party.ibis.ibis_mssql.sa.create_engine")
def test_get_mssql_data_client(mock_create_engine, mock_listens_for):
    engine = mock.MagicMock()
    mock_create_engine.return_value = engine
    mock_listens_for.side_effect = lambda *args, **kwargs: lambda fn: fn

    ibis_client = clients.get_data_client(MSSQL_CONN_CONFIG)

    assert ibis_client.name == "mssql"
    engine.connect.assert_not_called()


@mock.patch("third_party.ibis.ibis_mssql.sa.event.listens_for")
@mock.patch("third_party.ibis.ibis_mssql.sa.create_engine")
def test_get_mssql_data_client_verify_connection(mock_create_engine, mock_listens_for):
    engine = mock.MagicMock()
    mock_create_engine.return_value = engine
    mock_listens_for.side_effect = lambda *args, **kwargs: lambda fn: fn

    ibis_client = clients.get_data_client(MSSQL_CONN_CONFIG, verify_connection=True)

    assert ibis_client.name == "mssql"
    engine.connect.assert_called_once_with()


@mock.patch("third_party.ibis.ibis_mssql.sa.event.listens_for")
@mock.patch("third_party.ibis.ibis_mssql.sa.create_engine")
def test_get_mssql_data_client_connection_failure(mock_create_engine, mock_listens_for):
    engine = mock.MagicMock()
    engine.connect.side_effect = Exception("Login timeout expired")
    mock_create_engine.return_value = engine
    mock_listens_for.side_effect = lambda *args, **kwargs: lambda fn: fn

    with pytest.raises(
        exceptions.DataClientConnectionFailure,
        match=r'Connection Type "MSSQL" could not connect: Login timeout expired',
    ):
        clients.get_data_client(MSSQL_CONN_CONFIG, verify_connection=True)
