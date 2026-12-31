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

"""Unit tests for the Spanner Ibis backend in third_party/ibis/ibis_cloud_spanner."""

from concurrent.futures import ThreadPoolExecutor
import time
from unittest import mock

from google.cloud.spanner_v1 import param_types
import ibis
import pytest

from data_validation import clients, consts
from third_party.ibis.ibis_cloud_spanner import (
    Backend,
    SPANNER_LIST_BASE_TABLES_QUERY,
    SPANNER_LIST_TABLES_QUERY,
    SPANNER_PRIMARY_KEY_COLUMNS_QUERY,
)
from third_party.ibis.ibis_cloud_spanner.native import SPANNER_DIALECT_QUERY
from third_party.ibis.ibis_spanner_postgres import SpannerPostgresBackend

SPANNER_CONN_CONFIG = {
    consts.SOURCE_TYPE: consts.SOURCE_TYPE_SPANNER,
    "project_id": "my-project",
    "instance_id": "my-instance",
    "database_id": "my-database",
}


def _mock_spanner_client(mock_client_class, dialect_rows):
    """Configure a mocked spanner.Client so the dialect query returns dialect_rows.

    Args:
        mock_client_class: The patched google.cloud.spanner.Client class.
        dialect_rows: Rows to be returned by the dialect query, e.g. [["POSTGRESQL"]].

    Returns:
        The mocked Snapshot.
    """
    mock_database = mock.MagicMock()
    mock_database.database_id = SPANNER_CONN_CONFIG["database_id"]
    mock_snapshot = mock_database.snapshot.return_value.__enter__.return_value
    mock_snapshot.execute_sql.return_value = iter(dialect_rows)
    mock_client_class.return_value.instance.return_value.database.return_value = (
        mock_database
    )
    return mock_snapshot


@pytest.mark.parametrize(
    "dialect_rows",
    [
        [["GOOGLE_STANDARD_SQL"]],
        # Defensive: no row returned, assume GoogleSQL.
        [],
    ],
)
@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_get_data_client_googlesql_dialect(mock_client_class, dialect_rows):
    """A GoogleSQL dialect database connects successfully using a data query only."""
    mock_snapshot = _mock_spanner_client(mock_client_class, dialect_rows)
    ibis_client = clients.get_data_client(SPANNER_CONN_CONFIG)
    assert ibis_client.name == "spanner"
    mock_snapshot.execute_sql.assert_called_once_with(SPANNER_DIALECT_QUERY)


@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_get_data_client_postgresql_dialect(mock_client_class):
    """A PostgreSQL dialect database routes to SpannerPostgresBackend in one dialect query."""
    mock_snapshot = _mock_spanner_client(mock_client_class, [["POSTGRESQL"]])
    ibis_client = clients.get_data_client(SPANNER_CONN_CONFIG)

    assert isinstance(ibis_client, SpannerPostgresBackend)
    assert ibis_client.name == "spanner_postgres"
    assert ibis_client.instance_id == SPANNER_CONN_CONFIG["instance_id"]
    assert ibis_client.dataset_id == SPANNER_CONN_CONFIG["database_id"]
    mock_client_class.assert_called_once()
    mock_snapshot.execute_sql.assert_called_once_with(SPANNER_DIALECT_QUERY)


@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_spanner_backend_do_connect_rejects_postgresql_when_opening_handles(
    mock_client_class,
):
    """Direct GoogleSQL Backend.do_connect() still raises for PostgreSQL databases."""
    mock_snapshot = _mock_spanner_client(mock_client_class, [["POSTGRESQL"]])
    with pytest.raises(
        NotImplementedError,
        match=r"Spanner database my-database uses the PostgreSQL dialect which is not supported",
    ):
        Backend().do_connect("my-instance", "my-database", project_id="my-project")
    mock_snapshot.execute_sql.assert_called_once_with(SPANNER_DIALECT_QUERY)


@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_do_connect_with_opened_handles(mock_client_class):
    """Handles opened by the caller are reused without re-running dialect detection."""
    client, instance, database = mock.MagicMock(), mock.MagicMock(), mock.MagicMock()
    mock_snapshot = database.snapshot.return_value.__enter__.return_value
    backend = Backend()

    backend.do_connect(
        "my-instance",
        "my-database",
        client=client,
        instance=instance,
        database=database,
    )

    mock_client_class.assert_not_called()
    client.instance.assert_not_called()
    instance.database.assert_not_called()
    assert backend.client is client
    assert backend.instance is instance
    assert backend.database_name is database
    assert backend.instance_id == "my-instance"
    assert backend.dataset_id == "my-database"
    mock_snapshot.execute_sql.assert_not_called()


@pytest.mark.parametrize("missing", ["client", "instance", "database"])
@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_do_connect_with_some_opened_handles(mock_client_class, missing):
    """Opened handles belong together, a partial set is a caller error."""
    handles = {
        "client": mock.MagicMock(),
        "instance": mock.MagicMock(),
        "database": mock.MagicMock(),
    }
    del handles[missing]

    with pytest.raises(ValueError, match="must be passed together or not at all"):
        Backend().do_connect("my-instance", "my-database", **handles)
    mock_client_class.assert_not_called()


@pytest.mark.parametrize(
    "run_query",
    [
        lambda client: client.raw_sql("SELECT 1"),
        lambda client: client._execute("SELECT 1"),
        lambda client: client.execute(
            ibis.table([("id", "int64")], name="dvt_core_types")
        ),
        lambda client: client._get_schema_using_query("SELECT 1"),
        lambda client: client.get_schema("dvt_core_types"),
        lambda client: client.exists_table("dvt_core_types"),
    ],
    ids=[
        "raw_sql",
        "_execute",
        "execute",
        "_get_schema_using_query",
        "get_schema",
        "exists_table",
    ],
)
@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_queries_reuse_connected_database(mock_client_class, run_query):
    """Creating a Database per query leaks a session pool and a maintenance thread."""
    mock_snapshot = _mock_spanner_client(mock_client_class, [["GOOGLE_STANDARD_SQL"]])
    ibis_client = clients.get_data_client(SPANNER_CONN_CONFIG)
    mock_instance = mock_client_class.return_value.instance.return_value
    mock_instance.database.reset_mock()
    mock_snapshot.execute_sql.reset_mock()
    mock_result = mock.MagicMock()
    mock_result.__iter__.side_effect = lambda: iter([])
    mock_result.fields = []
    mock_snapshot.execute_sql.return_value = mock_result

    run_query(ibis_client)

    mock_instance.database.assert_not_called()
    mock_snapshot.execute_sql.assert_called()
    # Admin API calls.
    ibis_client.database_name.table.assert_not_called()
    ibis_client.database_name.reload.assert_not_called()


@pytest.mark.parametrize(
    "pk_rows,expected",
    [
        ([["id"]], ["id"]),
        # Composite key, the query orders by ordinal_position.
        ([["key1"], ["key2"], ["key3"]], ["key1", "key2", "key3"]),
        # Views and tables declared with PRIMARY KEY () have no key columns.
        ([], []),
    ],
)
@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_list_primary_key_columns(mock_client_class, pk_rows, expected):
    """Primary key columns come from a bound information_schema data query."""
    mock_snapshot = _mock_spanner_client(mock_client_class, [["GOOGLE_STANDARD_SQL"]])
    ibis_client = clients.get_data_client(SPANNER_CONN_CONFIG)
    mock_snapshot.execute_sql.reset_mock()
    mock_snapshot.execute_sql.return_value = iter(pk_rows)

    assert ibis_client.list_primary_key_columns("my-database", "my_table") == expected
    mock_snapshot.execute_sql.assert_called_once_with(
        SPANNER_PRIMARY_KEY_COLUMNS_QUERY,
        params={"table_name": "my_table"},
        param_types={"table_name": param_types.STRING},
    )


@pytest.mark.parametrize(
    "database",
    [
        # The schema part of a table name, e.g. a BigQuery dataset when Spanner is the target.
        "other-schema",
        None,
    ],
)
@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_list_primary_key_columns_uses_connected_database(mock_client_class, database):
    """The primary key query always runs against the connected Spanner database."""
    mock_snapshot = _mock_spanner_client(mock_client_class, [["GOOGLE_STANDARD_SQL"]])
    ibis_client = clients.get_data_client(SPANNER_CONN_CONFIG)
    mock_instance = mock_client_class.return_value.instance.return_value
    mock_instance.database.assert_called_once_with(SPANNER_CONN_CONFIG["database_id"])
    mock_instance.database.reset_mock()
    mock_snapshot.execute_sql.reset_mock()
    mock_snapshot.execute_sql.return_value = iter([["id"]])

    assert ibis_client.list_primary_key_columns(database, "my_table") == ["id"]
    # No other database handle is opened, the connection's database is used.
    mock_instance.database.assert_not_called()
    assert ibis_client.database_name.database_id == SPANNER_CONN_CONFIG["database_id"]
    mock_snapshot.execute_sql.assert_called_once()


def test_list_tables_queries():
    """Only list_tables() includes views, both exclude tables still being created."""
    assert "table_type = 'VIEW'" in SPANNER_LIST_TABLES_QUERY
    assert "VIEW" not in SPANNER_LIST_BASE_TABLES_QUERY
    for query in [SPANNER_LIST_TABLES_QUERY, SPANNER_LIST_BASE_TABLES_QUERY]:
        assert "table_schema = ''" in query
        assert "table_type = 'BASE TABLE' AND spanner_state = 'COMMITTED'" in query


@pytest.mark.parametrize(
    "method,expected_query",
    [
        ("list_tables", SPANNER_LIST_TABLES_QUERY),
        ("dvt_list_tables", SPANNER_LIST_BASE_TABLES_QUERY),
    ],
)
@pytest.mark.parametrize(
    "database,expect_new_database",
    [
        # The connected database is reused, no new Database object is created.
        (None, False),
        (SPANNER_CONN_CONFIG["database_id"], False),
        # find-tables passes database ids from list_databases() or --allowed-schemas.
        ("other-database", True),
    ],
)
@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_list_tables(
    mock_client_class, method, expected_query, database, expect_new_database
):
    """Table lists come from an information_schema data query, not the Admin API."""
    mock_snapshot = _mock_spanner_client(mock_client_class, [["GOOGLE_STANDARD_SQL"]])
    ibis_client = clients.get_data_client(SPANNER_CONN_CONFIG)
    mock_instance = mock_client_class.return_value.instance.return_value
    mock_instance.database.reset_mock()
    mock_snapshot.execute_sql.reset_mock()
    # A Database created for another database id gets its own mocked snapshot.
    other_database = mock.MagicMock()
    mock_instance.database.return_value = other_database
    other_snapshot = other_database.snapshot.return_value.__enter__.return_value
    expected_snapshot, unused_snapshot = (
        (other_snapshot, mock_snapshot)
        if expect_new_database
        else (mock_snapshot, other_snapshot)
    )
    expected_snapshot.execute_sql.return_value = iter(
        [["dvt_core_types"], ["dvt_core_types_vw"]]
    )

    assert getattr(ibis_client, method)(database=database) == [
        "dvt_core_types",
        "dvt_core_types_vw",
    ]
    if expect_new_database:
        mock_instance.database.assert_called_once_with(database)
    else:
        mock_instance.database.assert_not_called()
    expected_snapshot.execute_sql.assert_called_once_with(expected_query)
    unused_snapshot.execute_sql.assert_not_called()
    # Database.list_tables() calls the Admin API and excludes views.
    other_database.list_tables.assert_not_called()
    ibis_client.database_name.list_tables.assert_not_called()


@pytest.mark.parametrize("method", ["list_tables", "dvt_list_tables"])
@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_list_tables_like(mock_client_class, method):
    """The like regex is applied to the names returned by the query."""
    mock_snapshot = _mock_spanner_client(mock_client_class, [["GOOGLE_STANDARD_SQL"]])
    ibis_client = clients.get_data_client(SPANNER_CONN_CONFIG)
    mock_snapshot.execute_sql.return_value = iter(
        [["dvt_core_types"], ["dvt_core_types_vw"], ["other_table"]]
    )

    assert getattr(ibis_client, method)(like="dvt_.*_vw") == ["dvt_core_types_vw"]


def _connect_with_distinct_databases(mock_client_class):
    """Connect, then make instance.database() return a new mock for every call."""
    _mock_spanner_client(mock_client_class, [["GOOGLE_STANDARD_SQL"]])
    ibis_client = clients.get_data_client(SPANNER_CONN_CONFIG)
    mock_instance = mock_client_class.return_value.instance.return_value
    mock_instance.database.reset_mock()
    mock_instance.database.side_effect = lambda database_id: mock.MagicMock()
    return ibis_client, mock_instance


@pytest.mark.parametrize("method", ["list_tables", "dvt_list_tables"])
@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_other_database_handle_is_cached(mock_client_class, method):
    """One Database per database id, however many calls use it."""
    ibis_client, mock_instance = _connect_with_distinct_databases(mock_client_class)

    getattr(ibis_client, method)(database="other-database")
    getattr(ibis_client, method)(database="other-database")
    ibis_client.exists_table("dvt_core_types", database="other-database")
    ibis_client.exists_database("other-database")
    ibis_client.exists_database("third-database")

    assert mock_instance.database.call_args_list == [
        mock.call("other-database"),
        mock.call("third-database"),
    ]


@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_exists_database_reuses_connected_database(mock_client_class):
    ibis_client, mock_instance = _connect_with_distinct_databases(mock_client_class)

    ibis_client.exists_database(SPANNER_CONN_CONFIG["database_id"])

    ibis_client.database_name.exists.assert_called_once_with()
    mock_instance.database.assert_not_called()


@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_concurrent_calls_open_one_database(mock_client_class):
    ibis_client, mock_instance = _connect_with_distinct_databases(mock_client_class)

    def slow_database(database_id):
        # Long enough for every thread to miss the cache if nothing serialises them.
        time.sleep(0.05)
        return mock.MagicMock()

    mock_instance.database.side_effect = slow_database

    with ThreadPoolExecutor(max_workers=4) as executor:
        list(executor.map(ibis_client.exists_database, ["other-database"] * 4))

    mock_instance.database.assert_called_once_with("other-database")


@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_reconnect_drops_cached_databases(mock_client_class):
    """Cached handles belong to the instance they were opened on."""
    ibis_client, mock_instance = _connect_with_distinct_databases(mock_client_class)
    ibis_client.exists_database("other-database")
    new_instance = mock.MagicMock()
    connected = mock.MagicMock()
    connected.database_id = "my-database"
    connected.snapshot.return_value.__enter__.return_value.execute_sql.return_value = (
        iter([["GOOGLE_STANDARD_SQL"]])
    )

    ibis_client.do_connect(
        "my-instance",
        "my-database",
        client=mock.MagicMock(),
        instance=new_instance,
        database=connected,
    )
    ibis_client.exists_database("other-database")

    new_instance.database.assert_called_once_with("other-database")


@mock.patch("third_party.ibis.ibis_cloud_spanner.spanner.Client")
def test_raw_sql_reads_rows_before_the_snapshot_closes(mock_client_class):
    mock_snapshot = _mock_spanner_client(mock_client_class, [["GOOGLE_STANDARD_SQL"]])
    ibis_client = clients.get_data_client(SPANNER_CONN_CONFIG)
    snapshot_context = ibis_client.database_name.snapshot.return_value
    closed = []
    snapshot_context.__exit__.side_effect = lambda *args: closed.append(True)

    def rows():
        assert not closed, "rows read after the snapshot was closed"
        yield [1]

    mock_snapshot.execute_sql.return_value = rows()

    cursor = ibis_client.raw_sql("SELECT 1")

    assert cursor.fetchall() == [[1]]
