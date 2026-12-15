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

"""Helpers that talk to Spanner through the native google-cloud-spanner client.

These are standalone functions rather than methods on a base class so that Ibis backends
with different base classes can share them.

Everything here runs as a data query on a snapshot. The Admin API is never called because
it consumes Admin API quota and needs permissions beyond roles/spanner.databaseReader.
"""

from typing import Collection, Optional

from google.api_core import client_options
from google.cloud import spanner
import ibis.expr.schema as sch
import pyarrow as pa

from third_party.ibis.ibis_cloud_spanner.datatypes import schema_from_spanner
from third_party.ibis.ibis_cloud_spanner.to_pyarrow import (
    DEFAULT_CHUNK_SIZE,
    record_batches_from_result,
)

# Valid in both GoogleSQL and PostgreSQL dialect databases.
SPANNER_DIALECT_QUERY = (
    "SELECT option_value FROM information_schema.database_options"
    " WHERE option_name = 'database_dialect'"
)
SPANNER_DIALECT_GOOGLE_STANDARD_SQL = "GOOGLE_STANDARD_SQL"
SPANNER_DIALECT_POSTGRESQL = "POSTGRESQL"


def create_spanner_handles(
    instance_id: str,
    database_id: str,
    project_id: Optional[str] = None,
    credentials=None,
    api_endpoint: Optional[str] = None,
) -> tuple:
    """Return the (Client, Instance, Database) handles for a Spanner database.

    A Database owns a session pool and a multiplexed session (with a maintenance thread),
    so callers should create the handles once and reuse them for every query.
    """
    options = None
    if api_endpoint:
        options = client_options.ClientOptions(api_endpoint=api_endpoint)

    client = spanner.Client(
        project=project_id, credentials=credentials, client_options=options
    )
    instance = client.instance(instance_id)
    database = instance.database(database_id)
    return client, instance, database


def detect_database_dialect(database) -> str:
    """Return the dialect of a Spanner database, e.g. SPANNER_DIALECT_POSTGRESQL.

    The dialect is read with a data query rather than Database.database_dialect because
    that property calls Database.reload() which makes two Admin API calls (GetDatabaseDdl
    and GetDatabase).

    GoogleSQL is assumed if the query returns no row.
    """
    with database.snapshot() as snapshot:
        rows = list(snapshot.execute_sql(SPANNER_DIALECT_QUERY))
    return rows[0][0] if rows else SPANNER_DIALECT_GOOGLE_STANDARD_SQL


def schema_from_query(database, sql: str) -> sch.Schema:
    """Return the Ibis schema of the columns returned by a query.

    Column types come from the result's field metadata, so a "LIMIT 0" query returns the
    schema of a table without reading any rows.
    """
    with database.snapshot() as snapshot:
        result = snapshot.execute_sql(sql)
        # Field metadata is only populated once the first response has been read.
        for _ in result:
            break
        return schema_from_spanner(result.fields)


def execute_to_pyarrow_batches(
    database,
    sql: str,
    fallback_schema: pa.Schema,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    hex_columns: Collection[str] = (),
) -> pa.RecordBatchReader:
    """Run a query and return a RecordBatchReader of the results.

    Column types come from the Spanner result's field types rather than being inferred by
    PyArrow, see to_pyarrow.py. All batches are built inside the snapshot because Spanner
    results are streamed lazily and must be read while the snapshot is open.

    Args:
        database: The Spanner Database to query.
        sql: The query to run.
        fallback_schema: The schema to use if the result has no field metadata.
        chunk_size: Rows per record batch.
        hex_columns: Output column names whose BYTES values should be decoded to
            lowercase hex strings (pa.string()).
    """
    with database.snapshot() as snapshot:
        schema, batches = record_batches_from_result(
            snapshot.execute_sql(sql),
            chunk_size=chunk_size,
            hex_columns=hex_columns,
        )

    if schema is None:
        schema = fallback_schema
    return pa.RecordBatchReader.from_batches(schema, batches)
