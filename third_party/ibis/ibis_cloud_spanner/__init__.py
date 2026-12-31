# Copyright 2023 Google Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import re
import threading
from typing import Any, Mapping, Optional, Tuple

import ibis.expr.schema as sch
import ibis.expr.types as ir
from google.cloud import spanner
from google.cloud.spanner_v1 import param_types
from ibis.backends.base.sql import BaseSQLBackend

from third_party.ibis.ibis_cloud_spanner.compiler import SpannerCompiler
from third_party.ibis.ibis_cloud_spanner.client import SpannerCursor

from third_party.ibis.ibis_cloud_spanner.native import (
    SPANNER_DIALECT_POSTGRESQL,
    create_spanner_handles,
    detect_database_dialect,
    execute_to_pyarrow_batches,
    schema_from_query,
)
from third_party.ibis.ibis_cloud_spanner.to_pandas import pandas_df
from third_party.ibis.ibis_cloud_spanner.to_pyarrow import DEFAULT_CHUNK_SIZE

# The schema of a table comes from the field metadata of a query that returns no rows.
# Table.schema and Table.exists() in google-cloud-spanner are not used because they read
# Database.database_dialect, which calls the Admin API. The table name is quoted the same
# way Table.schema quotes it.
SPANNER_TABLE_SCHEMA_QUERY = "SELECT * FROM `{}` LIMIT 0"
# A table or view in the default schema. The table itself is not queried, so a table with
# column types DVT does not support still exists. The name is compared in lower case, as
# it is for SPANNER_NOT_NULL_COLUMNS_QUERY below.
SPANNER_TABLE_EXISTS_QUERY = (
    "SELECT table_name FROM information_schema.tables"
    " WHERE table_schema = '' AND LOWER(table_name) = LOWER(@table_name)"
)
# The table's Spanner type metadata has no nullability, so NOT NULL columns come from here.
# Spanner resolves table names case insensitively but information_schema stores them as
# created, so the name is compared in lower case.
SPANNER_NOT_NULL_COLUMNS_QUERY = (
    "SELECT column_name FROM information_schema.columns"
    " WHERE table_schema = '' AND LOWER(table_name) = LOWER(@table_name)"
    " AND is_nullable = 'NO'"
)
# Spanner lists a table's primary key in information_schema.index_columns as an index of
# type PRIMARY_KEY. Views and tables declared with PRIMARY KEY () return no rows.
# Only the default schema is checked because DVT table naming cannot express named schemas.
SPANNER_PRIMARY_KEY_COLUMNS_QUERY = (
    "SELECT column_name FROM information_schema.index_columns"
    " WHERE table_schema = '' AND LOWER(table_name) = LOWER(@table_name)"
    " AND index_type = 'PRIMARY_KEY'"
    " ORDER BY ordinal_position"
)
# Tables and views in the default schema. SPANNER_STATE is NULL for views so it is only
# used to exclude base tables that are still being created. This query is used rather than
# Database.list_tables() because that excludes views and calls the Admin API to get the
# database dialect.
SPANNER_LIST_TABLES_QUERY = (
    "SELECT table_name FROM information_schema.tables"
    " WHERE table_schema = ''"
    " AND ((table_type = 'BASE TABLE' AND spanner_state = 'COMMITTED')"
    " OR table_type = 'VIEW')"
    " ORDER BY table_name"
)
SPANNER_LIST_BASE_TABLES_QUERY = (
    "SELECT table_name FROM information_schema.tables"
    " WHERE table_schema = ''"
    " AND table_type = 'BASE TABLE' AND spanner_state = 'COMMITTED'"
    " ORDER BY table_name"
)


class Backend(BaseSQLBackend):
    name = "spanner"
    compiler = SpannerCompiler
    dataset: Optional[str] = None

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # Database handles for database ids other than the connected one.
        self._databases = {}
        self._databases_lock = threading.Lock()

    def do_connect(
        self,
        instance_id: str,
        database_id: str = None,
        project_id: str = None,
        credentials=None,
        api_endpoint: str = None,
        client=None,
        instance=None,
        database=None,
    ) -> None:
        """Connect to a Spanner database.

        Args:
            client, instance, database: Optional handles already opened with
                create_spanner_handles(), pass all three or none. When omitted they are
                created from the other arguments.
        """
        handles = (client, instance, database)
        opened_handles = all(handle is None for handle in handles)
        if opened_handles:
            handles = create_spanner_handles(
                instance_id,
                database_id,
                project_id=project_id,
                credentials=credentials,
                api_endpoint=api_endpoint,
            )
        elif any(handle is None for handle in handles):
            raise ValueError(
                "client, instance and database must be passed together or not at all"
            )

        self.client, self.instance, self.database_name = handles
        self._databases = {}
        (
            self.data_instance,
            self.dataset,
        ) = parse_instance_and_dataset(instance_id, database_id)
        if opened_handles:
            self._check_database_dialect()

    def _check_database_dialect(self) -> None:
        """Raise a clear exception if the database is not a GoogleSQL dialect database.

        The Spanner backend generates GoogleSQL, it does not support PostgreSQL dialect databases.
        """
        if detect_database_dialect(self.database_name) == SPANNER_DIALECT_POSTGRESQL:
            raise NotImplementedError(
                f"Spanner database {self.database_name.database_id} uses the PostgreSQL dialect "
                "which is not supported, only GoogleSQL dialect databases are supported"
            )

    def _parse_instance_and_dataset(self, dataset):
        if not dataset and not self.dataset:
            raise ValueError("Unable to determine Cloud Spanner dataset.")
        instance, dataset = parse_instance_and_dataset(
            self.data_instance, (dataset or self.dataset)
        )
        return instance, dataset

    @property
    def instance_id(self):
        return self.data_instance

    @property
    def version(self):
        return spanner.__version__

    @property
    def dataset_id(self):
        return self.dataset

    def table(self, name, database=None):
        t = super().table(name, database=database)
        return t

    def _database_handle(self, database: Optional[str] = None):
        """Return the Database for a Spanner database id, defaults to the connected database.

        The Database created at connect time is reused when possible, other ids get one
        cached Database each. Database objects own a session pool and a multiplexed session
        (with a maintenance thread), creating one per call adds a CreateSession RPC and
        leaks both.
        """
        if not database or database == self.database_name.database_id:
            return self.database_name
        with self._databases_lock:
            if database not in self._databases:
                self._databases[database] = self.instance.database(database)
            return self._databases[database]

    def _get_schema_using_query(self, query):
        return schema_from_query(self.database_name, query)

    def _get_table_schema(self, qualified_name):
        table = qualified_name
        database = self.database_name
        assert database is not None, "database is None"
        return self.get_schema(table, database=dataset)

    @property
    def current_database(self) -> str:
        return self.database_name

    def list_databases(self, like=None):
        databases = self.instance.list_databases()
        list_db = []
        for row in databases:
            list_db.append((row.name).rsplit("/", 1)[1])
        return list_db

    def _list_tables_using_query(
        self, query: str, like: Optional[str] = None, database: Optional[str] = None
    ) -> list:
        """Return table names from an information_schema query, optionally filtered by like.

        Args:
            query: The query to run, it must return table names in the first column.
            like: Optional regex, only names that match from the start are returned.
            database: The Spanner database id to query, defaults to the connected database.
                find-tables passes each name from list_databases() which are database ids.
        """
        with self._database_handle(database).snapshot() as snapshot:
            tables = [row[0] for row in snapshot.execute_sql(query)]

        if like:
            tables = [
                table_name
                for table_name in tables
                if re.match(like, table_name) is not None
            ]
        return tables

    def list_tables(self, like=None, database=None):
        """Return a list of tables and views in the default schema."""
        return self._list_tables_using_query(
            SPANNER_LIST_TABLES_QUERY, like=like, database=database
        )

    def dvt_list_tables(self, like=None, database=None):
        """Return a list of tables in the default schema, views are not included."""
        return self._list_tables_using_query(
            SPANNER_LIST_BASE_TABLES_QUERY, like=like, database=database
        )

    def exists_table(self, name, database=None):
        """Return True if a table or view of this name is in the default schema.

        The name is matched case insensitively, as Spanner does when the table is queried.
        """
        with self._database_handle(database).snapshot() as snapshot:
            rows = list(
                snapshot.execute_sql(
                    SPANNER_TABLE_EXISTS_QUERY,
                    params={"table_name": name},
                    param_types={"table_name": param_types.STRING},
                )
            )
        return bool(rows)

    def get_schema(self, table_id, database=None):
        db_value = self._database_handle(database)
        schema = schema_from_query(
            db_value, SPANNER_TABLE_SCHEMA_QUERY.format(table_id)
        )
        with db_value.snapshot() as snapshot:
            not_null = {
                row[0]
                for row in snapshot.execute_sql(
                    SPANNER_NOT_NULL_COLUMNS_QUERY,
                    params={"table_name": table_id},
                    param_types={"table_name": param_types.STRING},
                )
            }
        return sch.Schema(
            {
                name: dtype.copy(nullable=False) if name in not_null else dtype
                for name, dtype in schema.items()
            }
        )

    def execute(
        self,
        expr: ir.Expr,
        params: Mapping[ir.Scalar, Any] = None,
        limit: str = "default",
        **kwargs: Any,
    ):
        # Overwrite the execute() method to use Spanner to_pandas
        kwargs.pop("timecontext", None)
        query_ast = self.compiler.to_ast_ensure_limit(expr, limit, params=params)
        sql = query_ast.compile()
        self._log(sql)

        self._register_in_memory_tables(expr)

        with self.database_name.snapshot() as snapshot:
            result = pandas_df.to_pandas(snapshot, sql, query_parameters=None)

        return result

    def to_pyarrow_batches(
        self,
        expr: ir.Expr,
        *,
        params: Mapping[ir.Scalar, Any] = None,
        limit: str = None,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        **kwargs: Any,
    ):
        """Execute expression and return a RecordBatchReader of the results.

        Overrides the generic SQL backend version which needs a DB-API cursor with
        fetchmany(). All batches are built before this returns, see
        execute_to_pyarrow_batches(). DVT's to_pyarrow() reads every batch anyway.
        """
        table_expr = expr.as_table()
        query_ast = self.compiler.to_ast_ensure_limit(table_expr, limit, params=params)
        sql = query_ast.compile()
        self._log(sql)

        self._register_in_memory_tables(expr)

        return execute_to_pyarrow_batches(
            self.database_name,
            sql,
            fallback_schema=table_expr.schema().to_pyarrow(),
            chunk_size=chunk_size,
        )

    def _execute(self, stmt, results=True, query_parameters=None):
        with self.database_name.snapshot() as snapshot:
            data_qry = pandas_df.to_pandas(snapshot, stmt, query_parameters)
        return data_qry

    def raw_sql(self, query: str, results=False, params=None):
        with self.database_name.snapshot() as snapshot:
            rows = list(snapshot.execute_sql(query))

        return SpannerCursor(rows)

    def database(self, name=None):
        if name is None and self.dataset is None:
            raise ValueError(
                "Unable to determine Cloud Spanner dataset. Call "
                "client.database('my_dataset') or set_database('my_dataset') "
                "to assign your client a dataset."
            )
        return self.database_class(name or self.dataset, self)

    def set_database(self, name):
        self.data_instance, self.dataset = self._parse_instance_and_dataset(name)

    def exists_database(self, name):
        return self._database_handle(name).exists()

    def create_table():
        pass

    def create_view():
        pass

    def drop_table():
        pass

    def drop_view():
        pass

    def fetch_from_cursor():
        pass

    def list_primary_key_columns(self, database: Optional[str], table: str) -> list:
        """Return a list of primary key column names in key order.

        Uses a data query rather than the Admin API to avoid Admin API quota and extra permissions.
        Interleaved child tables return their full key, including inherited parent key columns.

        Args:
            database: Unused. A Spanner connection is scoped to a single database and DVT
                runs all table, schema and query calls against the connected database, the
                schema part of a table name is not a Spanner database id.
            table: The table name, matched case insensitively.

        Returns:
            A list of column names, [] for views and tables declared with PRIMARY KEY ().
        """
        with self.database_name.snapshot() as snapshot:
            return [
                row[0]
                for row in snapshot.execute_sql(
                    SPANNER_PRIMARY_KEY_COLUMNS_QUERY,
                    params={"table_name": table},
                    param_types={"table_name": param_types.STRING},
                )
            ]

    def dvt_tuple_in_supported(self) -> bool:
        """Return True if backend client supports native SQL tuple/struct IN expressions."""
        return True


def parse_instance_and_dataset(
    instance: str, dataset: Optional[str] = None
) -> Tuple[str, str, Optional[str]]:

    data_instance = instance
    dataset = dataset

    return data_instance, dataset
