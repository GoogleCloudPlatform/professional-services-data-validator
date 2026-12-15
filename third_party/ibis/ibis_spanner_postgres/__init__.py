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

"""Ibis backend for Cloud Spanner databases using the PostgreSQL dialect.

Uses a compile-only SQLAlchemy PostgreSQL compiler (`con = None`) paired with
the native `google-cloud-spanner` client for all metadata and data queries.
"""

from typing import Any, Mapping, Optional, Set

from google.cloud import spanner
from google.cloud.spanner_v1 import param_types
import ibis.expr.operations as ops
import ibis.expr.schema as sch
import ibis.expr.types as ir
from ibis.backends.base.sql.alchemy import BaseAlchemyBackend
from ibis.backends.postgres.datatypes import PostgresType
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import dialect as pg_dialect

from third_party.ibis.ibis_cloud_spanner.client import SpannerCursor
from third_party.ibis.ibis_cloud_spanner.native import (
    create_spanner_handles,
    execute_to_pyarrow_batches,
    schema_from_query,
)
from third_party.ibis.ibis_cloud_spanner.to_pyarrow import DEFAULT_CHUNK_SIZE
from third_party.ibis.ibis_spanner_postgres.compiler import SpannerPostgresCompiler

DEFAULT_SCHEMA = "public"

SPANNER_PG_LIST_SCHEMAS_QUERY = (
    "SELECT schema_name FROM information_schema.schemata"
    " WHERE schema_name NOT IN ('information_schema', 'pg_catalog', 'spanner_sys')"
    " ORDER BY schema_name"
)
SPANNER_PG_LIST_TABLES_QUERY = (
    "SELECT table_name FROM information_schema.tables"
    " WHERE table_schema = $1"
    " AND ((table_type = 'BASE TABLE' AND spanner_state = 'COMMITTED')"
    " OR table_type = 'VIEW')"
    " ORDER BY table_name"
)
SPANNER_PG_LIST_BASE_TABLES_QUERY = (
    "SELECT table_name FROM information_schema.tables"
    " WHERE table_schema = $1"
    " AND table_type = 'BASE TABLE' AND spanner_state = 'COMMITTED'"
    " ORDER BY table_name"
)
SPANNER_PG_TABLE_EXISTS_QUERY = (
    "SELECT table_name FROM information_schema.tables"
    " WHERE table_schema = $1 AND table_name = $2"
)
SPANNER_PG_NOT_NULL_COLUMNS_QUERY = (
    "SELECT column_name FROM information_schema.columns"
    " WHERE table_schema = $1 AND table_name = $2"
    " AND is_nullable = 'NO'"
)
SPANNER_PG_PRIMARY_KEY_COLUMNS_QUERY = (
    "SELECT column_name FROM information_schema.index_columns"
    " WHERE table_schema = $1 AND table_name = $2"
    " AND index_type = 'PRIMARY_KEY'"
    " ORDER BY ordinal_position"
)


def _is_hashbytes_expr(node: ops.Node) -> bool:
    """Return True if an expression node originates from ops.HashBytes."""
    while isinstance(node, ops.Alias):
        node = node.arg
    if isinstance(node, ops.HashBytes):
        return True
    if isinstance(node, ops.TableColumn):
        return node.name in _hashbytes_columns(node.table)
    return False


def _hashbytes_columns(table_op: ops.TableNode) -> Set[str]:
    """Return output column names produced by ops.HashBytes in a table expression."""
    if isinstance(table_op, (ops.Limit, ops.Distinct, ops.SelfReference)):
        return _hashbytes_columns(table_op.table)
    if not isinstance(table_op, ops.Selection):
        return set()
    if not table_op.selections:
        return _hashbytes_columns(table_op.table)
    cols: Set[str] = set()
    for sel in table_op.selections:
        if isinstance(sel, ops.TableNode):
            cols.update(_hashbytes_columns(sel))
        elif isinstance(sel, ops.Value):
            if _is_hashbytes_expr(sel):
                cols.add(sel.name)
            else:
                cols.discard(sel.name)
    return cols


class SpannerPostgresBackend(BaseAlchemyBackend):
    name = "spanner_postgres"
    compiler = SpannerPostgresCompiler
    # numeric_dollar avoids pyformat doubling '%' to '%%' in bound SQL literals
    # and modulo expressions.
    dialect = pg_dialect(paramstyle="numeric_dollar")

    def __init__(self):
        super().__init__()
        self.con = None
        self.meta = sa.MetaData()
        self._schemas = {}
        self.client = None
        self.instance = None
        self.database_name = None
        self.data_instance = None
        self.dataset = None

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
        """Connect to a Spanner PostgreSQL dialect database.

        Args:
            client, instance, database: Optional handles already opened with
                create_spanner_handles(), pass all three or none. When omitted they are
                created from the other arguments.
        """
        handles = (client, instance, database)
        if all(handle is None for handle in handles):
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
        self.data_instance = instance_id
        self.dataset = database_id

    @property
    def instance_id(self):
        return self.data_instance

    @property
    def dataset_id(self):
        return self.dataset

    @property
    def version(self):
        return spanner.__version__

    @property
    def current_database(self):
        return self.database_name

    @property
    def _current_schema(self) -> str:
        return DEFAULT_SCHEMA

    def _quote(self, name: str) -> str:
        preparer = self.dialect.identifier_preparer
        if self.compiler.translator_class._quote_table_names:
            return preparer.quote_identifier(name)
        return preparer.quote(name)

    def _compile_type(self, dtype) -> str:
        return sa.types.to_instance(
            self.compiler.translator_class.get_sqla_type(dtype)
        ).compile(dialect=self.dialect)

    def _register_udfs(self, expr: ir.Expr) -> None:
        """No-op: compile-only backend has no SQLAlchemy Engine (con is None)."""

    def list_databases(self, like: Optional[str] = None) -> list:
        """Return PostgreSQL schema names, excluding system schemas."""
        with self.database_name.snapshot() as snapshot:
            schemas = [
                row[0] for row in snapshot.execute_sql(SPANNER_PG_LIST_SCHEMAS_QUERY)
            ]
        return self._filter_with_like(schemas, like)

    def _list_tables_using_query(
        self, query: str, like: Optional[str] = None, database: Optional[str] = None
    ) -> list:
        schema_name = database or DEFAULT_SCHEMA
        with self.database_name.snapshot() as snapshot:
            tables = [
                row[0]
                for row in snapshot.execute_sql(
                    query,
                    params={"p1": schema_name},
                    param_types={"p1": param_types.STRING},
                )
            ]
        return self._filter_with_like(tables, like)

    def list_tables(
        self, like: Optional[str] = None, database: Optional[str] = None
    ) -> list:
        """Return tables and views in the given PostgreSQL schema (default 'public')."""
        return self._list_tables_using_query(
            SPANNER_PG_LIST_TABLES_QUERY, like=like, database=database
        )

    def dvt_list_tables(
        self, like: Optional[str] = None, database: Optional[str] = None
    ) -> list:
        """Return base tables in the given PostgreSQL schema, excluding views."""
        return self._list_tables_using_query(
            SPANNER_PG_LIST_BASE_TABLES_QUERY, like=like, database=database
        )

    def exists_table(
        self,
        name: str,
        database: Optional[str] = None,
        schema: Optional[str] = None,
    ) -> bool:
        """Return True if a table or view exists case-sensitively in the schema."""
        schema_name = schema or database or DEFAULT_SCHEMA
        with self.database_name.snapshot() as snapshot:
            rows = list(
                snapshot.execute_sql(
                    SPANNER_PG_TABLE_EXISTS_QUERY,
                    params={"p1": schema_name, "p2": name},
                    param_types={
                        "p1": param_types.STRING,
                        "p2": param_types.STRING,
                    },
                )
            )
        return bool(rows)

    def get_schema(
        self,
        table_name: str,
        schema: Optional[str] = None,
        database: Optional[str] = None,
    ) -> sch.Schema:
        """Return the Ibis schema for a table or view (case-sensitive)."""
        schema_name = schema or DEFAULT_SCHEMA
        preparer = self.dialect.identifier_preparer
        qualified = (
            f"{preparer.quote_identifier(schema_name)}."
            f"{preparer.quote_identifier(table_name)}"
        )
        table_schema = schema_from_query(
            self.database_name, f"SELECT * FROM {qualified} LIMIT 0"
        )
        with self.database_name.snapshot() as snapshot:
            not_null = {
                row[0]
                for row in snapshot.execute_sql(
                    SPANNER_PG_NOT_NULL_COLUMNS_QUERY,
                    params={"p1": schema_name, "p2": table_name},
                    param_types={
                        "p1": param_types.STRING,
                        "p2": param_types.STRING,
                    },
                )
            }
        return sch.Schema(
            {
                name: dtype.copy(nullable=False) if name in not_null else dtype
                for name, dtype in table_schema.items()
            }
        )

    def list_primary_key_columns(self, database: Optional[str], table: str) -> list:
        """Return primary key column names in ordinal order (case-sensitive)."""
        schema_name = database or DEFAULT_SCHEMA
        with self.database_name.snapshot() as snapshot:
            return [
                row[0]
                for row in snapshot.execute_sql(
                    SPANNER_PG_PRIMARY_KEY_COLUMNS_QUERY,
                    params={"p1": schema_name, "p2": table},
                    param_types={
                        "p1": param_types.STRING,
                        "p2": param_types.STRING,
                    },
                )
            ]

    def table(
        self, name: str, database: Optional[str] = None, schema: Optional[str] = None
    ):
        schema_name = schema or DEFAULT_SCHEMA
        ibis_schema = self.get_schema(name, schema=schema_name)
        self._schemas[(schema_name, name)] = ibis_schema
        ns = ops.Namespace(schema=schema_name, database=database)
        return ops.DatabaseTable(
            name=name, schema=ibis_schema, source=self, namespace=ns
        ).to_expr()

    def _get_sqla_table(self, name: str, namespace=None, autoload: bool = True):
        schema_name = (namespace.schema if namespace else None) or DEFAULT_SCHEMA
        ibis_schema = self._schemas.get((schema_name, name))
        if ibis_schema is None:
            ibis_schema = self.get_schema(name, schema=schema_name)
        cols = [
            sa.Column(col, PostgresType.from_ibis(dtype), nullable=dtype.nullable)
            for col, dtype in ibis_schema.items()
        ]
        return sa.Table(
            name, self.meta, *cols, schema=schema_name, extend_existing=True
        )

    def _get_schema_using_query(self, query: str) -> sch.Schema:
        return schema_from_query(
            self.database_name, f"SELECT * FROM ({query}) AS t0 LIMIT 0"
        )

    def _metadata(self, query: str):
        return self._get_schema_using_query(query).items()

    def sql(self, query: str, schema=None, dialect=None):
        ibis_schema = (
            sch.schema(schema)
            if schema is not None
            else self._get_schema_using_query(query)
        )
        return ops.SQLQueryResult(query, ibis_schema, self).to_expr()

    def compile(
        self,
        expr: ir.Expr,
        limit: Optional[str] = None,
        params: Optional[Mapping[ir.Scalar, Any]] = None,
        **kwargs: Any,
    ) -> str:
        sa_expr = self.compiler.to_ast_ensure_limit(
            expr, limit, params=params
        ).compile()
        return str(
            sa_expr.compile(
                dialect=self.dialect, compile_kwargs={"literal_binds": True}
            )
        )

    def _to_sql(self, expr: ir.Expr, **kwargs: Any) -> str:
        return self.compile(expr, **kwargs)

    def to_pyarrow_batches(
        self,
        expr: ir.Expr,
        *,
        params: Optional[Mapping[ir.Scalar, Any]] = None,
        limit: Optional[str] = None,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        **kwargs: Any,
    ):
        table_expr = expr.as_table()
        sql = self.compile(table_expr, limit=limit, params=params)
        self._log(sql)

        hex_columns = _hashbytes_columns(table_expr.op())
        return execute_to_pyarrow_batches(
            self.database_name,
            sql,
            fallback_schema=table_expr.schema().to_pyarrow(),
            chunk_size=chunk_size,
            hex_columns=hex_columns,
        )

    def execute(
        self,
        expr: ir.Expr,
        params: Optional[Mapping[ir.Scalar, Any]] = None,
        limit: str = "default",
        **kwargs: Any,
    ):
        kwargs.pop("timecontext", None)
        result = self.to_pyarrow(expr, params=params, limit=limit, **kwargs)
        if hasattr(result, "to_pandas"):
            return result.to_pandas()
        return result.as_py()

    def raw_sql(self, query: str, results: bool = False, params=None):
        with self.database_name.snapshot() as snapshot:
            rows = list(snapshot.execute_sql(query))
        return SpannerCursor(rows)

    def dvt_tuple_in_supported(self) -> bool:
        """Return True: Spanner PostgreSQL supports native tuple IN expressions."""
        return True


Backend = SpannerPostgresBackend
