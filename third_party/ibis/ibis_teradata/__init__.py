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

from typing import Iterable, Tuple

import pandas
import warnings

import teradatasql
import ibis.expr.datatypes as dt
import ibis.expr.types as ir
from typing import Mapping, Any
import ibis.expr.schema as sch
from ibis.backends.base.sql import BaseSQLBackend

from third_party.ibis.ibis_teradata.compiler import TeradataCompiler
from third_party.ibis.ibis_teradata.datatypes import (
    TeradataTypeTranslator,
    _teradatasql_to_ibis_type,
)


def _quote_identifier(name: str) -> str:
    """Return name as a quoted identifier, doubling any double quote it contains."""
    return '"{}"'.format(name.replace('"', '""'))


class Backend(BaseSQLBackend):
    name = "teradata"
    compiler = TeradataCompiler
    NO_LOCK_SQL = "LOCKING ROW FOR ACCESS "

    def do_connect(
        self,
        host: str = None,
        user_name: str = None,
        password: str = None,
        port: int = None,
        logmech: str = None,
        use_no_lock_tables: str = "False",
        json_params: Mapping[str, Any] = None,
    ) -> None:
        self.teradata_config = dict(json_params) if json_params else {}
        explicit_config = {
            "host": host,
            "user": user_name,
            "password": password,
            "dbs_port": port,
            "logmech": logmech,
        }
        self.teradata_config.update(
            {key: value for key, value in explicit_config.items() if value is not None}
        )

        self.client = teradatasql.connect(**self.teradata_config)
        self.con = self.client.cursor()
        self.use_no_lock_tables = (
            True if use_no_lock_tables.casefold() == "True".casefold() else False
        )

    def close(self):
        """Close the connection."""
        self.con.close()

    def __del__(self):
        if getattr(self, "con", None) is not None:
            try:
                self.con.close()
            except Exception:
                pass

    @property
    def version(self):
        return teradatasql.vernumber.sVersionNumber

    LIST_DATABASE_SQL = """
    SELECT * FROM DBC.Databases
    WHERE DatabaseName LIKE '%{database_like}%'
    """

    def list_databases(self, like=None):
        database_like = like or ""

        list_database_sql = self.LIST_DATABASE_SQL.format(database_like=database_like)
        databases_df = self._execute(list_database_sql, results=True)

        return list(databases_df.DatabaseName.str.rstrip())

    LIST_TABLE_SQL = """
        SELECT * FROM DBC.Tables
        WHERE DatabaseName LIKE '%{database_like}%'
        AND TableName LIKE '%{table_like}%'
        AND TableKind LIKE '{kind_like}'
    """

    def list_tables(self, like=None, database=None, kind_like: str = "%") -> list:
        database = database or ""
        table = like or ""

        list_table_sql = self.LIST_TABLE_SQL.format(
            database_like=database, table_like=table, kind_like=kind_like
        )
        tables_df = self._execute(list_table_sql, results=True)
        return list(tables_df.TableName.str.rstrip())

    def dvt_list_tables(self, like=None, database=None) -> list:
        """Duplicate of list_tables() but only returning tables in the output."""
        return self.list_tables(like=like, database=database, kind_like="T")

    def _fully_qualified_name(self, name, database):
        if database:
            return "{}.{}".format(database, name)
        else:
            return name

    def _breakdown_qualified_name(self, qualified_name):
        database, table = qualified_name.split(".")
        return database, table

    def _get_table_schema(self, qualified_name):
        dataset, table = self._breakdown_qualified_name(qualified_name)
        return self.get_schema(table, database=dataset)

    TABLE_SCHEMA_SQL = """
    HELP COLUMN {qualified_name}.*;
    """

    def _get_teradata_schema(self, qualified_name):
        query = self.TABLE_SCHEMA_SQL.format(qualified_name=qualified_name)
        schema_df = self._execute(query, results=True)
        schema_list = schema_df.to_dict("records")
        schema = {}
        for col_data in schema_list:
            schema[col_data["Column SQL Name"].rstrip()] = (
                TeradataTypeTranslator.to_ibis(col_data)
            )

        return schema

    def get_schema(self, table_name: str, database: str = None) -> sch.Schema:
        """Return a Schema object for the indicated table and database.
        Parameters
        ----------
        table_name
            Table name
        database
            Database name
        Returns
        -------
        Schema
            Ibis schema
        """
        qualified_name = self._fully_qualified_name(table_name, database)
        schema = self._get_teradata_schema(qualified_name)
        return sch.Schema(schema)

    def _get_schema_using_query(self, query):
        cur = self.raw_sql(f"SELECT TOP 1 * FROM ({query}) AS t0")
        # resets the state of the cursor and closes operation
        cur.fetchall()
        ibis_fields = self._adapt_types(cur.description)
        return sch.Schema(ibis_fields)

    def _adapt_types(self, descr):
        names = []
        adapted_types = []
        for col in descr:
            names.append(col[0])
            teradata_typename = col[1]
            typename = _teradatasql_to_ibis_type[teradata_typename]

            if typename == "decimal":
                precision, scale = col[4:6]
                adapted_types.append(dt.Decimal(precision, scale))
            else:
                adapted_types.append(typename)
        return dict(zip(names, adapted_types))

    def _safe_raw_sql(self, query):
        # Arrow expression execution uses this hook instead of the pandas path.
        if self.use_no_lock_tables and query.strip().startswith("SELECT"):
            query = self.NO_LOCK_SQL + query
        return super()._safe_raw_sql(query)

    def _execute(self, sql, results=False, params=None):
        if self.use_no_lock_tables and sql.strip().startswith("SELECT"):
            sql = self.NO_LOCK_SQL + sql

        with warnings.catch_warnings():
            # Suppress pandas warning of SQLAlchemy connectable DB support
            warnings.simplefilter("ignore")
            df = pandas.read_sql(sql, self.client, params=params)

        if results:
            return df

        return None

    def execute(
        self,
        expr: ir.Expr,
        params: Mapping[ir.Scalar, Any] = None,
        limit: str = "default",
        **kwargs: Any,
    ):
        """Compile and execute an Ibis expression.
        Compile and execute Ibis expression using this backend client
        interface, returning results in-memory in the appropriate object type
        Parameters
        ----------
        expr
            Ibis expression
        limit
            For expressions yielding result sets; retrieve at most this number
            of values/rows. Overrides any limit already set on the expression.
        params
            Named unbound parameters
        kwargs
            Backend specific arguments. For example, the clickhouse backend
            uses this to receive `external_tables` as a dictionary of pandas
            DataFrames.
        Returns
        -------
        DataFrame | Series | Scalar
            * `Table`: pandas.DataFrame
            * `Column`: pandas.Series
            * `Scalar`: Python scalar value
        """
        # Overwrite the execute() function to use read_sql method
        kwargs.pop("timecontext", None)
        query_ast = self.compiler.to_ast_ensure_limit(expr, limit, params=params)
        sql = query_ast.compile()
        self._register_in_memory_tables(expr)

        if self.use_no_lock_tables and sql.strip().startswith("SELECT"):
            sql = self.NO_LOCK_SQL + sql

        self._log(sql)

        schema = expr.as_table().schema()

        with warnings.catch_warnings():
            # Suppress pandas warning of SQLAlchemy connectable DB support
            warnings.simplefilter("ignore")
            df = pandas.read_sql(sql, self.client)

            for col in schema.names:
                if schema.fields[col].is_date():
                    # Cast date cols as datetime64. Large timestamps i.e. '9999-12-31'
                    # will throw OutOfBoundsDatetime so keep those as 'object' data type.
                    dtype_mapping = {col: "datetime64[ns]"}
                    try:
                        df = df.astype(dtype_mapping)
                    except pandas._libs.tslibs.np_datetime.OutOfBoundsDatetime as e:
                        pass

        if df.empty:
            # Empty df infers an 'object' data type, update to float64 and datetime64.
            dtypes = {}
            for name in schema.names:
                if schema.fields[name].is_float64():
                    dtypes[name] = "float"
                if schema.fields[name].is_date() or schema.fields[name].is_timestamp():
                    dtypes[name] = "datetime64[ns]"
            df = df.astype(dtypes)

        return df

    def list_primary_key_columns(self, database: str, table: str):
        """Return a list of primary key column names."""
        list_pk_col_sql = """
            SELECT ColumnName
            FROM   DBC.IndicesV
            WHERE  DatabaseName = ?
            AND    TableName = ?
            AND    IndexType = 'K'
            ORDER BY ColumnPosition
        """
        tables_df = self._execute(
            list_pk_col_sql, results=True, params=(database, table)
        )
        return list(tables_df.ColumnName.str.rstrip())

    def raw_column_metadata(
        self, database: str = None, table: str = None, query: str = None
    ) -> Iterable[Tuple]:
        """Define this method to allow DVT to test if backend specific transformations may be needed for comparison.
        Partner method to _get_schema_using_query that retains raw data type information instead of converting
        to Ibis types.  This works in the same way as _get_schema_using_query by running a query over the DVT
        source, either schema.table or a custom query, and fetching the first row. From the cursor we can detect
        data types of the row's columns.

        Returns:
            list: A list of tuples containing the standard 7 DB API fields:
                  https://peps.python.org/pep-0249/#description
        """

        assert (database and table) or query, "We should never receive all args=None"
        if database and table:
            source = f"{_quote_identifier(database)}.{_quote_identifier(table)}".upper()
        elif query:
            source = f"({query})"

        cur = self.raw_sql(f"SELECT TOP 1 * FROM {source} t0")
        # resets the state of the cursor and closes operation
        cur.fetchall()
        yield from (
            (column[0], raw_type, *column[2:])
            for column, raw_type in zip(cur.description, cur.columntypename)
        )

    def is_char_type_padded(self, char_type: Tuple) -> bool:
        """Define this method if the backend supports character/string types that are padded and returns
        padded values, which DVT may want to trim"""
        return char_type[0] == "CHAR"

    # Methods we need to implement for BaseSQLBackend
    def create_table(self):
        pass

    def create_view(self):
        pass

    def current_database(self):
        pass

    def drop_table(self):
        pass

    def drop_view(self):
        pass

    def fetch_from_cursor(self, cursor, schema):
        pass

    def dvt_tuple_in_supported(self) -> bool:
        """Return True if backend client supports native SQL tuple/struct IN expressions."""
        return False
