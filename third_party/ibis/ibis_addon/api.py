# Copyright 2022 Google LLC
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

from typing import Iterable, Optional
import functools
import inspect
import re

import ibis
from ibis.backends.base.sql.alchemy.datatypes import AlchemyType
import ibis.expr.datatypes as dt
import ibis.expr.operations as ops
from ibis.expr.types.generic import Value
import parsy
import sqlalchemy as sa

from data_validation import consts

_IFNULL_DEFAULT_LITERAL_RE = re.compile(r"[A-Za-z0-9_-]*")


def _uuid_string_cast(self):
    """Cast UUIDs to a standard format string. For UUIDs stored in binary columns we need to inject hyphens."""
    expr = ops.Cast(self, to="string").to_expr()
    if isinstance(self.type(), dt.Binary):
        # Inject hyphens into the hex string. As far as we know only Oracle UUIDs will follow this path.
        # I tried to use Ibis join() but couldn't get sensible SQL out of it, example:
        #   ibis.literal("-").join([expr.substr(0, 8), expr.substr(8, 4), ...])
        # So I had to resort to the less ideal expression below.
        hyphenated = (
            expr.substr(0, 8)
            .concat("-")
            .concat(expr.substr(8, 4))
            .concat("-")
            .concat(expr.substr(12, 4))
            .concat("-")
            .concat(expr.substr(16, 4))
            .concat("-")
            .concat(expr.substr(20, 12))
        )
        # Oracle treats NULL as an empty string when concatenating, so without this
        # check a NULL UUID would come out as "----".
        return self.isnull().ifelse(ibis.null(), hyphenated)
    else:
        return expr.lower()


def cast(self, target_type: dt.DataType) -> Value:
    """Override ibis.expr.api's cast method.
    This allows for Timestamp-typed columns to be cast to Timestamp, since Ibis interprets some similar but non-equivalent types (eg. DateTime) to Timestamp (GitHub issue #451).
    """

    def same_type(from_type, to_type) -> bool:
        # The data type for Non-nullable columns if prefixed with "!", this is causing deviations
        # between nullable and non-nullable columns. The second comparison below is catering for this.
        return bool(
            from_type == to_type
            or str(from_type).lstrip("!") == str(to_type).lstrip("!")
        )

    if target_type == consts.CONFIG_CAST_BOOL_STRING:
        if self.type().is_numeric():
            # Comparing numeric value with boolean.
            op = ops.SimpleCase(self, (0, 1), ("false", "true"), None)
            return op.to_expr()
        elif self.type().is_string():
            # Comparing string value with boolean.
            op = ops.SimpleCase(
                self, ("0", "1", "N", "Y"), ("false", "true", "false", "true"), None
            )
            return op.to_expr()
        else:
            # Allow a standard Cast to kick in.
            target_type = "string"
    elif target_type == "bool" and self.type().is_string():
        # Comparing string value with boolean.
        op = ops.SimpleCase(self, ("0", "1", "N", "Y"), (0, 1, 0, 1), None)
        return op.to_expr()
    elif target_type == consts.CONFIG_CAST_UUID_STRING:
        return _uuid_string_cast(self)

    op = ops.Cast(self, to=target_type)
    if same_type(op.to, self.type()) and not op.to.is_timestamp():
        # noop case if passed type is the same
        return self

    if op.to.is_geospatial():
        from_geotype = self.type().geotype or "geometry"
        to_geotype = op.to.geotype
        if from_geotype == to_geotype:
            return self

    return op.to_expr()


def force_cast(self, target_type: str) -> Value:
    """New method to force cast even if data type is the same.
    Used to cast a value to itself in ComparisonFields for nuances in data types i.e. casting CHAR to VARCHAR which are both Ibis strings
    """
    if target_type == consts.CONFIG_CAST_UUID_STRING:
        return _uuid_string_cast(self)

    # validate target type
    try:
        op = ops.Cast(self, to=target_type)
    except parsy.ParseError:
        raise SyntaxError(
            f"'{target_type}' is an invalid datatype provided to cast a ComparisonField"
        )

    if op.to.is_geospatial():
        from_geotype = self.type().geotype or "geometry"
        to_geotype = op.to.geotype
        if from_geotype == to_geotype:
            return self

    return op.to_expr()


def dvt_handle_failed_column_type_inference(
    self, table: sa.Table, nulltype_cols: Iterable[str]
) -> sa.Table:
    """Handle cases where SQLAlchemy cannot infer the column types of `table`.

    This DVT duplication of Ibis code is so we can prefix the table name with
    a schema name when required. To minimize risk we've not done this globally,
    this function is imported by specific Backends as and when needed."""

    self.inspector.reflect_table(table, table.columns)
    dialect = self.con.dialect
    quoted_name = dialect.identifier_preparer.quote(table.name)
    # Start of custom DVT code
    if table.schema:
        quoted_schema = dialect.identifier_preparer.quote(table.schema)
        quoted_name = quoted_schema + "." + quoted_name
    # End of custom DVT code

    # SQLAlchemy keeps case insensitive names in lower case but quoted names
    # exactly as they are, e.g. "WarrantySpan". Match exactly first, then
    # case insensitively, and use the name as it is in table.c so that the
    # NullType column is replaced rather than a new column added alongside it.
    nulltype_cols = set(nulltype_cols)
    nulltype_cols_lower = {c.lower(): c for c in nulltype_cols}
    for colname, type in self._metadata(quoted_name):
        if colname in nulltype_cols:
            table_colname = colname
        else:
            table_colname = nulltype_cols_lower.get(colname.lower())
        if table_colname:
            # replace null types discovered by sqlalchemy with non null
            # types
            table.append_column(
                sa.Column(
                    table_colname,
                    AlchemyType.from_ibis(type),
                    nullable=type.nullable,
                    quote=self.compiler.translator_class._quote_column_names,
                ),
                replace_existing=True,
            )
    return table


def db2_type_string_length(
    ibis_column: dt.DataType, raw_data_type: list
) -> Optional[int]:
    """Returns minimum length of the column after case to string."""
    if ibis_column.is_string() and raw_data_type:
        # Position 1 in raw_types is the data length.
        return raw_data_type[1]
    elif ibis_column.is_decimal():
        # Position 2 in raw_types is the precision.
        return raw_data_type[2] if raw_data_type else 38
    elif ibis_column.is_time():
        # Time when converted to string will be at least 8 characters (HH:MI:SS).
        return 8
    elif ibis_column.is_date():
        # Date when converted to string will be at least 10 characters (YYYY-MM-DD).
        return 10
    elif ibis_column.is_timestamp():
        # Timestamp when converted to string will be at least 19 characters (YYYY-MM-DD HH:MI:SS).
        return 19
    elif ibis_column.is_integer():
        return ibis_integer_string_length(ibis_column)
    elif ibis_column.is_binary() and raw_data_type:
        # Position 1 in raw_types is the data length.
        return raw_data_type[1]
    else:
        return None


def ibis_integer_string_length(ibis_column: dt.DataType) -> Optional[int]:
    """Return the maximum string length of an integer column, including minus sign."""
    if ibis_column.is_integer():
        if isinstance(ibis_column, dt.Int64):
            return 20
        elif isinstance(ibis_column, dt.Int32):
            return 11
        elif isinstance(ibis_column, dt.Int16):
            return 6
        elif isinstance(ibis_column, dt.Int8):
            return 4
        # Safe catch all length.
        return 38
    else:
        return None


Value.force_cast = force_cast


def cache_generator_results(func):
    """Decorator to cache generator results at the instance level."""
    # Pre-compute the function signature to avoid doing this on every call
    sig = inspect.signature(func)

    @functools.wraps(func)
    def wrapper(self, *args, **kwargs):
        # Create an instance-level cache if it doesn't already exist.
        # This prevents instances from sharing cache state and avoids memory leaks.
        if not hasattr(self, "_generator_cache"):
            self._generator_cache = {}

        # Bind the provided args and kwargs to the function's signature.
        # This creates a unified representation of the arguments, avoiding cache misses
        # when identical values are passed differently (e.g., positional vs. keyword).
        bound_args = sig.bind(self, *args, **kwargs)
        bound_args.apply_defaults()

        # Remove 'self' from the arguments since the cache is already scoped to the instance
        arguments = bound_args.arguments.copy()
        arguments.pop("self", None)

        # Ensure only supported types are used to prevent frozenset failures on unhashable types
        for v in arguments.values():
            assert isinstance(
                v, (str, int, type(None))
            ), f"Unsupported argument type in cache_generator_results: {type(v)}"

        # Generate a unique cache key based on the function name and the canonical arguments
        key = (func.__name__, frozenset(arguments.items()))
        if key not in self._generator_cache:
            # Fully evaluate the generator to a list to store it in the cache
            self._generator_cache[key] = list(func(self, *args, **kwargs))

        yield from self._generator_cache[key]

    return wrapper


def check_ifnull_default_literal(val: str) -> None:
    """Validate an IFNULL replacement token that may be inlined into SQL text.

    Some engines (SQL Server, Db2 z/OS) inline the token as a quoted literal
    rather than a bind parameter, so only ASCII alphanumerics, underscore and
    hyphen are permitted.

    Args:
        val: The replacement token.

    Raises:
        ValueError: If the token is not a string or contains disallowed characters.
    """
    if not isinstance(val, str) or not _IFNULL_DEFAULT_LITERAL_RE.fullmatch(val):
        raise ValueError(
            f"IFNULL replacement value {val!r} contains invalid characters. "
            "Only ASCII alphanumeric, underscore and hyphen characters are allowed."
        )
