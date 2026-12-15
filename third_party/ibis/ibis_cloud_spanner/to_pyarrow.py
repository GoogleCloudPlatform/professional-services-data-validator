# Copyright 2026 Google LLC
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

"""Build PyArrow record batches from Spanner query results.

Spanner has no native Arrow API. Rather than letting PyArrow infer column types from the
Python values returned by google-cloud-spanner, each column's Arrow type comes from the
Spanner result's field types. This matters because:
  - BYTES values are returned as base64 text and must be decoded.
  - JSON values are returned as JsonObject (a dict) and must be serialized to strings.
  - NUMERIC precision, and the type of all-NULL columns, would otherwise be guessed per batch.

PostgreSQL dialect NUMERIC (PG_NUMERIC) is the exception. It has no fixed precision and
scale, so its Arrow decimal type is inferred from the values in each chunk and the chunks
are then unified to one type.
"""

import base64
import itertools
from typing import Callable, Collection, Iterator, List, Optional, Tuple

import pyarrow as pa
from google.cloud.spanner_v1.types import Type, TypeCode

from third_party.ibis.ibis_cloud_spanner.datatypes import is_pg_numeric
from third_party.ibis.ibis_pyarrow.execution import _unify_record_batches

# TIMESTAMP is microseconds: Arrow nanosecond timestamps cannot hold Spanner's full
# range (years 0001 to 9999), sub-microsecond digits are dropped.
_SCALAR_ARROW_TYPES = {
    TypeCode.BOOL: pa.bool_(),
    TypeCode.INT64: pa.int64(),
    TypeCode.FLOAT64: pa.float64(),
    TypeCode.FLOAT32: pa.float32(),
    TypeCode.STRING: pa.string(),
    TypeCode.BYTES: pa.binary(),
    TypeCode.DATE: pa.date32(),
    TypeCode.TIMESTAMP: pa.timestamp("us", tz="UTC"),
    TypeCode.NUMERIC: pa.decimal128(38, 9),
    TypeCode.JSON: pa.string(),
    TypeCode.UUID: pa.string(),
}
# decimal256, the widest Arrow decimal.
_MAX_ARROW_DECIMAL_PRECISION = 76


def _type_code(field_type: Type) -> TypeCode:
    try:
        return TypeCode(field_type.code)
    except ValueError:
        # A type newer than the installed google-cloud-spanner arrives as a raw int.
        raise TypeError(f"Unsupported Spanner data type: {field_type.code}") from None


def arrow_type_from_spanner_field(field_type: Type) -> pa.DataType:
    """Return the Arrow type for a Spanner field type.

    For PG_NUMERIC this is only the type used when a column has no values to infer the
    decimal type from, see _pg_numeric_arrow_array().
    """
    typ = _type_code(field_type)
    if typ == TypeCode.ARRAY:
        return pa.list_(arrow_type_from_spanner_field(field_type.array_element_type))
    try:
        return _SCALAR_ARROW_TYPES[typ]
    except KeyError:
        raise TypeError(f"Unsupported Spanner data type: {typ.name}") from None


def _decode_bytes_to_hex(value) -> str:
    """Decode a base64 Spanner BYTES value into a lowercase hex string."""
    return base64.b64decode(value).hex()


def _value_converter(field_type: Type) -> Optional[Callable]:
    """Return a function converting a non-NULL client value, or None if none is needed."""
    typ = _type_code(field_type)
    if typ == TypeCode.BYTES:
        return base64.b64decode
    if typ == TypeCode.JSON:
        return lambda value: value.serialize()
    if typ == TypeCode.UUID:
        # google-cloud-spanner returns uuid.UUID objects, DVT represents UUIDs as strings.
        return str
    if typ == TypeCode.ARRAY:
        element_converter = _value_converter(field_type.array_element_type)
        if element_converter is None:
            return None
        return lambda value: [
            None if element is None else element_converter(element) for element in value
        ]
    return None


def _to_arrow_array(
    values: tuple, arrow_type: pa.DataType, converter: Optional[Callable]
) -> pa.Array:
    if converter is not None:
        values = [None if value is None else converter(value) for value in values]
    return pa.array(values, type=arrow_type)


def _is_pg_numeric_column(field_type: Type) -> bool:
    """Return True for PG_NUMERIC and ARRAY<PG_NUMERIC> field types."""
    if _type_code(field_type) == TypeCode.ARRAY:
        return _is_pg_numeric_column(field_type.array_element_type)
    return is_pg_numeric(field_type)


def _flatten(values: tuple) -> Iterator:
    """Yield the non-NULL values of a column, including the elements of array values."""
    for value in values:
        if isinstance(value, list):
            yield from _flatten(value)
        elif value is not None:
            yield value


def _pg_numeric_arrow_array(values: tuple, name: str) -> pa.Array:
    """Return an Arrow array of PG_NUMERIC or ARRAY<PG_NUMERIC> values.

    PyArrow infers the smallest decimal type that holds every value. With no values to
    infer from the type is null (or a list of null), see _unify_pg_numeric_batches().

    Raises:
        ValueError: If a value cannot be represented as an Arrow decimal.
    """
    try:
        return pa.array(values)
    except (pa.ArrowInvalid, TypeError) as exc:
        if any(not value.is_finite() for value in _flatten(values)):
            reason = "contains NaN"
        else:
            reason = f"needs more than {_MAX_ARROW_DECIMAL_PRECISION} digits"
        raise ValueError(
            f"Spanner PostgreSQL NUMERIC column {name} {reason},"
            " which cannot be represented as an Arrow decimal"
        ) from exc


def _decimal_type(arrow_type: pa.DataType) -> Optional[pa.DataType]:
    """Return the decimal type inferred for a PG_NUMERIC column, None if it had no values."""
    if pa.types.is_list(arrow_type):
        arrow_type = arrow_type.value_type
    return arrow_type if pa.types.is_decimal(arrow_type) else None


def _unify_pg_numeric_batches(
    batches: List[pa.RecordBatch], default_schema: pa.Schema, pg_numeric: List[bool]
) -> Tuple[pa.Schema, List[pa.RecordBatch]]:
    """Give the PG_NUMERIC columns of every batch the same Arrow decimal type.

    Args:
        batches: Record batches whose PG_NUMERIC columns have types inferred per batch.
        default_schema: The schema from arrow_type_from_spanner_field(), a PG_NUMERIC
            column takes its type from here if it has no values in any batch.
        pg_numeric: Whether each column is PG_NUMERIC or ARRAY<PG_NUMERIC>.

    Raises:
        ValueError: If the values of a column do not fit in one Arrow decimal type.
    """
    pg_numeric_columns = [i for i, is_pg in enumerate(pg_numeric) if is_pg]
    for i in pg_numeric_columns:
        decimal_types = [
            decimal_type
            for decimal_type in (_decimal_type(b.schema.field(i).type) for b in batches)
            if decimal_type is not None
        ]
        if not decimal_types:
            continue
        # Enough digits for the largest integer part and the largest scale.
        precision = max(t.precision - t.scale for t in decimal_types) + max(
            t.scale for t in decimal_types
        )
        if precision > _MAX_ARROW_DECIMAL_PRECISION:
            raise ValueError(
                f"Spanner PostgreSQL NUMERIC column {default_schema.field(i).name} needs"
                f" more than {_MAX_ARROW_DECIMAL_PRECISION} digits,"
                " which cannot be represented as an Arrow decimal"
            )

    schema, batches = _unify_record_batches(batches)

    no_values = [
        i for i in pg_numeric_columns if _decimal_type(schema.field(i).type) is None
    ]
    if no_values:
        schema = pa.schema(
            [
                default_schema.field(i) if i in no_values else field
                for i, field in enumerate(schema)
            ]
        )
        batches = [
            pa.RecordBatch.from_arrays(
                [
                    column.cast(schema.field(i).type) if i in no_values else column
                    for i, column in enumerate(batch.columns)
                ],
                schema=schema,
            )
            for batch in batches
        ]
    return schema, batches


# Rows per record batch. The temporary Python objects for a chunk are several times the size of
# the Arrow data (measured peak for 1M narrow rows: 320 MiB at 1,000,000 rows per chunk, 16 MiB
# at 50,000), and smaller chunks were no slower. pa.string() and pa.binary() have 32-bit offsets,
# so one column of one batch is limited to 2 GiB: at 50,000 rows that needs an average of more
# than ~43 KiB per row in a single STRING, BYTES or JSON column.
DEFAULT_CHUNK_SIZE = 50_000


def _record_batch_from_rows(
    rows: list,
    schema: pa.Schema,
    converters: List[Optional[Callable]],
    pg_numeric: List[bool],
) -> pa.RecordBatch:
    columns = zip(*rows)
    arrays = [
        (
            _pg_numeric_arrow_array(values, field.name)
            if is_pg
            else _to_arrow_array(values, field.type, converter)
        )
        for values, field, converter, is_pg in zip(
            columns, schema, converters, pg_numeric
        )
    ]
    if any(pg_numeric):
        # The types of PG_NUMERIC columns are inferred, so may differ from the schema.
        return pa.RecordBatch.from_arrays(arrays, names=schema.names)
    return pa.RecordBatch.from_arrays(arrays, schema=schema)


def record_batches_from_result(
    result,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    hex_columns: Collection[str] = (),
) -> Tuple[Optional[pa.Schema], List[pa.RecordBatch]]:
    """Read a Spanner StreamedResultSet into typed PyArrow record batches.

    The result must be read while its snapshot is open.

    Args:
        result: The Spanner StreamedResultSet to read.
        chunk_size: Rows per record batch.
        hex_columns: Output column names whose BYTES values should be decoded to
            lowercase hex strings (pa.string()). Used for Spanner PostgreSQL
            HashBytes columns because Spanner PG has no SQL hex function.

    Returns:
        The Arrow schema and record batches. The schema is None if the result has no field
        metadata, the caller should then fall back to the expected schema.
    """
    rows = iter(result)
    hex_set = frozenset(hex_columns)
    schema = None
    converters = []
    pg_numeric = []
    batches = []
    while True:
        chunk = list(itertools.islice(rows, chunk_size))
        if schema is None:
            # Field metadata is only populated once the first response has been read.
            # result.fields raises AttributeError if the stream returned no responses.
            metadata = result.metadata
            fields = metadata.row_type.fields if metadata else ()
            if not fields:
                return None, []
            schema_fields = []
            converters = []
            for field in fields:
                if field.name in hex_set and _type_code(field.type_) == TypeCode.BYTES:
                    schema_fields.append(pa.field(field.name, pa.string()))
                    converters.append(_decode_bytes_to_hex)
                else:
                    schema_fields.append(
                        pa.field(field.name, arrow_type_from_spanner_field(field.type_))
                    )
                    converters.append(_value_converter(field.type_))
            schema = pa.schema(schema_fields)
            pg_numeric = [_is_pg_numeric_column(field.type_) for field in fields]
        if not chunk:
            break
        batches.append(_record_batch_from_rows(chunk, schema, converters, pg_numeric))
        last_chunk = len(chunk) < chunk_size
        # Free this chunk's rows before the next chunk is read.
        del chunk
        if last_chunk:
            break
    if batches and any(pg_numeric):
        schema, batches = _unify_pg_numeric_batches(batches, schema, pg_numeric)
    return schema, batches
