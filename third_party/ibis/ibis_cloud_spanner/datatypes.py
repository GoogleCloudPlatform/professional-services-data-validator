# Copyright 2021 Google Inc.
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
from typing import List

import ibis.expr.datatypes as dt
import ibis.expr.schema as sch
from google.cloud.spanner_v1.types import (
    StructType,
    Type,
    TypeAnnotationCode,
    TypeCode,
)

_DTYPE_TO_IBIS_TYPE = {
    TypeCode.INT64: dt.int64,
    TypeCode.FLOAT32: dt.float32,
    TypeCode.FLOAT64: dt.double,
    TypeCode.BOOL: dt.boolean,
    TypeCode.STRING: dt.string,
    TypeCode.DATE: dt.date,
    TypeCode.TIMESTAMP: dt.Timestamp(timezone="UTC"),
    TypeCode.BYTES: dt.binary,
    TypeCode.NUMERIC: dt.Decimal(38, 9),
    TypeCode.JSON: dt.json,
    TypeCode.UUID: dt.uuid,
}


def is_pg_numeric(field: Type) -> bool:
    """Return True if a Spanner `Type` is a PostgreSQL dialect NUMERIC.

    PostgreSQL dialect types share a type code with a GoogleSQL type and are told apart by
    a type annotation. PG_NUMERIC is the only one that needs different handling: unlike
    GoogleSQL NUMERIC it has no fixed precision and scale. PG_JSONB and PG_OID behave like
    their type codes, JSON and INT64.
    """
    return (
        field.code == TypeCode.NUMERIC
        and field.type_annotation == TypeAnnotationCode.PG_NUMERIC
    )


def dtype_from_spanner_field(field: Type) -> dt.DataType:
    """Convert Spanner `Type` to an ibis type."""
    code = field.code
    try:
        typ = TypeCode(code)
    except ValueError:
        # A type newer than the installed google-cloud-spanner arrives as a raw int.
        raise TypeError(f"Unsupported Spanner data type: {code}") from None
    if typ == TypeCode.ARRAY:
        return dt.Array(dtype_from_spanner_field(field.array_element_type))
    if is_pg_numeric(field):
        return dt.Decimal()
    try:
        return _DTYPE_TO_IBIS_TYPE[typ]
    except KeyError:
        raise TypeError(f"Unsupported Spanner data type: {typ.name}") from None


def schema_from_spanner(fields: List[StructType.Field]) -> sch.Schema:
    return sch.Schema({f.name: dtype_from_spanner_field(f.type_) for f in fields})
