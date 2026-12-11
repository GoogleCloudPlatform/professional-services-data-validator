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

"""Unit tests for mapping Spanner PostgreSQL dialect types to Ibis types.

PostgreSQL dialect types are a GoogleSQL type code plus a type annotation.
"""

from unittest import mock

from google.cloud.spanner_v1.types import (
    StructType,
    Type,
    TypeAnnotationCode,
    TypeCode,
)
import ibis.expr.datatypes as dt
import pytest

from third_party.ibis.ibis_cloud_spanner import native
from third_party.ibis.ibis_cloud_spanner.datatypes import (
    dtype_from_spanner_field,
    is_pg_numeric,
)

PG_NUMERIC = Type(code=TypeCode.NUMERIC, type_annotation=TypeAnnotationCode.PG_NUMERIC)
PG_JSONB = Type(code=TypeCode.JSON, type_annotation=TypeAnnotationCode.PG_JSONB)
PG_OID = Type(code=TypeCode.INT64, type_annotation=TypeAnnotationCode.PG_OID)


@pytest.mark.parametrize(
    ("field", "expected_dtype"),
    [
        # PostgreSQL NUMERIC has no fixed precision and scale.
        (PG_NUMERIC, dt.Decimal()),
        (
            Type(code=TypeCode.ARRAY, array_element_type=PG_NUMERIC),
            dt.Array(dt.Decimal()),
        ),
        (PG_JSONB, dt.json),
        (PG_OID, dt.int64),
    ],
)
def test_dtype_from_spanner_field(field, expected_dtype):
    dtype = dtype_from_spanner_field(field)

    assert dtype == expected_dtype
    assert isinstance(dtype, dt.DataType)


def test_dtype_from_spanner_field_pg_numeric_is_unbounded():
    dtype = dtype_from_spanner_field(PG_NUMERIC)

    assert dtype.precision is None
    assert dtype.scale is None


@pytest.mark.parametrize(
    ("field", "expected"),
    [
        (PG_NUMERIC, True),
        # GoogleSQL NUMERIC.
        (Type(code=TypeCode.NUMERIC), False),
        # The annotation only means PG_NUMERIC on a NUMERIC type code.
        (PG_JSONB, False),
        (PG_OID, False),
    ],
)
def test_is_pg_numeric(field, expected):
    assert is_pg_numeric(field) is expected


def test_schema_from_query():
    """The schema of a query or table comes from the result's field metadata."""
    result = mock.MagicMock()
    result.__iter__.return_value = iter([])
    result.fields = [
        StructType.Field(name="col_numeric", type_=PG_NUMERIC),
        StructType.Field(name="col_jsonb", type_=PG_JSONB),
        StructType.Field(name="col_oid", type_=PG_OID),
    ]
    database = mock.MagicMock()
    snapshot = database.snapshot.return_value.__enter__.return_value
    snapshot.execute_sql.return_value = result

    schema = native.schema_from_query(database, "SELECT * FROM t LIMIT 0")

    assert dict(schema.items()) == {
        "col_numeric": dt.Decimal(),
        "col_jsonb": dt.json,
        "col_oid": dt.int64,
    }
