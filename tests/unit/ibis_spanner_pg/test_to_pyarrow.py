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

"""Unit tests for building PyArrow record batches from Spanner PostgreSQL dialect results.

PostgreSQL NUMERIC (PG_NUMERIC) has no fixed precision and scale, so its Arrow decimal
type is inferred from the values rather than taken from the Spanner field type.
"""

import base64
import decimal
import hashlib
from types import SimpleNamespace
from unittest import mock

from google.cloud.spanner_v1.data_types import JsonObject
from google.cloud.spanner_v1.types import (
    StructType,
    Type,
    TypeAnnotationCode,
    TypeCode,
)
import pyarrow
import pytest

from third_party.ibis.ibis_cloud_spanner import native
from third_party.ibis.ibis_cloud_spanner.to_pyarrow import (
    arrow_type_from_spanner_field,
    record_batches_from_result,
)

PG_NUMERIC = Type(code=TypeCode.NUMERIC, type_annotation=TypeAnnotationCode.PG_NUMERIC)
PG_NUMERIC_ARRAY = Type(code=TypeCode.ARRAY, array_element_type=PG_NUMERIC)
PG_JSONB = Type(code=TypeCode.JSON, type_annotation=TypeAnnotationCode.PG_JSONB)
PG_OID = Type(code=TypeCode.INT64, type_annotation=TypeAnnotationCode.PG_OID)
D = decimal.Decimal


class _FakeResult:
    """Stand-in for google-cloud-spanner's StreamedResultSet.

    Rows are returned as the client would decode them and field metadata is only
    available once reading has started.
    """

    def __init__(self, fields, rows):
        self._fields = fields
        self._rows = rows
        self._started = False

    def __iter__(self):
        self._started = True
        yield from self._rows

    @property
    def metadata(self):
        if not self._started:
            return None
        return SimpleNamespace(row_type=SimpleNamespace(fields=self._fields))


def _field(name, field_type):
    return StructType.Field(name=name, type_=field_type)


def _pg_numeric_result(rows, field_type=PG_NUMERIC):
    """A result with one PG_NUMERIC column, rows is a list of column values."""
    return _FakeResult([_field("col_numeric", field_type)], [[value] for value in rows])


@pytest.mark.parametrize(
    ("field_type", "expected_type"),
    [
        (PG_NUMERIC, pyarrow.decimal128(38, 9)),
        (PG_NUMERIC_ARRAY, pyarrow.list_(pyarrow.decimal128(38, 9))),
        (PG_JSONB, pyarrow.string()),
        (PG_OID, pyarrow.int64()),
    ],
)
def test_arrow_type_from_spanner_field(field_type, expected_type):
    """For PG_NUMERIC this is the type of a column with no values to infer from."""
    assert arrow_type_from_spanner_field(field_type) == expected_type


@pytest.mark.parametrize(
    ("rows", "expected_type"),
    [
        # GoogleSQL NUMERIC is decimal128(38, 9), avg(bigint) returns scale 16.
        ([D("0.1234567890123456"), D("3")], pyarrow.decimal128(17, 16)),
        # More digits than decimal128 holds.
        ([D("9" * 40 + ".5")], pyarrow.decimal256(41, 1)),
        ([D("9" * 76)], pyarrow.decimal256(76, 0)),
        ([D("-1.5"), None, D("0")], pyarrow.decimal128(2, 1)),
    ],
)
def test_record_batches_from_result_pg_numeric(rows, expected_type):
    """The decimal type comes from the values, precision and scale are not fixed."""
    schema, batches = record_batches_from_result(_pg_numeric_result(rows))

    assert schema.field("col_numeric").type == expected_type
    assert batches[0].schema == schema
    assert pyarrow.Table.from_batches(batches).column("col_numeric").to_pylist() == rows


@pytest.mark.parametrize(
    ("rows", "expected_type"),
    [
        ([D("1.5"), D("100.125")], pyarrow.decimal128(6, 3)),
        # An all-NULL chunk does not widen the type.
        ([D("1.5"), None], pyarrow.decimal128(2, 1)),
        ([None, D("1.5")], pyarrow.decimal128(2, 1)),
        ([D("1.5"), None, D("9" * 40), D("0.125")], pyarrow.decimal256(43, 3)),
        ([D("9" * 70), D("0.123456")], pyarrow.decimal256(76, 6)),
    ],
)
def test_record_batches_from_result_pg_numeric_unifies_chunks(rows, expected_type):
    """Each chunk infers its own decimal type, the batches share the unified type."""
    schema, batches = record_batches_from_result(_pg_numeric_result(rows), chunk_size=1)
    one_chunk_schema, _ = record_batches_from_result(_pg_numeric_result(rows))

    assert schema.field("col_numeric").type == expected_type
    # The type does not depend on how the rows were chunked.
    assert one_chunk_schema == schema
    assert len(batches) == len(rows)
    assert all(batch.schema == schema for batch in batches)
    assert pyarrow.Table.from_batches(batches).column("col_numeric").to_pylist() == rows


@pytest.mark.parametrize("chunk_size", [1, 10])
def test_record_batches_from_result_pg_numeric_all_null(chunk_size):
    schema, batches = record_batches_from_result(
        _pg_numeric_result([None, None]), chunk_size=chunk_size
    )

    assert schema.field("col_numeric").type == pyarrow.decimal128(38, 9)
    assert all(batch.schema == schema for batch in batches)
    assert pyarrow.Table.from_batches(batches).to_pylist() == [
        {"col_numeric": None},
        {"col_numeric": None},
    ]


def test_record_batches_from_result_pg_numeric_no_rows():
    schema, batches = record_batches_from_result(_pg_numeric_result([]))

    assert schema.field("col_numeric").type == pyarrow.decimal128(38, 9)
    assert batches == []


@pytest.mark.parametrize("chunk_size", [1, 10])
def test_record_batches_from_result_pg_numeric_array(chunk_size):
    rows = [
        [D("1.5"), None],
        None,
        [],
        [D("0.1234567890123456"), D("9" * 30)],
    ]

    schema, batches = record_batches_from_result(
        _pg_numeric_result(rows, PG_NUMERIC_ARRAY), chunk_size=chunk_size
    )

    assert schema.field("col_numeric").type == pyarrow.list_(pyarrow.decimal256(46, 16))
    assert all(batch.schema == schema for batch in batches)
    assert pyarrow.Table.from_batches(batches).column("col_numeric").to_pylist() == rows


@pytest.mark.parametrize("chunk_size", [1, 10])
def test_record_batches_from_result_pg_numeric_array_without_values(chunk_size):
    rows = [None, [], [None]]

    schema, batches = record_batches_from_result(
        _pg_numeric_result(rows, PG_NUMERIC_ARRAY), chunk_size=chunk_size
    )

    assert schema.field("col_numeric").type == pyarrow.list_(pyarrow.decimal128(38, 9))
    assert all(batch.schema == schema for batch in batches)
    assert pyarrow.Table.from_batches(batches).column("col_numeric").to_pylist() == rows


@pytest.mark.parametrize(
    ("rows", "field_type"),
    [
        ([D("NaN")], PG_NUMERIC),
        ([D("1.5"), None, D("NaN")], PG_NUMERIC),
        ([[D("1.5"), D("NaN")]], PG_NUMERIC_ARRAY),
    ],
)
def test_record_batches_from_result_pg_numeric_nan(rows, field_type):
    """PostgreSQL NUMERIC can hold NaN, an Arrow decimal cannot."""
    with pytest.raises(
        ValueError,
        match="^Spanner PostgreSQL NUMERIC column col_numeric contains NaN,"
        " which cannot be represented as an Arrow decimal$",
    ):
        record_batches_from_result(_pg_numeric_result(rows, field_type))


@pytest.mark.parametrize(
    ("rows", "field_type", "chunk_size"),
    [
        ([D("9" * 77)], PG_NUMERIC, 10),
        # 70 integer digits and 20 decimal places need 90 digits in one type.
        ([D("9" * 70), D("0." + "1" * 20)], PG_NUMERIC, 10),
        # The same values in separate chunks each fit, the unified type does not.
        ([D("9" * 70), D("0." + "1" * 20)], PG_NUMERIC, 1),
        ([[D("9" * 77)]], PG_NUMERIC_ARRAY, 10),
        ([[D("9" * 70)], [D("0." + "1" * 20)]], PG_NUMERIC_ARRAY, 1),
    ],
)
def test_record_batches_from_result_pg_numeric_too_many_digits(
    rows, field_type, chunk_size
):
    """decimal256 is the widest Arrow decimal, it holds 76 digits."""
    with pytest.raises(
        ValueError,
        match="^Spanner PostgreSQL NUMERIC column col_numeric needs more than 76 digits,"
        " which cannot be represented as an Arrow decimal$",
    ):
        record_batches_from_result(
            _pg_numeric_result(rows, field_type), chunk_size=chunk_size
        )


def test_record_batches_from_result_pg_numeric_with_other_columns():
    """Only PG_NUMERIC columns are inferred, other columns keep their Spanner types."""
    fields = [
        _field("id", Type(code=TypeCode.INT64)),
        _field("col_numeric", PG_NUMERIC),
        _field("col_string", Type(code=TypeCode.STRING)),
        _field("col_numeric_null", PG_NUMERIC),
    ]
    rows = [[1, D("1.5"), None, None], [2, D("100.125"), None, None]]

    schema, batches = record_batches_from_result(
        _FakeResult(fields, rows), chunk_size=1
    )

    assert schema == pyarrow.schema(
        [
            pyarrow.field("id", pyarrow.int64()),
            pyarrow.field("col_numeric", pyarrow.decimal128(6, 3)),
            pyarrow.field("col_string", pyarrow.string()),
            pyarrow.field("col_numeric_null", pyarrow.decimal128(38, 9)),
        ]
    )
    assert all(batch.schema == schema for batch in batches)
    assert pyarrow.Table.from_batches(batches).to_pylist() == [
        {
            "id": 1,
            "col_numeric": D("1.5"),
            "col_string": None,
            "col_numeric_null": None,
        },
        {
            "id": 2,
            "col_numeric": D("100.125"),
            "col_string": None,
            "col_numeric_null": None,
        },
    ]


def test_record_batches_from_result_pg_jsonb_and_pg_oid():
    """PG_JSONB and PG_OID values arrive and convert like JSON and INT64."""
    fields = [_field("col_jsonb", PG_JSONB), _field("col_oid", PG_OID)]
    rows = [[JsonObject({"a": 1, "b": [1, 2]}), 16384], [None, None]]

    schema, batches = record_batches_from_result(_FakeResult(fields, rows))

    assert schema == pyarrow.schema(
        [
            pyarrow.field("col_jsonb", pyarrow.string()),
            pyarrow.field("col_oid", pyarrow.int64()),
        ]
    )
    assert pyarrow.Table.from_batches(batches).to_pylist() == [
        {"col_jsonb": '{"a":1,"b":[1,2]}', "col_oid": 16384},
        {"col_jsonb": None, "col_oid": None},
    ]


def test_execute_to_pyarrow_batches_pg_numeric():
    """The reader's schema is the decimal type unified across chunks."""
    rows = [D("1.5000000000000000"), D("123.25")]
    database = mock.MagicMock()
    snapshot = database.snapshot.return_value.__enter__.return_value
    snapshot.execute_sql.return_value = _pg_numeric_result(rows)
    fallback_schema = pyarrow.schema([pyarrow.field("fallback", pyarrow.int32())])

    reader = native.execute_to_pyarrow_batches(
        database, "SELECT 1", fallback_schema, chunk_size=1
    )

    assert reader.schema.field("col_numeric").type == pyarrow.decimal128(19, 16)
    assert reader.read_all().column("col_numeric").to_pylist() == [
        D("1.5000000000000000"),
        D("123.2500000000000000"),
    ]


def test_record_batches_from_result_hex_columns():
    """Only named BYTES columns are decoded to lowercase hex strings."""
    digest = hashlib.sha256(b"dvt").digest()
    raw = b"\x01\x02\xab\xcd"
    fields = [
        _field("id", Type(code=TypeCode.INT64)),
        _field("hash__all", Type(code=TypeCode.BYTES)),
        _field("col_bytes", Type(code=TypeCode.BYTES)),
    ]
    rows = [
        [1, base64.b64encode(digest), base64.b64encode(raw)],
        [2, None, None],
    ]

    schema, batches = record_batches_from_result(
        _FakeResult(fields, rows),
        hex_columns={"hash__all", "id"},
    )

    assert schema == pyarrow.schema(
        [
            pyarrow.field("id", pyarrow.int64()),
            pyarrow.field("hash__all", pyarrow.string()),
            pyarrow.field("col_bytes", pyarrow.binary()),
        ]
    )
    assert pyarrow.Table.from_batches(batches).to_pylist() == [
        {"id": 1, "hash__all": digest.hex(), "col_bytes": raw},
        {"id": 2, "hash__all": None, "col_bytes": None},
    ]


def test_execute_to_pyarrow_batches_passes_hex_columns():
    digest = hashlib.sha256(b"row").digest()
    fields = [_field("hash__all", Type(code=TypeCode.BYTES))]
    rows = [[base64.b64encode(digest)]]
    database = mock.MagicMock()
    snapshot = database.snapshot.return_value.__enter__.return_value
    snapshot.execute_sql.return_value = _FakeResult(fields, rows)
    fallback_schema = pyarrow.schema([pyarrow.field("hash__all", pyarrow.binary())])

    reader = native.execute_to_pyarrow_batches(
        database,
        "SELECT sha256(CAST(s AS bytea)) AS hash__all FROM t",
        fallback_schema,
        hex_columns={"hash__all"},
    )

    assert reader.schema == pyarrow.schema(
        [pyarrow.field("hash__all", pyarrow.string())]
    )
    assert reader.read_all().to_pylist() == [{"hash__all": digest.hex()}]
