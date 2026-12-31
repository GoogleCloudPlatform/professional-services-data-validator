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

from unittest import mock

import ibis.expr.datatypes as dt
import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import oracle

from third_party.ibis.ibis_addon import api


def test_db2_type_string_length_string():
    dtype = dt.String()
    raw_data_type = ["VARCHAR", 50]
    assert api.db2_type_string_length(dtype, raw_data_type) == 50


def test_db2_type_string_length_decimal():
    dtype = dt.Decimal(10, 2)
    raw_data_type = ["DECIMAL", None, 10, 2]
    assert api.db2_type_string_length(dtype, raw_data_type) == 10


def test_db2_type_string_length_time():
    dtype = dt.Time()
    assert api.db2_type_string_length(dtype, []) == 8


def test_db2_type_string_length_date():
    dtype = dt.Date()
    assert api.db2_type_string_length(dtype, []) == 10


def test_db2_type_string_length_timestamp():
    dtype = dt.Timestamp()
    assert api.db2_type_string_length(dtype, []) == 19


@pytest.mark.parametrize(
    "dtype, expected",
    [
        (dt.Int64(), 20),
        (dt.Int32(), 11),
        (dt.Int16(), 6),
        (dt.Int8(), 4),
    ],
)
def test_db2_type_string_length_integer(dtype, expected):
    assert api.db2_type_string_length(dtype, []) == expected


def test_db2_type_string_length_other():
    dtype = dt.Float64()
    assert api.db2_type_string_length(dtype, []) is None


@pytest.mark.parametrize(
    "dtype, expected",
    [
        (dt.Int64(), 20),
        (dt.Int32(), 11),
        (dt.Int16(), 6),
        (dt.Int8(), 4),
    ],
)
def test_ibis_integer_string_length(dtype, expected):
    assert api.ibis_integer_string_length(dtype) == expected


def test_ibis_integer_string_length_other():
    dtype = dt.Float64()
    assert api.ibis_integer_string_length(dtype) is None


def test_cache_generator_results():
    class DummyBackend:
        def __init__(self):
            self.execution_count = 0

        @api.cache_generator_results
        def mock_generator(self, db, table, query=None):
            self.execution_count += 1
            yield ("col1", "VARCHAR")
            yield ("col2", "INT")

    backend = DummyBackend()

    # First call: should execute
    res1 = list(backend.mock_generator("db1", "tbl1"))
    assert backend.execution_count == 1
    assert res1 == [("col1", "VARCHAR"), ("col2", "INT")]

    # Second call with same args: should serve from cache
    res2 = list(backend.mock_generator("db1", "tbl1"))
    assert backend.execution_count == 1  # Execution count shouldn't increase
    assert res1 == res2

    # Third call with different args: should execute
    res3 = list(backend.mock_generator("db2", "tbl2"))
    assert backend.execution_count == 2
    assert res3 == [("col1", "VARCHAR"), ("col2", "INT")]


def test_cache_generator_results_long_query():
    class DummyBackend:
        def __init__(self):
            self.execution_count = 0

        @api.cache_generator_results
        def mock_generator(self, db, table, query=None):
            self.execution_count += 1
            yield ("col1", "VARCHAR")

    backend = DummyBackend()

    long_query = "A" * 1024

    # First call: should execute
    res1 = list(backend.mock_generator("db1", "tbl1", query=long_query))
    assert backend.execution_count == 1
    assert res1 == [("col1", "VARCHAR")]

    # Second call with same long string: should serve from cache
    res2 = list(backend.mock_generator("db1", "tbl1", query=long_query))
    assert backend.execution_count == 1
    assert res1 == res2

    # Third call with one character added: should execute (cache miss)
    long_query_modified = long_query + "B"
    res3 = list(backend.mock_generator("db1", "tbl1", query=long_query_modified))
    assert backend.execution_count == 2
    assert res3 == [("col1", "VARCHAR")]


def test_cache_generator_results_mixed_args():
    class DummyBackend:
        def __init__(self):
            self.execution_count = 0

        @api.cache_generator_results
        def mock_generator(self, database=None, table=None, query=None):
            self.execution_count += 1
            yield ("col1", "VARCHAR")

    backend = DummyBackend()

    # First call with positional args
    res1 = list(backend.mock_generator("pso_db", "dvt_table"))
    assert backend.execution_count == 1
    assert res1 == [("col1", "VARCHAR")]

    # Second call with keyword args: should hit cache
    res2 = list(backend.mock_generator(database="pso_db", table="dvt_table"))
    assert backend.execution_count == 1
    assert res1 == res2

    # Third call with kwargs explicitly defining query=None: should hit cache
    res3 = list(
        backend.mock_generator(database="pso_db", table="dvt_table", query=None)
    )
    assert backend.execution_count == 1
    assert res1 == res3


@pytest.mark.parametrize(
    "valid_val",
    [
        "DEFAULT_REPLACEMENT_STRING",
        "default",
        "abc_123",
        "valid-val",
        "",
    ],
)
def test_check_ifnull_default_literal_valid(valid_val: str):
    api.check_ifnull_default_literal(valid_val)


@pytest.mark.parametrize(
    "invalid_val",
    [
        "bad'val",
        "bad val",
        "bad;DROP TABLE x;--",
        "\u02bc",
        "é",
        "ＡＢＣ",
        0,
        None,
    ],
)
def test_check_ifnull_default_literal_invalid(invalid_val):
    with pytest.raises(ValueError, match="contains invalid characters"):
        api.check_ifnull_default_literal(invalid_val)


class _FakeAlchemyBackend:
    """Just enough of an Ibis Alchemy backend for
    dvt_handle_failed_column_type_inference()."""

    def __init__(self, metadata):
        self._metadata_rows = metadata
        self.inspector = mock.Mock()
        self.con = mock.Mock(dialect=oracle.dialect())
        self.compiler = mock.Mock()
        self.compiler.translator_class._quote_column_names = None

    def _metadata(self, quoted_name):
        yield from self._metadata_rows


def test_dvt_handle_failed_column_type_inference_unquoted():
    # Oracle reports the upper case name, SQLAlchemy keeps it in lower case.
    table = sa.Table(
        "TAB1",
        sa.MetaData(),
        sa.Column("id", sa.Integer),
        sa.Column("warranty_span", sa.types.NullType()),
    )
    backend = _FakeAlchemyBackend(
        [("ID", dt.Int64()), ("WARRANTY_SPAN", dt.Interval(unit="s"))]
    )

    table = api.dvt_handle_failed_column_type_inference(
        backend, table, frozenset({"warranty_span"})
    )

    assert [_.name for _ in table.columns] == ["id", "warranty_span"]
    assert not isinstance(table.c["warranty_span"].type, sa.types.NullType)


def test_dvt_handle_failed_column_type_inference_quoted_mixed_case():
    # A quoted mixed case column keeps its exact name in SQLAlchemy and in Oracle.
    table = sa.Table(
        "TAB1",
        sa.MetaData(),
        sa.Column("MetricID", sa.Integer),
        sa.Column("WarrantySpan", sa.types.NullType()),
    )
    backend = _FakeAlchemyBackend(
        [("MetricID", dt.Int64()), ("WarrantySpan", dt.Interval(unit="s"))]
    )

    table = api.dvt_handle_failed_column_type_inference(
        backend, table, frozenset({"WarrantySpan"})
    )

    assert [_.name for _ in table.columns] == ["MetricID", "WarrantySpan"]
    assert not isinstance(table.c["WarrantySpan"].type, sa.types.NullType)
