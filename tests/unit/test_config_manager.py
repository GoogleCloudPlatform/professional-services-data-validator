# Copyright 2020 Google LLC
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

import copy
import pytest
from unittest import mock
import ibis
import ibis.expr.datatypes as dt

from data_validation import consts

SAMPLE_CONFIG = {
    # BigQuery Specific Connection Config
    consts.CONFIG_SOURCE_CONN: {"type": "DNE connection"},
    consts.CONFIG_TARGET_CONN: {"type": "DNE connection"},
    # Validation Type
    consts.CONFIG_TYPE: "Column",
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: "bigquery-public-data.new_york_citibike",
    consts.CONFIG_TABLE_NAME: "citibike_trips",
    consts.CONFIG_GROUPED_COLUMNS: [],
    consts.CONFIG_RESULT_HANDLER: {
        consts.CONFIG_TYPE: "BigQuery",
        consts.PROJECT_ID: "my-project",
        consts.TABLE_ID: "dataset.table_name",
    },
    consts.CONFIG_LABELS: [("name", "test_label")],
    consts.CONFIG_THRESHOLD: 0.0,
    consts.CONFIG_FILTERS: [
        {
            consts.CONFIG_FILTER_SOURCE: "1=1",
            consts.CONFIG_FILTER_TARGET: "1=1",
            "type": "custom",
        }
    ],
}

SAMPLE_ROW_CONFIG = {
    # BigQuery Specific Connection Config
    consts.CONFIG_SOURCE_CONN: {"type": "DNE connection"},
    consts.CONFIG_TARGET_CONN: {"type": "DNE connection"},
    # Validation Type
    consts.CONFIG_TYPE: "Row",
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: "bigquery-public-data.new_york_citibike",
    consts.CONFIG_TABLE_NAME: "citibike_trips",
    consts.CONFIG_GROUPED_COLUMNS: [],
    consts.CONFIG_THRESHOLD: 0.0,
    consts.CONFIG_PRIMARY_KEYS: "id",
    consts.CONFIG_CALCULATED_FIELDS: ["name", "station_id"],
    consts.CONFIG_RUN_ID: "aa000000-0000-0000-0000-000000000001",
}

SAMPLE_ROW_CONFIG_DEP_ALIASES = {
    # BigQuery Specific Connection Config
    consts.CONFIG_SOURCE_CONN: {"type": "DNE connection"},
    consts.CONFIG_TARGET_CONN: {"type": "DNE connection"},
    # Validation Type
    consts.CONFIG_TYPE: "Row",
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: "bigquery-public-data.new_york_citibike",
    consts.CONFIG_TABLE_NAME: "citibike_trips",
    consts.CONFIG_GROUPED_COLUMNS: [],
    consts.CONFIG_THRESHOLD: 0.0,
    consts.CONFIG_PRIMARY_KEYS: [{"source_column": "c", "target_column": "c"}],
}

AGGREGATE_CONFIG_A = {
    consts.CONFIG_SOURCE_COLUMN: "a",
    consts.CONFIG_TARGET_COLUMN: "a",
    consts.CONFIG_FIELD_ALIAS: "sum__a",
    consts.CONFIG_TYPE: "sum",
}

AGGREGATE_CONFIG_B = {
    consts.CONFIG_SOURCE_COLUMN: "b",
    consts.CONFIG_TARGET_COLUMN: "b",
    consts.CONFIG_FIELD_ALIAS: "sum__b",
    consts.CONFIG_TYPE: "sum",
}

AGGREGATE_CONFIG_C = {
    consts.CONFIG_SOURCE_COLUMN: "length__c",
    consts.CONFIG_TARGET_COLUMN: "length__c",
    consts.CONFIG_FIELD_ALIAS: "min__length__c",
    consts.CONFIG_TYPE: "min",
}

AGGREGATE_CONFIG_D = {
    consts.CONFIG_SOURCE_COLUMN: "d",
    consts.CONFIG_TARGET_COLUMN: "d",
    consts.CONFIG_FIELD_ALIAS: "sum__d",
    consts.CONFIG_TYPE: "sum",
}

GROUPED_COLUMN_CONFIG_A = {
    consts.CONFIG_SOURCE_COLUMN: "a",
    consts.CONFIG_TARGET_COLUMN: "a",
    consts.CONFIG_FIELD_ALIAS: "a",
    consts.CONFIG_CAST: None,
}

CUSTOM_QUERY_VALIDATION_CONFIG = {
    # BigQuery Specific Connection Config
    "source_conn": None,
    "target_conn": None,
    # Validation Type
    consts.CONFIG_TYPE: "Custom-query",
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: "bigquery-public-data.new_york_citibike",
    consts.CONFIG_TABLE_NAME: "citibike_trips",
    consts.CONFIG_CALCULATED_FIELDS: [],
    consts.CONFIG_GROUPED_COLUMNS: [],
    consts.CONFIG_FILTERS: [],
    consts.CONFIG_SOURCE_QUERY_FILE: "tests/resources/custom-query.sql",
    consts.CONFIG_TARGET_QUERY_FILE: "tests/resources/custom-query.sql",
}

CUSTOM_QUERY_INLINE_VALIDATION_CONFIG = {
    # BigQuery Specific Connection Config
    "source_conn": None,
    "target_conn": None,
    # Validation Type
    consts.CONFIG_TYPE: "Custom-query",
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: "bigquery-public-data.new_york_citibike",
    consts.CONFIG_TABLE_NAME: "citibike_trips",
    consts.CONFIG_CALCULATED_FIELDS: [],
    consts.CONFIG_GROUPED_COLUMNS: [],
    consts.CONFIG_FILTERS: [],
    consts.CONFIG_SOURCE_QUERY: " SELECT * FROM bigquery-public-data.usa_names.usa_1910_2013; ",
    consts.CONFIG_TARGET_QUERY: " ",
}


class MockIbisClient(object):
    _source_type = "BigQuery"
    name = "bigquery"

    def table(self, table, database=None, schema=None):
        return MockIbisTable()


class MockIbisTable(object):
    def __init__(self):
        self.columns = ["a", "b", "c", "d"]
        self.schema = MockIbisSchema()

    def __getitem__(self, key):
        return MockIbisColumn(key)

    def mutate(self, fields):
        self.columns = self.columns + fields
        return self


class MockIbisSchema(object):
    def __init__(self):
        self.schema = {
            "a": "int64",
            "b": "int64",
            "c": "!string",
            "d": "int64",
            "e": "int64",
        }

    def __call__(self):
        return self.schema


class MockIbisColumn(object):
    def __init__(self, column):
        self.column = column

    def type(self):
        if self.column == "c":
            return MockIbisType("!string")
        else:
            return MockIbisType("int64")


class MockIbisType(object):
    def __init__(self, coltype: str):
        self.coltype = coltype

    def __str__(self):
        if self.coltype == "!string":
            return "!string"
        else:
            return "int64"

    def is_string(self):
        return self.coltype in ["string", "!string"]


@pytest.fixture
def module_under_test():
    from data_validation import config_manager

    return config_manager


def _warnings(caplog):
    """Return captured warning messages regardless of the root logger level."""
    return [_.getMessage() for _ in caplog.records if _.levelname == "WARNING"]


def test_import(module_under_test):
    """Test import cleanly"""
    assert module_under_test is not None


def test_config_property(module_under_test):
    """Test getting config copy."""
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )

    config = config_manager.config
    assert config == config_manager._config


def test_schema_property(module_under_test):
    """Test getting schema."""
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )

    target_schema = config_manager.target_schema
    assert target_schema == "bigquery-public-data.new_york_citibike"


def test_filters_property(module_under_test):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )
    assert config_manager.filters == [
        {"source": "1=1", "target": "1=1", "type": "custom"}
    ]


def test_get_source_connection(module_under_test):
    """Test getting config copy."""
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )
    source_connection = config_manager.get_source_connection()
    assert source_connection == SAMPLE_CONFIG[consts.CONFIG_SOURCE_CONN]


def test_get_target_connection(module_under_test):
    """Test getting config copy."""
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )
    target_connection = config_manager.get_target_connection()
    assert target_connection == SAMPLE_CONFIG[consts.CONFIG_TARGET_CONN]


def test_get_label_property(module_under_test):
    """Test label property."""
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )
    label = config_manager.labels
    assert label == SAMPLE_CONFIG[consts.CONFIG_LABELS]


def test_get_threshold_property(module_under_test):
    """Test threshold property."""
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )
    threshold = config_manager.threshold
    assert threshold == SAMPLE_CONFIG[consts.CONFIG_THRESHOLD]


def test_get_table_info(module_under_test):
    """Test basic handler executes"""
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )

    source_table_spec = "{}.{}".format(
        config_manager.source_schema, config_manager.source_table
    )
    target_table_spec = "{}.{}".format(
        config_manager.target_schema, config_manager.target_table
    )
    expected_table_spec = "{}.{}".format(
        SAMPLE_CONFIG[consts.CONFIG_SCHEMA_NAME],
        SAMPLE_CONFIG[consts.CONFIG_TABLE_NAME],
    )

    assert source_table_spec == expected_table_spec
    assert target_table_spec == expected_table_spec


@mock.patch(
    "data_validation.config_manager.ConfigManager.get_target_ibis_calculated_table",
    new=lambda x: MockIbisTable(),
)
def test_build_column_configs(module_under_test):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )

    column_configs = config_manager.build_column_configs(["a"])
    lazy_column_configs = config_manager.build_column_configs(["a"])
    assert column_configs[0] == GROUPED_COLUMN_CONFIG_A
    assert (
        lazy_column_configs[0][consts.CONFIG_SOURCE_COLUMN]
        == GROUPED_COLUMN_CONFIG_A[consts.CONFIG_SOURCE_COLUMN]
    )


def test_build_config_aggregates(module_under_test):
    config_manager = module_under_test.ConfigManager(
        copy.copy(SAMPLE_CONFIG), MockIbisClient(), MockIbisClient(), verbose=False
    )

    aggregate_configs = config_manager.build_config_column_aggregates(
        "sum", ["a"], False, []
    )
    assert len(aggregate_configs) == 1
    assert aggregate_configs[0] == AGGREGATE_CONFIG_A

    aggregate_configs = config_manager.build_config_column_aggregates(
        "min", ["c"], False, []
    )
    assert aggregate_configs[0] == AGGREGATE_CONFIG_C
    assert len(aggregate_configs) == 1


def test_build_config_aggregates_ec(module_under_test):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )

    aggregate_configs = config_manager.build_config_column_aggregates(
        "sum", ["a", "c"], True, []
    )
    assert len(aggregate_configs) == 2
    assert aggregate_configs[0] == AGGREGATE_CONFIG_B
    assert aggregate_configs[1] == AGGREGATE_CONFIG_D


def test_build_config_aggregates_ec_exception(module_under_test):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )

    with pytest.raises(ValueError) as excinfo:
        config_manager.build_config_column_aggregates("sum", None, True, [])
    assert (
        str(excinfo.value)
        == "Exclude columns flag cannot be present with '*' column aggregation"
    )


def test_build_config_aggregates_no_match(module_under_test):
    config_manager = module_under_test.ConfigManager(
        copy.copy(SAMPLE_CONFIG), MockIbisClient(), MockIbisClient(), verbose=False
    )

    aggregate_configs = config_manager.build_config_column_aggregates(
        "sum", ["a"], False, ["float64"]
    )
    assert not aggregate_configs


@pytest.mark.parametrize(
    "columns,exclude_cols,expected_columns,expected_warnings",
    [
        (
            ["a", "Nope", "nope"],
            False,
            ["a"],
            ["Skipping count on nope as column is not present in source table"],
        ),
        (["A", "b"], False, ["a", "b"], []),
        (None, False, ["a", "b", "c", "d"], []),
        (["a", "nope"], True, ["b", "c", "d"], []),
    ],
)
def test_build_config_aggregates_missing_column_warning(
    module_under_test,
    caplog,
    columns,
    exclude_cols,
    expected_columns,
    expected_warnings,
):
    """Requested columns that do not exist are skipped with a warning."""
    config_manager = module_under_test.ConfigManager(
        copy.copy(SAMPLE_CONFIG), MockIbisClient(), MockIbisClient(), verbose=False
    )
    aggregate_configs = config_manager.build_config_column_aggregates(
        "count", columns, exclude_cols, None
    )
    assert [
        _[consts.CONFIG_SOURCE_COLUMN] for _ in aggregate_configs
    ] == expected_columns
    assert _warnings(caplog) == expected_warnings


def test_build_config_aggregates_float32_cast_to_float64(module_under_test):
    """sum/avg/std on float32 (either side) are cast to float64 first, min/max are not."""
    config_manager = module_under_test.ConfigManager(
        copy.deepcopy(SAMPLE_CONFIG), MockIbisClient(), MockIbisClient(), verbose=False
    )
    source = ibis.table([("f32", "float32"), ("f64", "float64")], name="s")
    target = ibis.table([("f32", "float64"), ("f64", "float32")], name="t")
    with mock.patch.object(
        config_manager, "get_source_ibis_table", return_value=source
    ), mock.patch.object(config_manager, "get_target_ibis_table", return_value=target):
        for agg_type in ("sum", "avg", "std"):
            aggregate_configs = config_manager.build_config_column_aggregates(
                agg_type, ["f32", "f64"], False, []
            )
            assert [_[consts.CONFIG_SOURCE_COLUMN] for _ in aggregate_configs] == [
                "cast_float64__f32",
                "cast_float64__f64",
            ]
        for agg_type in ("min", "max"):
            aggregate_configs = config_manager.build_config_column_aggregates(
                agg_type, ["f32", "f64"], False, []
            )
            assert [_[consts.CONFIG_SOURCE_COLUMN] for _ in aggregate_configs] == [
                "f32",
                "f64",
            ]
    calculated_fields = config_manager.calculated_fields
    assert [
        (_[consts.CONFIG_FIELD_ALIAS], _[consts.CONFIG_DEFAULT_CAST])
        for _ in calculated_fields
    ] == [("cast_float64__f32", "float64"), ("cast_float64__f64", "float64")]


def test_build_config_count_aggregate(module_under_test):
    config_manager = module_under_test.ConfigManager(
        copy.copy(SAMPLE_CONFIG), MockIbisClient(), MockIbisClient(), verbose=False
    )

    agg = config_manager.build_config_count_aggregate()
    assert agg[consts.CONFIG_SOURCE_COLUMN] is None
    assert agg[consts.CONFIG_TARGET_COLUMN] is None
    assert agg[consts.CONFIG_FIELD_ALIAS] == "count"
    assert agg[consts.CONFIG_TYPE] == "count"


def test_get_yaml_validation_block(module_under_test):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )
    yaml_config = config_manager.get_yaml_validation_block()
    expected_validation_keys = [
        consts.CONFIG_TYPE,
        consts.CONFIG_SCHEMA_NAME,
        consts.CONFIG_TABLE_NAME,
        consts.CONFIG_GROUPED_COLUMNS,
        consts.CONFIG_LABELS,
        consts.CONFIG_THRESHOLD,
        consts.CONFIG_FILTERS,
    ]
    assert yaml_config[consts.CONFIG_TYPE] == SAMPLE_CONFIG[consts.CONFIG_TYPE]
    assert list(yaml_config.keys()) == expected_validation_keys


@mock.patch("data_validation.clients.get_google_bigquery_client")
def test_get_result_handler(mock_get_client, module_under_test):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )
    handler = config_manager.get_result_handler()

    assert handler._table_id == "dataset.table_name"


def test_get_primary_keys_list(module_under_test):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )
    config_manager._config[consts.CONFIG_PRIMARY_KEYS] = [
        {
            consts.CONFIG_FIELD_ALIAS: "id",
            consts.CONFIG_SOURCE_COLUMN: "id",
            consts.CONFIG_TARGET_COLUMN: "id",
            consts.CONFIG_CAST: None,
        },
        {
            consts.CONFIG_FIELD_ALIAS: "sample_id",
            consts.CONFIG_SOURCE_COLUMN: "sample_id",
            consts.CONFIG_TARGET_COLUMN: "sample_id",
            consts.CONFIG_CAST: None,
        },
    ]
    res = config_manager.get_primary_keys_list()
    assert res == ["id", "sample_id"]


def test_custom_query_get_query_from_file(module_under_test):
    """Test we can construct ConfigManager for custom-query."""
    _ = module_under_test.ConfigManager(
        CUSTOM_QUERY_VALIDATION_CONFIG,
        MockIbisClient(),
        MockIbisClient(),
        verbose=False,
    )


def test_custom_query_get_query_from_inline(module_under_test):
    """Test we can construct ConfigManager for custom-query."""
    _ = module_under_test.ConfigManager(
        CUSTOM_QUERY_INLINE_VALIDATION_CONFIG,
        MockIbisClient(),
        MockIbisClient(),
        verbose=False,
    )


def test__get_comparison_max_col_length(module_under_test):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )
    max_identifier_length = config_manager._get_comparison_max_col_length()
    assert isinstance(max_identifier_length, int)
    short_itentifier = "id"
    too_long_itentifier = "a_long_column_name".ljust(max_identifier_length + 1, "_")
    nearly_too_long_itentifier = "another_long_column_name".ljust(
        max_identifier_length - 1, "_"
    )
    assert len(short_itentifier) < max_identifier_length
    assert len(too_long_itentifier) > max_identifier_length
    assert len(nearly_too_long_itentifier) < max_identifier_length
    new_identifier = config_manager._prefix_calc_col_name(
        short_itentifier, "prefix", 900
    )
    assert (
        len(short_itentifier) <= max_identifier_length
    ), f"Column name is too long: {new_identifier}"
    assert (
        "900" not in new_identifier
    ), f"Column name should NOT contain ID 900: {new_identifier}"
    new_identifier = config_manager._prefix_calc_col_name(
        too_long_itentifier, "prefix", 901
    )
    assert (
        len(new_identifier) <= max_identifier_length
    ), f"Column name is too long: {new_identifier}"
    assert (
        "901" in new_identifier
    ), f"Column name should contain ID 901: {new_identifier}"
    new_identifier = config_manager._prefix_calc_col_name(
        nearly_too_long_itentifier, "prefix", 902
    )
    assert (
        len(new_identifier) <= max_identifier_length
    ), f"Column name is too long: {new_identifier}"
    assert (
        "902" in new_identifier
    ), f"Column name should contain ID 902: {new_identifier}"


@pytest.mark.parametrize(
    "source_type,target_type,expected_cast",
    [
        # Decimals are not cast to string, regardless of precision.
        (dt.Decimal(10, 2), dt.Decimal(10, 2), None),
        (dt.Decimal(20, 0), dt.Decimal(20, 0), None),
        (dt.Decimal(38, 10), dt.Decimal(38, 10), None),
        (dt.Decimal(38, 0), dt.Decimal(76, 38), None),
        (dt.Decimal(None, None), dt.Decimal(38, 0), None),
        (dt.Decimal(20, 0), dt.Int64(), None),
        # Other non-binary key types are not cast.
        (dt.Int64(), dt.Int64(), None),
        (dt.String(), dt.String(), None),
        # Binary on either side is cast to string.
        (dt.Binary(), dt.Binary(), "string"),
        (dt.Binary(), dt.String(), "string"),
        (dt.String(), dt.Binary(), "string"),
        # UUID on either side takes precedence over binary.
        (dt.UUID(), dt.Binary(), consts.CONFIG_CAST_UUID_STRING),
        (dt.Binary(), dt.UUID(), consts.CONFIG_CAST_UUID_STRING),
        (dt.String(), dt.UUID(), consts.CONFIG_CAST_UUID_STRING),
    ],
)
def test__key_column_needs_casting_to_string(
    module_under_test, source_type, target_type, expected_cast
):
    """Verify only binary and UUID key columns require a string cast."""
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )
    assert (
        config_manager._key_column_needs_casting_to_string(source_type, target_type)
        == expected_cast
    )


def test_build_dependent_aliases(module_under_test):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_ROW_CONFIG_DEP_ALIASES, MockIbisClient(), MockIbisClient(), verbose=False
    )

    # Hash includes col a
    dependent_aliases = config_manager.build_dependent_aliases("hash", ["a"])
    concat_config = dependent_aliases[-2]
    assert concat_config["source_reference"] == [
        "rstrip__ifnull__cast__a",
    ]


def test_build_dependent_aliases_missing_column_warning(module_under_test, caplog):
    """Requested columns that do not exist are ignored with a warning."""
    config_manager = module_under_test.ConfigManager(
        SAMPLE_ROW_CONFIG_DEP_ALIASES, MockIbisClient(), MockIbisClient(), verbose=False
    )

    expected_aliases = config_manager.build_dependent_aliases("hash", ["A"])
    config_manager.build_dependent_aliases("hash", None)
    assert _warnings(caplog) == []

    dependent_aliases = config_manager.build_dependent_aliases("hash", ["a", "nope"])
    assert dependent_aliases == expected_aliases
    assert _warnings(caplog) == [
        "Requested column nope is not present in source table",
        "Requested column nope is not present in target table",
    ]


def test_get_correct_run_id(module_under_test):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_ROW_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )
    assert config_manager.run_id == SAMPLE_ROW_CONFIG[consts.CONFIG_RUN_ID]


def test_get_none_run_id(module_under_test):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )
    assert config_manager.run_id is None


def _config_manager_for_tables(module_under_test, source, target):
    config_manager = module_under_test.ConfigManager(
        copy.deepcopy(SAMPLE_CONFIG), MockIbisClient(), MockIbisClient(), verbose=False
    )
    config_manager.get_source_ibis_calculated_table = lambda: source
    config_manager.get_target_ibis_calculated_table = lambda: target
    return config_manager


@pytest.mark.parametrize(
    "source_column,target_column,expected_cast",
    [
        (("flag", "int64"), ("flag", "boolean"), "bool"),
        (("Flag", "int64"), ("Flag", "boolean"), "bool"),
        (("flag", "string"), ("FLAG", "boolean"), "bool"),
        (("FLAG", "uuid"), ("flag", "string"), consts.CONFIG_CAST_UUID_STRING),
        (("Flag", "int64"), ("Flag", "string"), None),
    ],
)
def test_build_config_comparison_fields_cast(
    module_under_test, source_column, target_column, expected_cast
):
    """The cast for BOOLEAN and UUID columns must not depend on the column name case."""
    config_manager = _config_manager_for_tables(
        module_under_test,
        ibis.table([source_column], name="s"),
        ibis.table([target_column], name="t"),
    )
    assert config_manager.build_config_comparison_fields(["flag"]) == [
        {
            consts.CONFIG_SOURCE_COLUMN: source_column[0],
            consts.CONFIG_TARGET_COLUMN: target_column[0],
            consts.CONFIG_FIELD_ALIAS: "flag",
            consts.CONFIG_CAST: expected_cast,
        }
    ]


def test_add_rstrip_to_comp_fields_mixed_case(module_under_test):
    """A BOOLEAN hiding in a string must not get an rstrip when its name is mixed case."""
    config_manager = _config_manager_for_tables(
        module_under_test,
        ibis.table([("Flag", "string"), ("Name", "string")], name="s"),
        ibis.table([("Flag", "boolean"), ("Name", "string")], name="t"),
    )
    assert config_manager.add_rstrip_to_comp_fields(["flag", "name"]) == [
        "flag",
        "rstrip__name",
    ]


@mock.patch(
    "data_validation.config_manager.ConfigManager.get_source_ibis_calculated_table",
    new=lambda x: MockIbisTable(),
)
def test_build_comp_fields(module_under_test, caplog):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )

    comparison_fields = config_manager.build_comp_fields(
        ["a", "c", "e"],
        False,
    )
    # Column "e" does not exists and therefore should not be in the list, even though
    # it was requested.
    assert comparison_fields == {"a": "a", "c": "c"}
    assert _warnings(caplog) == ["Requested column e is not present in source table"]


@mock.patch(
    "data_validation.config_manager.ConfigManager.get_source_ibis_calculated_table",
    new=lambda x: MockIbisTable(),
)
def test_build_comp_fields_exclude_columns(module_under_test, caplog):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )

    comparison_fields = config_manager.build_comp_fields(
        ["a", "e"],
        True,
    )
    # Column "a" was excluded and therefore should not be in the list.
    assert comparison_fields == {"b": "b", "c": "c", "d": "d"}
    assert _warnings(caplog) == []


@pytest.mark.parametrize(
    ("source_type,target_type,expected_result"),
    (
        ("uuid", "x", True),
        ("x", "uuid", True),
        ("!uuid", "x", True),
        ("x", "y", False),
    ),
)
def test_config_manager_is_uuid(
    module_under_test, source_type, target_type, expected_result
):
    config_manager = module_under_test.ConfigManager(
        copy.copy(SAMPLE_CONFIG), MockIbisClient(), MockIbisClient(), verbose=False
    )

    assert config_manager._is_uuid(source_type, target_type) == expected_result


@pytest.mark.parametrize(
    ("source_type,target_type,expected_calc,expected_cast"),
    (
        ("uuid", "string", consts.CONFIG_CAST, consts.CONFIG_CAST_UUID_STRING),
        # UUID stored as a string in the source but a UUID type in the target (issue-1881).
        ("string", "uuid", consts.CONFIG_CAST, consts.CONFIG_CAST_UUID_STRING),
        ("!string", "!uuid", consts.CONFIG_CAST, consts.CONFIG_CAST_UUID_STRING),
        ("binary", "uuid", consts.CONFIG_CAST, consts.CONFIG_CAST_UUID_STRING),
        ("string", "string", consts.CALC_FIELD_LENGTH, None),
    ),
)
def test_append_pre_agg_calc_field_uuid(
    module_under_test, source_type, target_type, expected_calc, expected_cast
):
    """A UUID on either side is cast to a UUID string rather than measured by length."""
    config_manager = module_under_test.ConfigManager(
        copy.deepcopy(SAMPLE_CONFIG), MockIbisClient(), MockIbisClient(), verbose=False
    )

    config_manager.append_pre_agg_calc_field(
        "col_a", "col_a", "min", source_type, target_type, 0
    )

    calc_fields = config_manager.config[consts.CONFIG_CALCULATED_FIELDS]
    assert [_[consts.CONFIG_TYPE] for _ in calc_fields] == [expected_calc]
    assert calc_fields[0].get(consts.CONFIG_DEFAULT_CAST) == expected_cast


@pytest.mark.parametrize(
    "source_type,target_type,expected_format",
    [
        ("date", "date", "%Y-%m-%d"),
        ("date", "timestamp", "%Y-%m-%d"),
        ("timestamp", "timestamp", "%Y-%m-%d %H:%M:%S"),
    ],
)
def test_apply_base_cast_overrides_temporal(
    module_under_test, source_type, target_type, expected_format
):
    """Date and timestamp casts are replaced with a supported custom strftime expression."""
    config_manager = module_under_test.ConfigManager(
        copy.deepcopy(SAMPLE_CONFIG), MockIbisClient(), MockIbisClient(), verbose=False
    )
    source_table = ibis.table({"col_a": source_type}, name="source")
    target_table = ibis.table({"col_a": target_type}, name="target")

    col_config = config_manager._apply_base_cast_overrides(
        "col_a",
        "col_a",
        {"calc_type": consts.CALC_FIELD_CAST},
        source_table,
        target_table,
    )

    assert col_config == {
        "calc_type": consts.CONFIG_CUSTOM,
        "calc_params": {
            consts.CONFIG_CUSTOM_IBIS_EXPR: "ibis.expr.types.TimestampValue.strftime",
            consts.CONFIG_CUSTOM_PARAMS: [
                {consts.CONFIG_CUSTOM_PARAM_FORMAT_STR: expected_format}
            ],
        },
    }


@pytest.mark.parametrize(
    "source_name,target_name,check_client,expect_source_called,expect_target_called,expected_result",
    [
        ("bigquery", "postgres", "mssql", False, False, False),
        ("mssql", "bigquery", "mssql", True, False, True),
        ("bigquery", "mssql", "mssql", False, True, True),
        ("mssql", "mssql", "mssql", True, True, False),
    ],
)
def test_is_raw_data_type_short_circuits_by_client_name(
    module_under_test,
    source_name,
    target_name,
    check_client,
    expect_source_called,
    expect_target_called,
    expected_result,
):
    """Ensure _is_raw_data_type only queries raw column metadata when the client name matches."""
    source_client = MockIbisClient()
    source_client.name = source_name
    target_client = MockIbisClient()
    target_client.name = target_name

    config_manager = module_under_test.ConfigManager(
        copy.copy(SAMPLE_CONFIG), source_client, target_client, verbose=False
    )
    raw_types = {"col_a": ("image", None, None, None, None, None)}
    with mock.patch.object(
        config_manager,
        "get_source_raw_data_types",
        return_value=raw_types if expected_result else {},
    ) as mock_src_raw, mock.patch.object(
        config_manager,
        "get_target_raw_data_types",
        return_value=raw_types if expected_result else {},
    ) as mock_tgt_raw:
        res = config_manager._is_raw_data_type(
            check_client, "col_a", "col_a", ["image"]
        )
        assert res == expected_result
        assert mock_src_raw.called == expect_source_called
        assert mock_tgt_raw.called == expect_target_called


def test_build_config_aggregates_uses_cached_base_ibis_tables(module_under_test):
    """Ensure build_config_column_aggregates reuses cached base Ibis tables without compiling calculated tables."""
    config_manager = module_under_test.ConfigManager(
        copy.copy(SAMPLE_CONFIG), MockIbisClient(), MockIbisClient(), verbose=False
    )
    with mock.patch.object(
        config_manager, "get_source_ibis_calculated_table"
    ) as mock_src_calc, mock.patch.object(
        config_manager, "get_target_ibis_calculated_table"
    ) as mock_tgt_calc, mock.patch(
        "data_validation.clients.get_ibis_table",
        side_effect=lambda *args, **kwargs: MockIbisTable(),
    ) as mock_get_table:
        config_manager.build_config_column_aggregates("count", None, False, None)
        config_manager.build_config_column_aggregates("sum", ["a"], False, [])
        config_manager.build_config_column_aggregates("min", ["c"], False, [])
        config_manager.build_config_column_aggregates("max", ["c"], False, [])

        assert not mock_src_calc.called
        assert not mock_tgt_calc.called
        # Once for source, once for target across all 4 aggregate calls
        assert mock_get_table.call_count == 2


def test_build_config_aggregates_custom_query_uses_cached_query_tables(
    module_under_test,
):
    """Ensure build_config_column_aggregates reuses cached query Ibis tables for custom-query validations."""
    config = copy.copy(CUSTOM_QUERY_INLINE_VALIDATION_CONFIG)
    config[consts.CONFIG_SOURCE_QUERY] = "SELECT a, b, c, d FROM tbl"
    config[consts.CONFIG_TARGET_QUERY] = "SELECT a, b, c, d FROM tbl"
    config_manager = module_under_test.ConfigManager(
        config, MockIbisClient(), MockIbisClient(), verbose=False
    )
    with mock.patch(
        "data_validation.clients.get_ibis_query",
        side_effect=lambda *args, **kwargs: MockIbisTable(),
    ) as mock_get_query:
        agg_sum = config_manager.build_config_column_aggregates("sum", ["a"], False, [])
        agg_min = config_manager.build_config_column_aggregates("min", ["c"], False, [])

        assert len(agg_sum) == 1
        assert agg_sum[0] == AGGREGATE_CONFIG_A
        assert len(agg_min) == 1
        assert agg_min[0] == AGGREGATE_CONFIG_C
        # Once for source query, once for target query across both calls
        assert mock_get_query.call_count == 2


@mock.patch("data_validation.state_manager.StateManager")
def test_config_manager_lazy_state_manager(mock_state_manager, module_under_test):
    """Verify ConfigManager does not instantiate StateManager when clients are provided,
    and lazily instantiates it only when resolving connection names."""
    config = {
        consts.CONFIG_TYPE: consts.COLUMN_VALIDATION,
        consts.CONFIG_SOURCE_CONN_NAME: "src_conn",
        consts.CONFIG_TARGET_CONN_NAME: "tgt_conn",
    }
    mgr = module_under_test.ConfigManager(
        config,
        source_client=MockIbisClient(),
        target_client=MockIbisClient(),
    )

    # StateManager should not be instantiated during __init__ when clients are supplied
    mock_state_manager.assert_not_called()

    # Accessing get_source_connection() and get_target_connection() lazily initializes one StateManager
    mgr.get_source_connection()
    mgr.get_target_connection()
    assert mock_state_manager.call_count == 1


@pytest.mark.parametrize(
    "source_client_name,target_client_name,num_pks,requested_batch_size,expected_batch_size",
    [
        ("mssql", "bigquery", 1, 5000, 2000),
        ("bigquery", "mssql", 2, 5000, 1000),
        ("mssql", "bigquery", 3, 3000, 666),
        ("mssql", "bigquery", 4, 1000, 500),
        ("mssql", "bigquery", 1, 2000, 2000),
        ("mssql", "bigquery", 1, 2001, 2000),
        ("mssql", "bigquery", 1, 500, 500),
        ("mssql", "bigquery", 0, 5000, 2000),
        ("postgres", "bigquery", 1, 5000, 5000),
        ("bigquery", "postgres", 2, 5000, 5000),
    ],
)
def test_check_mssql_random_row_batch_size(
    module_under_test,
    source_client_name,
    target_client_name,
    num_pks,
    requested_batch_size,
    expected_batch_size,
):
    """Verify helper check_mssql_random_row_batch_size caps batch size appropriately."""
    pks = [
        {"source_column": f"col_{i}", "target_column": f"col_{i}"}
        for i in range(num_pks)
    ]
    result = module_under_test.check_mssql_random_row_batch_size(
        requested_batch_size,
        pks,
        source_client_name=source_client_name,
        target_client_name=target_client_name,
    )
    assert result == expected_batch_size


def test_config_manager_random_row_batch_size_mutates_config(module_under_test):
    """Verify random_row_batch_size mutates config arg so result handlers reflect change."""
    source_client = mock.MagicMock()
    source_client.name = "mssql"
    target_client = mock.MagicMock()
    target_client.name = "bigquery"

    config = {
        consts.CONFIG_TYPE: consts.ROW_VALIDATION,
        consts.CONFIG_USE_RANDOM_ROWS: True,
        consts.CONFIG_RANDOM_ROW_BATCH_SIZE: 3000,
        consts.CONFIG_PRIMARY_KEYS: [{"source_column": "id", "target_column": "id"}],
    }

    mgr = module_under_test.ConfigManager(
        config,
        source_client=source_client,
        target_client=target_client,
    )

    assert mgr.random_row_batch_size() == 2000
    # Verifying the underlying config was mutated as requested by maintainer
    assert mgr._config[consts.CONFIG_RANDOM_ROW_BATCH_SIZE] == 2000
    # Result handler pulls from get_random_row_batch_size()
    assert mgr.get_random_row_batch_size() == 2000


def test_config_manager_random_row_batch_size_when_random_rows_disabled(
    module_under_test,
):
    """Verify random_row_batch_size does not cap or mutate when use_random_rows is False."""
    source_client = mock.MagicMock()
    source_client.name = "mssql"
    target_client = mock.MagicMock()
    target_client.name = "bigquery"

    config = {
        consts.CONFIG_TYPE: consts.ROW_VALIDATION,
        consts.CONFIG_USE_RANDOM_ROWS: False,
        consts.CONFIG_RANDOM_ROW_BATCH_SIZE: 5000,
        consts.CONFIG_PRIMARY_KEYS: [{"source_column": "id", "target_column": "id"}],
    }

    mgr = module_under_test.ConfigManager(
        config,
        source_client=source_client,
        target_client=target_client,
    )

    assert mgr.random_row_batch_size() == 5000
    assert mgr._config[consts.CONFIG_RANDOM_ROW_BATCH_SIZE] == 5000
    assert mgr.get_random_row_batch_size() is None


@pytest.mark.parametrize(
    "source_pks,target_pks,expected",
    [
        (["b"], ["c"], ["b"]),
        (None, ["a", "C"], ["a", "C"]),
        (None, None, []),
        # Target-only key columns, e.g. the rowid added by GCP DMS (issue 1663).
        (None, ["rowid"], []),
        (None, ["a", "rowid"], []),
    ],
)
def test_auto_list_primary_keys(module_under_test, source_pks, target_pks, expected):
    source_client, target_client = MockIbisClient(), MockIbisClient()
    source_client.list_primary_key_columns = mock.Mock(return_value=source_pks)
    target_client.list_primary_key_columns = mock.Mock(return_value=target_pks)
    config_manager = module_under_test.ConfigManager(
        SAMPLE_ROW_CONFIG, source_client, target_client, verbose=False
    )
    assert config_manager.auto_list_primary_keys() == expected


def test_append_allow_list_missing_file(module_under_test):
    config_manager = module_under_test.ConfigManager(
        SAMPLE_ROW_CONFIG, MockIbisClient(), MockIbisClient(), verbose=False
    )
    with mock.patch.object(
        module_under_test.gcs_helper, "read_file", side_effect=FileNotFoundError
    ):
        with pytest.raises(ValueError, match="allow-list-file: missing.yaml"):
            config_manager.append_allow_list(None, "missing.yaml")
