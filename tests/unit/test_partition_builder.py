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

import argparse
import json
import math
import os
import random
import shutil
from datetime import date, datetime, timedelta
from decimal import Decimal, localcontext
from types import SimpleNamespace
from unittest import mock

import ibis
import ibis.expr.datatypes as dt
import pandas
import pyarrow as pa
import pytest
import sqlalchemy as sa
import yaml
from ibis.expr import operations as ops
from sqlalchemy.dialects import oracle

from data_validation import cli_tools, consts, exceptions, partition_builder
from data_validation.config_manager import ConfigManager
from data_validation.partition_builder import PartitionBuilder
from data_validation.query_builder.partition_row_builder import PartitionRowBuilder
from data_validation.query_builder.query_builder import FilterField, QueryBuilder
from tests.system.data_sources import common_functions
from third_party.ibis.ibis_addon import operations
from third_party.ibis.ibis_bigquery import Backend as BigQueryBackend
from third_party.ibis.ibis_pyarrow.execution import _align_table_preserving_precision

SOURCE_TABLE_FILE_PATH = "source_table_data.json"
TARGET_TABLE_FILE_PATH = "target_table_data.json"


STRING_CONSTANT = "constant"
RANDOM_STRINGS = ["a", "b", "c", "d"]

SOURCE_CONN_CONFIG = {
    consts.SOURCE_TYPE: consts.SOURCE_TYPE_FILESYSTEM,
    "table_name": "my_table",
    "file_path": SOURCE_TABLE_FILE_PATH,
    "file_type": "json",
}

TARGET_CONN_CONFIG = {
    consts.SOURCE_TYPE: consts.SOURCE_TYPE_FILESYSTEM,
    "table_name": "my_table",
    "file_path": TARGET_TABLE_FILE_PATH,
    "file_type": "json",
}

TEST_CONN = "{'source_type':'Example'}"
PARTITION_NUM = 9
ROWS_PER_PARTITION = 4
PARTS_PER_FILE = 5
PARTITIONS_DIR = "test_partitions_dir"
SOURCE_QUERY = (
    "select * from `bigquery-public-data.new_york_citibike.citibike_stations`"
)
TARGET_QUERY_FILE = "target_query.sql"

TABLE_PART_ARGS = [
    "generate-table-partitions",
    "-sc",
    TEST_CONN,
    "-tc",
    TEST_CONN,
    "-tbls",
    "test_table",
    "--primary-keys",
    "id",
    "--hash",
    "*",
    "--filter-status",
    "fail",
    "--filters",
    "station_id>3000",
    "-cdir",
    PARTITIONS_DIR,
    "--partition-num",
    f"{PARTITION_NUM}",
    "--parts-per-file",
    f"{PARTS_PER_FILE}",
]

# partition_key is not passed
QUERY_PART_ARGS = [
    "generate-table-partitions",
    "-sc",
    TEST_CONN,
    "-tc",
    TEST_CONN,
    "-sq",
    SOURCE_QUERY,
    "-tqf",
    TARGET_QUERY_FILE,
    "--primary-keys",
    "region_id,station_id",
    "--hash",
    "*",
    "--filter-status",
    "fail",
    "-cdir",
    PARTITIONS_DIR,
    "--partition-num",
    f"{PARTITION_NUM}",
    "--parts-per-file",
    f"{PARTS_PER_FILE}",
    "--labels",
    "name=test_run",
]

PARTITION_FILTERS_LIST = [
    "id >= 0 and id < 99",
    "id >= 100 and id < 199",
    "id >= 200 and id < 299",
    "id >= 300 and id < 399",
    "id >= 400 and id < 499",
    "id >= 500 and id < 599",
    "id >= 600 and id < 699",
    "id >= 700 and id < 799",
    "id >= 800 and id < 899",
]

YAML_CONFIGS_LIST = [
    {
        "target_folder_name": "test_table",
        "yaml_files": [
            {
                "target_file_name": "0000.yaml",
                "yaml_config": {
                    "source": "{'source_type':'Example'}",
                    "target": "{'source_type':'Example'}",
                    "result_handler": {},
                    "validations": [
                        {
                            "type": "Row",
                            "schema_name": None,
                            "table_name": "test_table",
                            "target_schema_name": None,
                            "target_table_name": "test_table",
                            "source_query": None,
                            "primary_keys": [
                                {
                                    "field_alias": "id",
                                    "source_column": "id",
                                    "target_column": "id",
                                    "cast": None,
                                }
                            ],
                            "comparison_fields": [
                                {
                                    "field_alias": "int_value",
                                    "source_column": "int_value",
                                    "target_column": "int_value",
                                    "cast": None,
                                },
                                {
                                    "field_alias": "text_value",
                                    "source_column": "text_value",
                                    "target_column": "text_value",
                                    "cast": None,
                                },
                            ],
                            "format": consts.FORMAT_TYPE_TABLE,
                            "filter_status": None,
                            "filters": [
                                {
                                    "type": "custom",
                                    "source": "id >= 0 and id < 99",
                                    "target": "id >= 0 and id < 99",
                                }
                            ],
                        },
                        {
                            "type": "Row",
                            "schema_name": None,
                            "table_name": "test_table",
                            "target_schema_name": None,
                            "target_table_name": "test_table",
                            "source_query": None,
                            "primary_keys": [
                                {
                                    "field_alias": "id",
                                    "source_column": "id",
                                    "target_column": "id",
                                    "cast": None,
                                }
                            ],
                            "comparison_fields": [
                                {
                                    "field_alias": "int_value",
                                    "source_column": "int_value",
                                    "target_column": "int_value",
                                    "cast": None,
                                },
                                {
                                    "field_alias": "text_value",
                                    "source_column": "text_value",
                                    "target_column": "text_value",
                                    "cast": None,
                                },
                            ],
                            "format": consts.FORMAT_TYPE_TABLE,
                            "filter_status": None,
                            "filters": [
                                {
                                    "type": "custom",
                                    "source": "id >= 100 and id < 199",
                                    "target": "id >= 100 and id < 199",
                                }
                            ],
                        },
                        {
                            "type": "Row",
                            "schema_name": None,
                            "table_name": "test_table",
                            "target_schema_name": None,
                            "target_table_name": "test_table",
                            "source_query": None,
                            "primary_keys": [
                                {
                                    "field_alias": "id",
                                    "source_column": "id",
                                    "target_column": "id",
                                    "cast": None,
                                }
                            ],
                            "comparison_fields": [
                                {
                                    "field_alias": "int_value",
                                    "source_column": "int_value",
                                    "target_column": "int_value",
                                    "cast": None,
                                },
                                {
                                    "field_alias": "text_value",
                                    "source_column": "text_value",
                                    "target_column": "text_value",
                                    "cast": None,
                                },
                            ],
                            "format": consts.FORMAT_TYPE_TABLE,
                            "filter_status": None,
                            "filters": [
                                {
                                    "type": "custom",
                                    "source": "id >= 200 and id < 299",
                                    "target": "id >= 200 and id < 299",
                                }
                            ],
                        },
                        {
                            "type": "Row",
                            "schema_name": None,
                            "table_name": "test_table",
                            "target_schema_name": None,
                            "target_table_name": "test_table",
                            "source_query": None,
                            "primary_keys": [
                                {
                                    "field_alias": "id",
                                    "source_column": "id",
                                    "target_column": "id",
                                    "cast": None,
                                }
                            ],
                            "comparison_fields": [
                                {
                                    "field_alias": "int_value",
                                    "source_column": "int_value",
                                    "target_column": "int_value",
                                    "cast": None,
                                },
                                {
                                    "field_alias": "text_value",
                                    "source_column": "text_value",
                                    "target_column": "text_value",
                                    "cast": None,
                                },
                            ],
                            "format": consts.FORMAT_TYPE_TABLE,
                            "filter_status": None,
                            "filters": [
                                {
                                    "type": "custom",
                                    "source": "id >= 300 and id < 399",
                                    "target": "id >= 300 and id < 399",
                                }
                            ],
                        },
                        {
                            "type": "Row",
                            "schema_name": None,
                            "table_name": "test_table",
                            "target_schema_name": None,
                            "target_table_name": "test_table",
                            "source_query": None,
                            "primary_keys": [
                                {
                                    "field_alias": "id",
                                    "source_column": "id",
                                    "target_column": "id",
                                    "cast": None,
                                }
                            ],
                            "comparison_fields": [
                                {
                                    "field_alias": "int_value",
                                    "source_column": "int_value",
                                    "target_column": "int_value",
                                    "cast": None,
                                },
                                {
                                    "field_alias": "text_value",
                                    "source_column": "text_value",
                                    "target_column": "text_value",
                                    "cast": None,
                                },
                            ],
                            "format": consts.FORMAT_TYPE_TABLE,
                            "filter_status": None,
                            "filters": [
                                {
                                    "type": "custom",
                                    "source": "id >= 400 and id < 499",
                                    "target": "id >= 400 and id < 499",
                                }
                            ],
                        },
                    ],
                },
            },
            {
                "target_file_name": "0001.yaml",
                "yaml_config": {
                    "source": "{'source_type':'Example'}",
                    "target": "{'source_type':'Example'}",
                    "result_handler": {},
                    "validations": [
                        {
                            "type": "Row",
                            "schema_name": None,
                            "table_name": "test_table",
                            "target_schema_name": None,
                            "target_table_name": "test_table",
                            "source_query": None,
                            "primary_keys": [
                                {
                                    "field_alias": "id",
                                    "source_column": "id",
                                    "target_column": "id",
                                    "cast": None,
                                }
                            ],
                            "comparison_fields": [
                                {
                                    "field_alias": "int_value",
                                    "source_column": "int_value",
                                    "target_column": "int_value",
                                    "cast": None,
                                },
                                {
                                    "field_alias": "text_value",
                                    "source_column": "text_value",
                                    "target_column": "text_value",
                                    "cast": None,
                                },
                            ],
                            "format": consts.FORMAT_TYPE_TABLE,
                            "filter_status": None,
                            "filters": [
                                {
                                    "type": "custom",
                                    "source": "id >= 500 and id < 599",
                                    "target": "id >= 500 and id < 599",
                                }
                            ],
                        },
                        {
                            "type": "Row",
                            "schema_name": None,
                            "table_name": "test_table",
                            "target_schema_name": None,
                            "target_table_name": "test_table",
                            "source_query": None,
                            "primary_keys": [
                                {
                                    "field_alias": "id",
                                    "source_column": "id",
                                    "target_column": "id",
                                    "cast": None,
                                }
                            ],
                            "comparison_fields": [
                                {
                                    "field_alias": "int_value",
                                    "source_column": "int_value",
                                    "target_column": "int_value",
                                    "cast": None,
                                },
                                {
                                    "field_alias": "text_value",
                                    "source_column": "text_value",
                                    "target_column": "text_value",
                                    "cast": None,
                                },
                            ],
                            "format": consts.FORMAT_TYPE_TABLE,
                            "filter_status": None,
                            "filters": [
                                {
                                    "type": "custom",
                                    "source": "id >= 600 and id < 699",
                                    "target": "id >= 600 and id < 699",
                                }
                            ],
                        },
                        {
                            "type": "Row",
                            "schema_name": None,
                            "table_name": "test_table",
                            "target_schema_name": None,
                            "target_table_name": "test_table",
                            "source_query": None,
                            "primary_keys": [
                                {
                                    "field_alias": "id",
                                    "source_column": "id",
                                    "target_column": "id",
                                    "cast": None,
                                }
                            ],
                            "comparison_fields": [
                                {
                                    "field_alias": "int_value",
                                    "source_column": "int_value",
                                    "target_column": "int_value",
                                    "cast": None,
                                },
                                {
                                    "field_alias": "text_value",
                                    "source_column": "text_value",
                                    "target_column": "text_value",
                                    "cast": None,
                                },
                            ],
                            "format": consts.FORMAT_TYPE_TABLE,
                            "filter_status": None,
                            "filters": [
                                {
                                    "type": "custom",
                                    "source": "id >= 700 and id < 799",
                                    "target": "id >= 700 and id < 799",
                                }
                            ],
                        },
                        {
                            "type": "Row",
                            "schema_name": None,
                            "table_name": "test_table",
                            "target_schema_name": None,
                            "target_table_name": "test_table",
                            "source_query": None,
                            "primary_keys": [
                                {
                                    "field_alias": "id",
                                    "source_column": "id",
                                    "target_column": "id",
                                    "cast": None,
                                }
                            ],
                            "comparison_fields": [
                                {
                                    "field_alias": "int_value",
                                    "source_column": "int_value",
                                    "target_column": "int_value",
                                    "cast": None,
                                },
                                {
                                    "field_alias": "text_value",
                                    "source_column": "text_value",
                                    "target_column": "text_value",
                                    "cast": None,
                                },
                            ],
                            "format": consts.FORMAT_TYPE_TABLE,
                            "filter_status": None,
                            "filters": [
                                {
                                    "type": "custom",
                                    "source": "id >= 800 and id < 899",
                                    "target": "id >= 800 and id < 899",
                                }
                            ],
                        },
                    ],
                },
            },
        ],
    }
]


@pytest.fixture
def module_under_test():
    return partition_builder


def teardown_module(module):
    # Clean up: Delete test partitions directory and its contents
    folder_path = os.path.join("./", PARTITIONS_DIR)
    if os.path.exists(folder_path):
        shutil.rmtree(folder_path)


def _get_pandas_client():
    df = pandas.DataFrame([{"a": 1, "b": 2}])
    pandas_client = ibis.pandas.connect({"my_table": df})

    return pandas_client


def _generate_fake_data(
    rows=10, initial_id=0, second_range=60 * 60 * 24, int_range=100, random_strings=None
):
    """Return a list of dicts with given number of rows.

    Data Keys:
        id: a unique int per row
        timestamp_value: a random timestamp in the past {second_range} back
        date_value: a random date in the past {second_range} back
        int_value: a random int value inside 0 to {int_range}
        text_value: a random string from supplied list
    """
    data = []
    random_strings = random_strings or RANDOM_STRINGS
    for i in range(initial_id, initial_id + rows):
        rand_seconds = random.randint(0, second_range)
        rand_timestamp = datetime.now() - timedelta(seconds=rand_seconds)
        rand_date = rand_timestamp.date()

        row = {
            "id": i,
            "date_value": rand_date,
            "timestamp_value": rand_timestamp,
            "int_value": random.randint(0, int_range),
            "text_constant": STRING_CONSTANT,
            "text_numeric": "2",
            "text_value": random.choice(random_strings),
            "text_value_two": random.choice(random_strings),
        }
        data.append(row)

    return data


def _generate_config_manager(
    table_name: str = "test_table", query: str = None, source_conn_override=None
) -> ConfigManager:
    """Returns a Dummy ConfigManager Object
    If query keyword parameter is provided, then query validation is assumed"""

    if query:
        table_name = None
    row_config = {
        # BigQuery Specific Connection Config
        "source_conn": source_conn_override or SOURCE_CONN_CONFIG,
        "target_conn": TARGET_CONN_CONFIG,
        # Validation Type
        consts.CONFIG_TYPE: consts.ROW_VALIDATION,
        # Configuration Required Depending on Validator Type
        "schema_name": None,
        "table_name": table_name,
        "target_schema_name": None,
        "target_table_name": table_name,
        consts.CONFIG_SOURCE_QUERY: query,
        consts.CONFIG_PRIMARY_KEYS: [
            {
                consts.CONFIG_FIELD_ALIAS: "id",
                consts.CONFIG_SOURCE_COLUMN: "id",
                consts.CONFIG_TARGET_COLUMN: "id",
                consts.CONFIG_CAST: None,
            },
        ],
        consts.CONFIG_COMPARISON_FIELDS: [
            {
                consts.CONFIG_FIELD_ALIAS: "int_value",
                consts.CONFIG_SOURCE_COLUMN: "int_value",
                consts.CONFIG_TARGET_COLUMN: "int_value",
                consts.CONFIG_CAST: None,
            },
            {
                consts.CONFIG_FIELD_ALIAS: "text_value",
                consts.CONFIG_SOURCE_COLUMN: "text_value",
                consts.CONFIG_TARGET_COLUMN: "text_value",
                consts.CONFIG_CAST: None,
            },
        ],
        consts.CONFIG_RESULT_HANDLER: None,
        consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
        consts.CONFIG_FILTER_STATUS: None,
        consts.CONFIG_FILTERS: [],
    }
    return ConfigManager(row_config)


def _get_fake_json_data(data):
    for row in data:
        row["date_value"] = str(row["date_value"])
        row["timestamp_value"] = str(row["timestamp_value"])
        row["text_constant"] = row["text_constant"]
        row["text_numeric"] = row["text_numeric"]
        row["text_value"] = row["text_value"]
        row["text_value_two"] = row["text_value_two"]

    return json.dumps(data)


def _create_table_file(table_path, data):
    """Create JSON File"""
    with open(table_path, "w") as f:
        f.write(data)


def test_import(module_under_test):
    assert module_under_test is not None


def test_class_object_creation(module_under_test):
    """Create a PartitionBuilder object passing 2 tables and assert the following
    1. Table/Configs count
    2. config_dir value present and correct
    3. single primary_key value (is this already tested in row validation?)
    4. multiple primary keys (is this already tested in row validation?)
    """
    mock_config_manager = _generate_config_manager()
    config_managers = [mock_config_manager]

    parser = cli_tools.configure_arg_parser()

    # config_dir is passed
    args = parser.parse_args(TABLE_PART_ARGS)
    builder = module_under_test.PartitionBuilder(config_managers, args)
    assert builder._get_arg_config_dir() == PARTITIONS_DIR
    assert builder.args.partition_num == PARTITION_NUM
    assert builder.args.parts_per_file == PARTS_PER_FILE

    args = parser.parse_args(QUERY_PART_ARGS)
    builder = module_under_test.PartitionBuilder(config_managers, args)
    assert builder.args.primary_keys == "region_id,station_id"
    assert builder.args.source_query == SOURCE_QUERY
    assert builder.args.target_query_file == TARGET_QUERY_FILE


def test_partition_number_and_rows_per_partition_are_mutually_exclusive():
    parser = cli_tools.configure_arg_parser()
    rows_per_partition_args = TABLE_PART_ARGS.copy()
    partition_num_index = rows_per_partition_args.index("--partition-num")
    del rows_per_partition_args[partition_num_index : partition_num_index + 2]
    rows_per_partition_args.extend(["--rows-per-partition", str(ROWS_PER_PARTITION)])

    args = parser.parse_args(rows_per_partition_args)
    assert args.partition_num is None
    assert args.rows_per_partition == ROWS_PER_PARTITION

    with pytest.raises(SystemExit):
        parser.parse_args(
            TABLE_PART_ARGS + ["--rows-per-partition", str(ROWS_PER_PARTITION)]
        )

    with pytest.raises(SystemExit):
        parser.parse_args(rows_per_partition_args[:-2])


@pytest.mark.parametrize("value", ["0", "-1", "many"])
def test_rows_per_partition_must_be_positive(value):
    args = TABLE_PART_ARGS.copy()
    partition_num_index = args.index("--partition-num")
    args[partition_num_index : partition_num_index + 2] = [
        "--rows-per-partition",
        value,
    ]
    with pytest.raises(SystemExit):
        cli_tools.configure_arg_parser().parse_args(args)


@pytest.mark.parametrize(
    "partition_argument,partition_value,source_rows,target_rows,expected_source,expected_target",
    [
        (
            "--rows-per-partition",
            4,
            10,
            10,
            ["0,1,2,3", "4,5,6,7", "8,9"],
            ["0,1,2,3", "4,5,6,7", "8,9"],
        ),
        (
            "--rows-per-partition",
            4,
            10,
            14,
            ["0,1,2,3", "4,5,6,7", "8,9"],
            ["0,1,2,3", "4,5,6,7", "8,9,10,11,12,13"],
        ),
        ("--rows-per-partition", 20, 10, 10, ["1 = 1"], ["1 = 1"]),
        ("--rows-per-partition", 4, 4, 4, ["1 = 1"], ["1 = 1"]),
        (
            "--rows-per-partition",
            4,
            8,
            8,
            ["0,1,2,3", "4,5,6,7"],
            ["0,1,2,3", "4,5,6,7"],
        ),
        ("--rows-per-partition", 4, 0, 0, ["1 = 1"], ["1 = 1"]),
        ("--rows-per-partition", 4, 1, 1, ["1 = 1"], ["1 = 1"]),
        ("--rows-per-partition", 1, 3, 3, ["0", "1", "2"], ["0", "1", "2"]),
        (
            "--partition-num",
            3,
            10,
            10,
            ["0,1,2", "3,4,5", "6,7,8,9"],
            ["0,1,2", "3,4,5", "6,7,8,9"],
        ),
    ],
)
def test_get_partition_key_filters_for_partition_mode(
    module_under_test,
    partition_argument,
    partition_value,
    source_rows,
    target_rows,
    expected_source,
    expected_target,
):
    data = pandas.DataFrame({"id": pandas.Series(range(source_rows), dtype="int64")})
    target_data = pandas.DataFrame(
        {"id": pandas.Series(range(target_rows), dtype="int64")}
    )
    ibis_client = ibis.sqlite.connect(":memory:")
    ibis_client.create_table("source_table", obj=data)
    ibis_client.create_table("target_table", obj=target_data)
    source_table = ibis_client.table("source_table")
    target_table = ibis_client.table("target_table")

    config_manager = mock.Mock()
    config_manager.primary_keys = [{"source_column": "id", "target_column": "id"}]
    config_manager.source_client = ibis_client
    config_manager.source_schema = None
    config_manager.source_table = "source_table"
    config_manager.source_query = None
    config_manager.target_client = ibis_client
    config_manager.target_schema = None
    config_manager.target_table = "target_table"
    config_manager.target_query = None

    source_row_builder = mock.Mock(query=source_table)
    source_row_builder.get_count.return_value = len(data)
    target_row_builder = mock.Mock(query=target_table)
    target_row_builder.get_count.return_value = len(target_data)

    def get_rows(table_expr, _client):
        return ",".join(str(value) for value in table_expr.execute()["id"])

    with mock.patch.object(
        module_under_test, "ValidationBuilder"
    ) as validation_builder, mock.patch.object(
        module_under_test,
        "PartitionRowBuilder",
        side_effect=[source_row_builder, target_row_builder],
    ), mock.patch.object(
        module_under_test.cli_tools, "check_no_yaml_files"
    ) as check_no_yaml_files, mock.patch.object(
        module_under_test.PartitionBuilder,
        "_extract_where",
        new=staticmethod(get_rows),
    ):
        validation_builder.return_value.source_builder = object()
        validation_builder.return_value.target_builder = object()

        parser_args = TABLE_PART_ARGS.copy()
        partition_num_index = parser_args.index("--partition-num")
        del parser_args[partition_num_index : partition_num_index + 2]
        parser_args.extend([partition_argument, str(partition_value)])
        args = cli_tools.configure_arg_parser().parse_args(parser_args)
        builder = module_under_test.PartitionBuilder([config_manager], args)

        partition_filters = builder._get_partition_key_filters()

    if partition_argument == "--rows-per-partition":
        expected_partition_count = max(1, math.ceil(len(data) / partition_value))
        check_no_yaml_files.assert_called_once_with(
            expected_partition_count, args.parts_per_file
        )
    else:
        check_no_yaml_files.assert_not_called()

    assert partition_filters == [[expected_source, expected_target]]


def test_rows_per_partition_uses_filtered_counts_and_boundaries(module_under_test):
    client = ibis.sqlite.connect(":memory:")
    client.create_table("source_table", obj=pandas.DataFrame({"id": range(10)}))
    client.create_table("target_table", obj=pandas.DataFrame({"id": range(14)}))
    source_builder = QueryBuilder([], [], [FilterField.greater_than("id", 3)], [], [])
    target_builder = QueryBuilder([], [], [FilterField.greater_than("id", 7)], [], [])
    config_manager = mock.Mock(
        primary_keys=[{"source_column": "id", "target_column": "id"}],
        source_client=client,
        target_client=client,
        source_schema=None,
        target_schema=None,
        source_table="source_table",
        target_table="target_table",
        source_query=None,
        target_query=None,
    )
    target_rows = module_under_test.PartitionRowBuilder(
        ["id"], client, None, "target_table", None, target_builder
    )
    assert target_rows.get_count() == 6

    args = TABLE_PART_ARGS.copy()
    partition_num_index = args.index("--partition-num")
    args[partition_num_index : partition_num_index + 2] = ["--rows-per-partition", "4"]
    builder = module_under_test.PartitionBuilder(
        [config_manager], cli_tools.configure_arg_parser().parse_args(args)
    )

    def get_rows(table_expr, _client):
        return ",".join(str(value) for value in table_expr.execute()["id"])

    with mock.patch.object(
        module_under_test, "ValidationBuilder"
    ) as validation_builder, mock.patch.object(
        module_under_test.cli_tools, "check_no_yaml_files"
    ) as check_no_yaml_files, mock.patch.object(
        module_under_test.PartitionBuilder, "_extract_where", new=staticmethod(get_rows)
    ):
        validation_builder.return_value.source_builder = source_builder
        validation_builder.return_value.target_builder = target_builder
        partition_filters = builder._get_partition_key_filters()

    check_no_yaml_files.assert_called_once_with(2, builder.args.parts_per_file)
    assert partition_filters == [[["4,5,6,7", "8,9"], ["", "8,9,10,11,12,13"]]]


def test_rows_per_partition_generated_sql_filters(module_under_test):
    client = ibis.sqlite.connect(":memory:")
    client.create_table("source_table", obj=pandas.DataFrame({"id": range(10)}))
    client.create_table("target_table", obj=pandas.DataFrame({"id": range(14)}))
    source = mock.Mock(query=client.table("source_table"))
    target = mock.Mock(query=client.table("target_table"))
    source.get_count.return_value = 10
    target.get_count.return_value = 14
    config_manager = mock.Mock(
        primary_keys=[{"source_column": "id", "target_column": "id"}],
        source_client=client,
        target_client=client,
        source_schema=None,
        target_schema=None,
        source_table="source_table",
        target_table="target_table",
        source_query=None,
        target_query=None,
    )
    args = TABLE_PART_ARGS.copy()
    partition_num_index = args.index("--partition-num")
    args[partition_num_index : partition_num_index + 2] = ["--rows-per-partition", "4"]
    builder = module_under_test.PartitionBuilder(
        [config_manager], cli_tools.configure_arg_parser().parse_args(args)
    )

    with mock.patch.object(module_under_test, "ValidationBuilder"), mock.patch.object(
        module_under_test, "PartitionRowBuilder", side_effect=[source, target]
    ), mock.patch("data_validation.clients.is_sqlalchemy_backend", return_value=True):
        source_filters, target_filters = builder._get_partition_key_filters()[0]

    for table, filters, expected in (
        ("source_table", source_filters, [list(range(4)), list(range(4, 8)), [8, 9]]),
        (
            "target_table",
            target_filters,
            [list(range(4)), list(range(4, 8)), list(range(8, 14))],
        ),
    ):
        actual = []
        for partition_filter in filters:
            rows = client.raw_sql(
                f"SELECT id FROM {table} WHERE {partition_filter} ORDER BY id"
            ).fetchall()
            actual.append([row[0] for row in rows])
        assert actual == expected


@pytest.mark.parametrize("bad_side", [None, "source", "target", "both"])
def test_system_partition_helper_checks_coverage(tmp_path, bad_side):
    database = tmp_path / "partitions.sqlite"
    client = ibis.sqlite.connect(database)
    client.create_table(
        "items",
        obj=pandas.DataFrame(
            {"id": range(34), "int_value": range(34), "text_value": ["value"] * 34}
        ),
    )
    target_client = ibis.sqlite.connect(database)
    client._source_type = target_client._source_type = client.name
    config = _generate_config_manager("items").config
    config[consts.CONFIG_SOURCE_CONN] = {consts.SOURCE_TYPE: client.name}
    config[consts.CONFIG_TARGET_CONN] = {consts.SOURCE_TYPE: client.name}
    config[consts.CONFIG_FILTERS] = [
        {"type": "custom", "source": "id >= 2", "target": "id >= 2"}
    ]
    config_manager = ConfigManager(config, client, target_client)
    valid_filters = [
        "id < 12",
        "id >= 12 AND id < 22",
        "id >= 22 AND id < 32",
        "id >= 32",
    ]
    overlapping_filters = [valid_filters[0], valid_filters[0], *valid_filters[2:]]
    source_filters = (
        overlapping_filters if bad_side in ("source", "both") else valid_filters
    )
    target_filters = (
        overlapping_filters if bad_side in ("target", "both") else valid_filters
    )

    with mock.patch.object(
        common_functions.main,
        "build_config_managers_from_args",
        return_value=[config_manager],
    ), mock.patch.object(
        PartitionBuilder,
        "_get_partition_key_filters",
        return_value=[[source_filters, target_filters]],
    ), mock.patch.dict(
        client.compiler.translator_class._registry,
        {operations.RawSQL: operations.sa_format_raw_sql},
    ):
        kwargs = dict(
            filters="id >= 2",
            rows_per_partition=10,
            expected_partition_sizes=[10, 10, 10, 2],
        )
        if bad_side:
            reason = (
                "repeats a primary key" if bad_side == "both" else "failed validations"
            )
            with pytest.raises(AssertionError, match=reason):
                common_functions.partition_table_test(**kwargs)
        else:
            common_functions.partition_table_test(**kwargs)


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({}, "coverage expectation"),
        ({"expected_ids": []}, "Expected IDs"),
        ({"rows_per_partition": 10, "expected_rows": 32}, "Expected partition sizes"),
    ],
)
def test_partition_helper_requires_coverage(kwargs, message):
    with pytest.raises(AssertionError, match=message):
        common_functions.partition_table_test(**kwargs)


def test_partition_helper_rejects_null_key_component():
    manager = _generate_config_manager()
    result = pandas.DataFrame(
        {
            consts.GROUP_BY_COLUMNS: ['{"id": null}'] * 2,
            consts.VALIDATION_NAME: ["int_value", "text_value"],
            consts.VALIDATION_STATUS: [consts.VALIDATION_STATUS_SUCCESS] * 2,
        }
    )
    with mock.patch.object(
        common_functions.main, "build_config_managers_from_args", return_value=[manager]
    ), mock.patch.object(
        PartitionBuilder,
        "_get_partition_key_filters",
        return_value=[[["id < 2", "id >= 2"]] * 2],
    ), mock.patch.object(
        common_functions.data_validation, "DataValidation"
    ) as validator:
        validator.return_value.execute.return_value = result
        with pytest.raises(AssertionError, match="null key"):
            common_functions.partition_table_test(partition_num=2, expected_rows=2)


def test_rows_per_partition_checks_file_limit_before_fetching_boundaries(
    module_under_test,
):
    args = TABLE_PART_ARGS.copy()
    partition_num_index = args.index("--partition-num")
    args[partition_num_index : partition_num_index + 2] = ["--rows-per-partition", "1"]
    args[args.index("--parts-per-file") + 1] = "1"
    builder = module_under_test.PartitionBuilder(
        [mock.Mock(primary_keys=[])], cli_tools.configure_arg_parser().parse_args(args)
    )
    row_builder = mock.Mock()
    row_builder.get_count.return_value = 10001
    with mock.patch.object(module_under_test, "ValidationBuilder"), mock.patch.object(
        module_under_test, "PartitionRowBuilder", return_value=row_builder
    ):
        with pytest.raises(argparse.ArgumentTypeError, match="10,000"):
            builder._get_partition_key_filters()


@pytest.mark.parametrize(
    "ibis_table_str,where_exp",
    [
        (
            "SELECT t0.*\nFROM `pso-kokoro-resources.pso_data_validator.dvt_core_types` t0\nWHERE t0.`id` < 2",
            "`id` < 2",
        ),
        (
            'SELECT t0.*\nFROM udf.test_generate_partitions_v2 t0\nWHERE ((t0."course_id" < \'ALG002\') OR ((t0."course_id" = \'ALG002\') AND (t0."quarter_id" < 1234)))',
            '(("course_id" < \'ALG002\') OR (("course_id" = \'ALG002\') AND ("quarter_id" < 1234)))',
        ),
        (
            'SELECT t0."course_id", t0."quarter_id", t0."recd_timestamp",\n       t0."registration_date", t0."approved", t0."grade"\nFROM (\n  select * from udf.test_generate_partitions_v2 where course_id < \'ALG003\'\n) t0\nWHERE (t0."course_id" < \'ALG002\') OR ((t0."course_id" = \'ALG002\') AND (t0."quarter_id" < 1234))',
            '("course_id" < \'ALG002\') OR (("course_id" = \'ALG002\') AND ("quarter_id" < 1234))',
        ),
        ("SELECT t0.a FROM sch.tbl t0\nWHERE t0.a < ' WHERE '", "a < ' WHERE '"),
        ('SELECT t0."at0.b" FROM sch.tbl t0\nWHERE t0."at0.b" < 2', '"at0.b" < 2'),
        (
            "SELECT t0.\"WHERE\" FROM (\n  select * from sch.tbl where b = 1\n) t0\nWHERE t0.\"WHERE\" IN ('(', 't0.x')",
            "\"WHERE\" IN ('(', 't0.x')",
        ),
        (
            "SELECT t0.* FROM sch.tbl t0\nWHERE (t0.id IN (select id from sch.other where flag = 1)) AND (t0.id < 5)",
            "(id IN (select id from sch.other where flag = 1)) AND (id < 5)",
        ),
    ],
)
@mock.patch("data_validation.util.ibis_table_to_sql")
def test_extract_where(mocked_to_sql, ibis_table_str, where_exp):
    mocked_to_sql.return_value = ibis_table_str
    assert (
        PartitionBuilder._extract_where("dummy ibis table", _get_pandas_client())
        == where_exp
    )


def test_add_partition_filters_to_config(module_under_test):
    """Add partition filters to ConfigManager object, build YAML config list
    and assert YAML configs
    """
    # Generate dummy YAML configs list
    config_manager = _generate_config_manager()
    config_managers = [config_manager]

    parser = cli_tools.configure_arg_parser()
    mock_args = parser.parse_args(TABLE_PART_ARGS)

    expected_yaml_configs_list = YAML_CONFIGS_LIST

    # two partition filters are needed, one for source and one for target
    partition_filters = PARTITION_FILTERS_LIST
    master_filter_list = [[partition_filters, partition_filters]]

    # Create PartitionBuilder object and get YAML configs list
    builder = module_under_test.PartitionBuilder(config_managers, mock_args)
    yaml_configs_list = builder._add_partition_filters(master_filter_list)

    assert len(yaml_configs_list[0]["yaml_files"]) == 2
    # 5 validations in the first file
    assert len(yaml_configs_list[0]["yaml_files"][0]["yaml_config"]["validations"]) == 5
    # 4 validations in the second file
    assert len(yaml_configs_list[0]["yaml_files"][1]["yaml_config"]["validations"]) == 4
    assert yaml_configs_list == expected_yaml_configs_list


def test_add_partition_filters_to_multiple_configs(module_under_test):
    """Add partition filters to 2 ConfigManager objects, build YAML config list
    and assert number of validations twice as in single config. Generally we don't expect users to invoke generate-table-partitions with
    multiple table pairs from command line, where both pairs have the same primary key, columns to validate,
    number of partitions and partitions per file. DVT can add the same partition_filters to multiple configs
    because the validation for a table with numerous columns had to be split into multiple validations performed serially.
    Each validation has its own config with fewer columns which can be successfully validated.
    This test addresses issue 1549.
    """
    # Generate dummy YAML configs list
    config_manager = _generate_config_manager()
    config_managers = [config_manager, config_manager]

    parser = cli_tools.configure_arg_parser()
    mock_args = parser.parse_args(TABLE_PART_ARGS)

    # two partition filters are needed, one for source and one for target
    # have to add a pair for each config_manager object
    master_filter_list = []
    for i in range(len(config_managers)):
        master_filter_list.append([PARTITION_FILTERS_LIST, PARTITION_FILTERS_LIST])

    # Create PartitionBuilder object and get YAML configs list
    builder = module_under_test.PartitionBuilder(config_managers, mock_args)
    yaml_configs_list = builder._add_partition_filters(master_filter_list)

    # There were nine validations with one table in
    # test_add_partition_filters_to_config, there should be 18 now.
    num_val = 0
    for yaml_config in yaml_configs_list:
        for yaml_file in yaml_config["yaml_files"]:
            num_val = num_val + len(yaml_file["yaml_config"]["validations"])
    assert num_val == 18


def test_store_yaml_partitions(module_under_test, tmp_path):
    """Store all the Partition YAMLs for a table to specified local directory"""

    # Create test partitions directory to store results
    folder_path = tmp_path / PARTITIONS_DIR
    folder_path.mkdir()
    args = TABLE_PART_ARGS.copy()
    args[args.index("-cdir") + 1] = str(folder_path)

    # Generate dummy YAML configs list
    config_manager = _generate_config_manager()
    config_managers = [config_manager]

    parser = cli_tools.configure_arg_parser()
    mock_args = parser.parse_args(args)

    # Dummy YAML configs list
    yaml_configs_list = YAML_CONFIGS_LIST

    # Store YAML partition configs to local directory
    builder = module_under_test.PartitionBuilder(config_managers, mock_args)
    builder._store_partitions(yaml_configs_list)

    # Assert file count for 1 table and sample file names
    partition_dir_contents = os.listdir(folder_path / "test_table")

    assert len(partition_dir_contents) == math.ceil(PARTITION_NUM / PARTS_PER_FILE)
    assert "0000.yaml" in partition_dir_contents
    assert "0001.yaml" in partition_dir_contents
    for entry in yaml_configs_list[0]["yaml_files"]:
        path = folder_path / "test_table" / entry["target_file_name"]
        assert yaml.safe_load(path.read_text()) == entry["yaml_config"]


def test_create_partition_query_yaml(module_under_test):
    """Add partition filters to ConfigManager object, build YAML config list
    and assert that the folder name, number of files and number of validations are what we would expect.
    """
    # Generate dummy YAML configs list
    config_manager = _generate_config_manager(query="Select 1")
    config_managers = [config_manager]

    parser = cli_tools.configure_arg_parser()
    mock_args = parser.parse_args(QUERY_PART_ARGS)

    # two partition filters are needed, one for source and one for target
    partition_filters = PARTITION_FILTERS_LIST
    master_filter_list = [[partition_filters, partition_filters]]

    # Create PartitionBuilder object and get YAML configs list
    builder = module_under_test.PartitionBuilder(config_managers, mock_args)
    yaml_configs_list = builder._add_partition_filters(master_filter_list)

    assert yaml_configs_list[0]["target_folder_name"] == ""
    assert len(yaml_configs_list[0]["yaml_files"]) == 2
    # 5 validations in the first file
    assert len(yaml_configs_list[0]["yaml_files"][0]["yaml_config"]["validations"]) == 5
    # 4 validations in the second file
    assert len(yaml_configs_list[0]["yaml_files"][1]["yaml_config"]["validations"]) == 4


@mock.patch("data_validation.clients.get_data_client")
def test_check_partition_configs_sybase(mock_get_data_client, module_under_test):
    """Ensure check_partition_filters raises exception for Sybase source connection"""
    # Generate dummy YAML configs list
    sybase_conn_config = {
        consts.SOURCE_TYPE: consts.SOURCE_TYPE_SYBASE,
    }
    config_managers = [
        _generate_config_manager(source_conn_override=sybase_conn_config)
    ]

    parser = cli_tools.configure_arg_parser()
    mock_args = parser.parse_args(TABLE_PART_ARGS)

    # Create PartitionBuilder object and get YAML configs list
    builder = module_under_test.PartitionBuilder(config_managers, mock_args)
    with pytest.raises(exceptions.PartitionBuilderException) as excinfo:
        builder.check_partition_configs()
    assert "window" in str(excinfo.value)


def test_definitely_no_time_part_true():
    """Test _definitely_no_time_part returns True when no time part is present."""
    dt = datetime(2023, 10, 27, 0, 0, 0, 0)
    assert PartitionBuilder._definitely_no_time_part(dt) is True


def test_definitely_no_time_part_false_hour():
    """Test _definitely_no_time_part returns False when hour is present."""
    dt = datetime(2023, 10, 27, 1, 0, 0, 0)
    assert PartitionBuilder._definitely_no_time_part(dt) is False


@pytest.mark.parametrize("source_rows", [0, 1])
@pytest.mark.parametrize("target_rows", [0, 2])
@pytest.mark.parametrize(
    "partition_option", ["--partition-num", "--rows-per-partition"]
)
def test_single_partition_for_fewer_than_two_source_rows(
    module_under_test, source_rows, target_rows, partition_option
):
    client = ibis.sqlite.connect(":memory:")
    for table_name, row_count in (
        ("source_table", source_rows),
        ("target_table", target_rows),
    ):
        client.create_table(
            table_name,
            obj=pandas.DataFrame(
                {"id": pandas.Series(range(row_count), dtype="int64")}
            ),
        )
    config_manager = mock.Mock(
        primary_keys=[{"source_column": "id", "target_column": "id"}],
        source_client=client,
        target_client=client,
        source_schema=None,
        target_schema=None,
        source_table="source_table",
        target_table="target_table",
        source_query=None,
        target_query=None,
    )
    query_builder = QueryBuilder([], [], [], [], [])
    parser_args = TABLE_PART_ARGS.copy()
    partition_index = parser_args.index("--partition-num")
    parser_args[partition_index : partition_index + 2] = [partition_option, "4"]
    builder = module_under_test.PartitionBuilder(
        [config_manager], cli_tools.configure_arg_parser().parse_args(parser_args)
    )

    with mock.patch.object(
        module_under_test, "ValidationBuilder"
    ) as validation_builder:
        validation_builder.return_value.source_builder = query_builder
        validation_builder.return_value.target_builder = query_builder
        partition_filters = builder._get_partition_key_filters()

    assert partition_filters == [[["1 = 1"], ["1 = 1"]]]
    source_filters, target_filters = partition_filters[0]
    for table_name, partition_filter, expected_rows in (
        ("source_table", source_filters[0], source_rows),
        ("target_table", target_filters[0], target_rows),
    ):
        count = client.raw_sql(
            f"SELECT COUNT(*) FROM {table_name} WHERE {partition_filter}"
        ).fetchone()[0]
        assert count == expected_rows


@mock.patch(
    "data_validation.query_builder.partition_row_builder.clients.get_ibis_table"
)
def test_partition_row_builder_get_count_uses_pyarrow(mock_get_ibis_table):
    """PartitionRowBuilder.get_count() fetches the row count with to_pyarrow()."""
    table = ibis.table([("id", "int64")], name="test_table")
    mock_get_ibis_table.return_value = table
    mock_client = mock.Mock()
    mock_client.execute.side_effect = AssertionError("execute() must not be called")
    mock_query_builder = mock.Mock()
    mock_query_builder.compile_filter_fields.return_value = []

    row_builder = PartitionRowBuilder(
        primary_keys=["id"],
        data_client=mock_client,
        schema_name=None,
        table_name="test_table",
        custom_query=None,
        query_builder=mock_query_builder,
    )
    with mock.patch.object(
        ibis.expr.types.Scalar, "to_pyarrow", autospec=True, return_value=pa.scalar(42)
    ) as fetch_arrow:
        count = row_builder.get_count()

    assert count == 42
    assert type(count) is int
    fetch_arrow.assert_called_once()
    assert fetch_arrow.call_args.args[0].type() == dt.int64
    mock_client.execute.assert_not_called()


def _build_mock_partition_config(primary_keys, source_client, target_client):
    source_client.raw_column_metadata.return_value = []
    config_manager = _generate_config_manager()
    config_manager.source_client = source_client
    config_manager.target_client = target_client
    config_manager._config[consts.CONFIG_PRIMARY_KEYS] = [
        {
            consts.CONFIG_FIELD_ALIAS: pk,
            consts.CONFIG_SOURCE_COLUMN: pk,
            consts.CONFIG_TARGET_COLUMN: pk,
            consts.CONFIG_CAST: None,
        }
        for pk in primary_keys
    ]
    return config_manager


@mock.patch("data_validation.partition_builder.ValidationBuilder")
@mock.patch("data_validation.partition_builder.PartitionRowBuilder")
@mock.patch("data_validation.util.ibis_table_to_sql")
def test_get_partition_key_filters_large_decimals_pyarrow(
    mock_to_sql, mock_row_builder, _mock_validation_builder, module_under_test
):
    """Large finite decimals keep exact precision, no E+, and no trailing zeros."""
    ibis_teradata = pytest.importorskip("third_party.ibis.ibis_teradata")

    table = ibis.table([("id", dt.Decimal(39, 9))], name="test_table")
    compiler = ibis_teradata.Backend().compiler
    mock_to_sql.side_effect = lambda expr, _client: compiler.to_ast(expr).compile()

    source_client = mock.Mock()
    target_client = mock.Mock()
    source_client.execute.side_effect = AssertionError("execute() must not be called")
    source_client.to_pyarrow.return_value = pa.table(
        {
            "id": pa.array(
                [
                    Decimal("123456789012345678901234567890.000000000"),
                    Decimal("323456789012345678901234567890.123456789"),
                    Decimal("523456789012345678901234567890.000000000"),
                ],
                type=pa.decimal256(39, 9),
            )
        }
    )

    mock_row_builder.return_value.query = table
    mock_row_builder.return_value.get_count.return_value = 3
    config_manager = _build_mock_partition_config(["id"], source_client, target_client)

    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        TABLE_PART_ARGS[:-4] + ["--partition-num", "3", "--parts-per-file", "3"]
    )
    builder = module_under_test.PartitionBuilder([config_manager], args)
    filters = builder._get_partition_key_filters()

    expected = [
        '"id" < 323456789012345678901234567890.123456789',
        '("id" >= 323456789012345678901234567890.123456789) AND ("id" < 523456789012345678901234567890)',
        '"id" >= 523456789012345678901234567890',
    ]
    assert filters == [[expected, expected]]
    source_client.to_pyarrow.assert_called_once()
    source_client.execute.assert_not_called()


@mock.patch("data_validation.partition_builder.ValidationBuilder")
@mock.patch("data_validation.partition_builder.PartitionRowBuilder")
def test_get_partition_key_filters_date_and_datetime_pyarrow(
    mock_row_builder, _mock_validation_builder, module_under_test
):
    """Issue 1474: midnight datetime on a date column becomes a date literal."""
    table = ibis.table([("id", dt.date)], name="test_table")
    source_client = mock.Mock()
    target_client = mock.Mock()
    source_client.execute.side_effect = AssertionError("execute() must not be called")
    source_client.to_pyarrow.return_value = pa.table(
        {
            "id": pa.array(
                [
                    datetime(2023, 1, 1, 0, 0, 0),
                    datetime(2023, 1, 2, 0, 0, 0),
                    datetime(2023, 1, 3, 12, 30, 0),
                ],
                type=pa.timestamp("us"),
            )
        }
    )

    mock_row_builder.return_value.query = table
    mock_row_builder.return_value.get_count.return_value = 3
    config_manager = _build_mock_partition_config(["id"], source_client, target_client)

    captured_filters = []
    with mock.patch.object(
        module_under_test.PartitionBuilder,
        "_extract_where",
        side_effect=lambda expr, _client: captured_filters.append(expr) or "filter",
    ):
        parser = cli_tools.configure_arg_parser()
        args = parser.parse_args(
            TABLE_PART_ARGS[:-4] + ["--partition-num", "3", "--parts-per-file", "3"]
        )
        builder = module_under_test.PartitionBuilder([config_manager], args)
        builder._get_partition_key_filters()

    source_exprs = captured_filters[0::2]
    assert len(source_exprs) == 3
    # First boundary: midnight datetime -> date literal.
    lit_0 = source_exprs[0].op().predicates[0].right
    assert lit_0.dtype.is_date()
    assert lit_0.value == date(2023, 1, 2)
    # Second boundary upper bound: non-zero time -> timestamp literal kept.
    lit_1_lower = source_exprs[1].op().predicates[0].right
    assert lit_1_lower.dtype.is_date()
    assert lit_1_lower.value == date(2023, 1, 2)
    lit_1_upper = source_exprs[1].op().predicates[1].right
    assert lit_1_upper.dtype.is_timestamp()
    assert lit_1_upper.value == datetime(2023, 1, 3, 12, 30, 0)
    source_client.to_pyarrow.assert_called_once()
    source_client.execute.assert_not_called()


@mock.patch("data_validation.partition_builder.ValidationBuilder")
@mock.patch("data_validation.partition_builder.PartitionRowBuilder")
def test_get_partition_key_filters_date_array_pyarrow(
    mock_row_builder, _mock_validation_builder, module_under_test
):
    """Arrow date32 PK arrays produce date literals without calling execute()."""
    table = ibis.table([("id", dt.date)], name="test_table")
    source_client = mock.Mock()
    target_client = mock.Mock()
    source_client.execute.side_effect = AssertionError("execute() must not be called")
    source_client.to_pyarrow.return_value = pa.table(
        {
            "id": pa.array(
                [date(2023, 1, 1), date(2023, 1, 2)],
                type=pa.date32(),
            )
        }
    )

    mock_row_builder.return_value.query = table
    mock_row_builder.return_value.get_count.return_value = 2
    config_manager = _build_mock_partition_config(["id"], source_client, target_client)

    captured_filters = []
    with mock.patch.object(
        module_under_test.PartitionBuilder,
        "_extract_where",
        side_effect=lambda expr, _client: captured_filters.append(expr) or "filter",
    ):
        parser = cli_tools.configure_arg_parser()
        args = parser.parse_args(
            TABLE_PART_ARGS[:-4] + ["--partition-num", "2", "--parts-per-file", "2"]
        )
        builder = module_under_test.PartitionBuilder([config_manager], args)
        builder._get_partition_key_filters()

    source_exprs = captured_filters[0::2]
    assert len(source_exprs) == 2
    lit_0 = source_exprs[0].op().predicates[0].right
    assert lit_0.dtype.is_date()
    assert lit_0.value == date(2023, 1, 2)
    source_client.to_pyarrow.assert_called_once()
    source_client.execute.assert_not_called()


@mock.patch("data_validation.partition_builder.ValidationBuilder")
@mock.patch("data_validation.partition_builder.PartitionRowBuilder")
@mock.patch("data_validation.util.ibis_table_to_sql")
def test_get_partition_key_filters_composite_pk_boundaries(
    mock_to_sql, mock_row_builder, _mock_validation_builder, module_under_test
):
    """Composite PK boundaries use < first[1], >= first[i] & < first[i+1], >= first[-1]."""
    ibis_teradata = pytest.importorskip("third_party.ibis.ibis_teradata")

    table = ibis.table([("k1", "string"), ("k2", "int64")], name="test_table")
    compiler = ibis_teradata.Backend().compiler
    mock_to_sql.side_effect = lambda expr, _client: compiler.to_ast(expr).compile()

    source_client = mock.Mock()
    target_client = mock.Mock()
    source_client.execute.side_effect = AssertionError("execute() must not be called")
    source_client.to_pyarrow.return_value = pa.table(
        {
            "k1": ["A", "B", "C"],
            "k2": [1, 2, 3],
        }
    )

    mock_row_builder.return_value.query = table
    mock_row_builder.return_value.get_count.return_value = 3
    config_manager = _build_mock_partition_config(
        ["k1", "k2"], source_client, target_client
    )

    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        TABLE_PART_ARGS[:-4] + ["--partition-num", "3", "--parts-per-file", "3"]
    )
    builder = module_under_test.PartitionBuilder([config_manager], args)
    filters = builder._get_partition_key_filters()

    expected = [
        '("k1" < \'B\') OR (("k1" = \'B\') AND ("k2" < 2))',
        '(("k1" > \'B\') OR (("k1" = \'B\') AND ("k2" >= 2))) AND (("k1" < \'C\') OR (("k1" = \'C\') AND ("k2" < 3)))',
        '("k1" > \'C\') OR (("k1" = \'C\') AND ("k2" >= 3))',
    ]
    assert filters == [[expected, expected]]
    source_client.to_pyarrow.assert_called_once()
    source_client.execute.assert_not_called()


def _partition_builder_for_tables(monkeypatch, source, target, key_pairs, partitions):
    config = _generate_config_manager().config.copy()
    config[consts.CONFIG_PRIMARY_KEYS] = [
        {
            consts.CONFIG_FIELD_ALIAS: src,
            consts.CONFIG_SOURCE_COLUMN: src,
            consts.CONFIG_TARGET_COLUMN: tgt,
            consts.CONFIG_CAST: None,
        }
        for src, tgt in key_pairs
    ]
    config[consts.CONFIG_COMPARISON_FIELDS] = []
    source_client, target_client = source.op().source, target.op().source
    source_client._source_type = source_client.name
    target_client._source_type = target_client.name
    config[consts.CONFIG_SOURCE_CONN] = {consts.SOURCE_TYPE: source_client.name}
    config[consts.CONFIG_TARGET_CONN] = {consts.SOURCE_TYPE: target_client.name}
    config_manager = ConfigManager(config, source_client, target_client)
    monkeypatch.setattr(
        "data_validation.clients.get_ibis_table",
        lambda client, *_: source if client is source_client else target,
    )
    args = cli_tools.configure_arg_parser().parse_args(TABLE_PART_ARGS)
    args.partition_num = partitions
    return PartitionBuilder([config_manager], args)


def test_mapped_composite_partitions_execute_in_configured_order(monkeypatch):
    source = ibis.sqlite.connect(":memory:")
    target = ibis.sqlite.connect(":memory:")
    rows = pandas.DataFrame(
        {
            "z": [-1, -1, -1, -1, -1, 0],
            "a": ["x", "x", "x", "y", "y", "x"],
            "m": [-3, -1, 2, -1, 2, -3],
            "row_id": range(6),
        }
    )
    mapping = {"z": "b", "a": "c", "m": "a"}
    source.create_table("items", obj=rows.iloc[::-1])
    target.create_table("items", obj=rows.rename(columns=mapping))
    builder = _partition_builder_for_tables(
        monkeypatch, source.table("items"), target.table("items"), mapping.items(), 3
    )
    with mock.patch("data_validation.clients.is_sqlalchemy_backend", return_value=True):
        [filters] = builder._get_partition_key_filters()
    for client, predicates in zip((source, target), filters):
        partitions = [
            [
                row[0]
                for row in client.raw_sql(
                    f"SELECT row_id FROM items WHERE {predicate} ORDER BY row_id"
                ).fetchall()
            ]
            for predicate in predicates
        ]
        assert partitions == [[0, 1], [2, 3], [4, 5]]


@pytest.mark.parametrize(
    "raw, fixed_point, precision, scale",
    [
        (
            "123456789012345678901234567890.123456789",
            "123456789012345678901234567890.123456789",
            39,
            9,
        ),
        (
            "123456789012345678901234567890.123456788",
            "123456789012345678901234567890.123456788",
            39,
            9,
        ),
        ("1234567890123456789012345678901", "1234567890123456789012345678901", 31, 0),
        ("1234567890123456789012345678902", "1234567890123456789012345678902", 31, 0),
        ("123456789012345678901234567891", "123456789012345678901234567891", 30, 0),
        (
            "-123456789012345678901234567890.123456789",
            "-123456789012345678901234567890.123456789",
            39,
            9,
        ),
        ("0.000000001", "0.000000001", 9, 9),
        ("-0.000000001", "-0.000000001", 9, 9),
        ("0", "0", 1, 0),
        ("0.0000", "0", 1, 0),
        ("1E+29", "100000000000000000000000000000", 30, 0),
        ("1E-9", "0.000000001", 9, 9),
        ("1234567890.1200", "1234567890.12", 12, 2),
    ],
)
def test_partition_decimal_key_literal_is_exact(raw, fixed_point, precision, scale):
    key = ibis.table({"id": dt.Decimal(76, 38)}).id
    with localcontext() as context:
        context.prec = 6
        literal = PartitionBuilder._to_key_literal(key, Decimal(raw))

    assert literal.type() == dt.Decimal(precision, scale)
    assert format(literal.op().value, "f") == fixed_point


def test_partition_filters_distinguish_adjacent_decimal_keys(monkeypatch):
    keys = [
        Decimal("-1234567890123456789012345678902"),
        Decimal("-1234567890123456789012345678901"),
        Decimal("1234567890123456789012345678901"),
        Decimal("1234567890123456789012345678902"),
        Decimal("1234567890123456789012345678902.123456789"),
    ]
    assert float(keys[-3]) == float(keys[-2])

    source_client = BigQueryBackend()
    target_client = BigQueryBackend()
    source = ops.DatabaseTable(
        "source_table", ibis.schema({"id": "decimal(76, 38)"}), source_client
    ).to_expr()
    target = ops.DatabaseTable(
        "target_table", ibis.schema({"target_id": "decimal(76, 38)"}), target_client
    ).to_expr()
    builder = _partition_builder_for_tables(
        monkeypatch, source, target, [("id", "target_id")], partitions=9
    )
    monkeypatch.setattr(PartitionRowBuilder, "get_count", lambda self: len(keys))
    arrow_keys = pa.table(
        {
            consts.DVT_POS_COL: [1, 2, 3, 4, 5],
            "id": pa.array(keys, type=pa.decimal256(76, 38)),
        }
    )
    with mock.patch.object(
        source_client, "to_pyarrow", return_value=arrow_keys
    ) as fetch_arrow, mock.patch.object(
        source_client,
        "execute",
        return_value=pandas.DataFrame(
            {"id": [float(key) for key in keys], consts.DVT_POS_COL: [1, 2, 3, 4, 5]}
        ),
    ) as fetch_pandas:
        [(source_filters, target_filters)] = builder._get_partition_key_filters()
    for column, filters in (("id", source_filters), ("target_id", target_filters)):
        identifier = f"`{column}`"
        literals = [f"CAST('{key}' AS BIGNUMERIC)" for key in keys[1:]]
        assert [predicate.strip() for predicate in filters] == [
            f"{identifier} < {literals[0]}",
            f"( {identifier} >= {literals[0]} ) AND ( {identifier} < {literals[1]} )",
            f"( {identifier} >= {literals[1]} ) AND ( {identifier} < {literals[2]} )",
            f"( {identifier} >= {literals[2]} ) AND ( {identifier} < {literals[3]} )",
            f"{identifier} >= {literals[3]}",
        ]
    fetch_arrow.assert_called_once()
    fetch_pandas.assert_not_called()


@pytest.mark.parametrize(
    "arrow_type, boundary, literal_value",
    [
        (pa.date32(), date(1500, 10, 27), date(1500, 10, 27)),
        (pa.timestamp("us"), datetime(2023, 10, 27), date(2023, 10, 27)),
        (
            pa.timestamp("us"),
            datetime(2023, 10, 27, 11, 12, 13),
            datetime(2023, 10, 27, 11, 12, 13),
        ),
        (
            pa.timestamp("us"),
            datetime(2023, 10, 27, 0, 0, 0, 123456),
            datetime(2023, 10, 27, 0, 0, 0, 123456),
        ),
        (
            pa.timestamp("ns"),
            datetime(2023, 10, 27, 0, 0, 0, 123456),
            datetime(2023, 10, 27, 0, 0, 0, 123456),
        ),
    ],
)
def test_oracle_composite_partition_preserves_arrow_date_time(
    monkeypatch, arrow_type, boundary, literal_value
):
    oracle_backend = pytest.importorskip("third_party.ibis.ibis_oracle")
    source_client = oracle_backend.Backend()
    target_client = oracle_backend.Backend()
    for client in (source_client, target_client):
        client.con = SimpleNamespace(dialect=oracle.dialect())
        monkeypatch.setattr(
            client,
            "_get_sqla_table",
            lambda name, **_: sa.Table(
                name,
                sa.MetaData(),
                sa.Column("SRC_ID", sa.Integer),
                sa.Column("SRC_DATE", sa.Date),
                sa.Column("TGT_ID", sa.Integer),
                sa.Column("TGT_DATE", sa.Date),
            ),
        )
    source = ops.DatabaseTable(
        "SOURCE_TABLE",
        ibis.schema({"SRC_DATE": "date", "SRC_ID": "decimal(38, 0)"}),
        source_client,
    ).to_expr()
    target = ops.DatabaseTable(
        "TARGET_TABLE",
        ibis.schema({"TGT_DATE": "date", "TGT_ID": "int64"}),
        target_client,
    ).to_expr()
    builder = _partition_builder_for_tables(
        monkeypatch,
        source,
        target,
        [("SRC_ID", "TGT_ID"), ("SRC_DATE", "TGT_DATE")],
        partitions=2,
    )
    arrow_keys = pa.table(
        {
            "SRC_DATE": pa.array([boundary - timedelta(days=1), boundary], arrow_type),
            consts.DVT_POS_COL: [1, 3],
            "SRC_ID": [5678.0, 5678.0],
        }
    )
    # Oracle can return an integral NUMBER from a custom query as a float.
    arrow_keys = _align_table_preserving_precision(
        arrow_keys,
        pa.schema(
            [
                ("SRC_DATE", pa.date32()),
                (consts.DVT_POS_COL, pa.int64()),
                ("SRC_ID", pa.decimal128(38, 0)),
            ]
        ),
    )
    monkeypatch.setattr(PartitionRowBuilder, "get_count", lambda self: 4)
    monkeypatch.setattr(source_client, "to_pyarrow", lambda *a, **kw: arrow_keys)

    with mock.patch("ibis.literal", wraps=ibis.literal) as literal:
        [(source_filters, target_filters)] = builder._get_partition_key_filters()
    time_args = [
        call.args[0]
        for call in literal.call_args_list
        if isinstance(call.args[0], date)
    ]
    assert time_args == [literal_value] * 4
    assert all(
        isinstance(arg, datetime) == isinstance(literal_value, datetime)
        for arg in time_args
    )
    for id_col, date_col, filters in (
        ("SRC_ID", "SRC_DATE", source_filters),
        ("TGT_ID", "TGT_DATE", target_filters),
    ):
        upper, lower = filters
        assert f'"{id_col}" < 5678 OR "{id_col}" = 5678 AND "{date_col}" < ' in upper
        assert f'"{id_col}" > 5678 OR "{id_col}" = 5678 AND "{date_col}" >= ' in lower
        assert "5678.0" not in upper + lower
        assert consts.DVT_POS_COL not in upper + lower
        value_text = (
            literal_value.isoformat(sep=" ")
            if isinstance(literal_value, datetime)
            else literal_value.isoformat()
        )
        assert value_text in upper and value_text in lower
