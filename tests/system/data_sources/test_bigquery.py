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

import json
import logging
import os
import pathlib
from unittest import mock

import pytest

from data_validation import __main__ as main
from data_validation import (
    cli_tools,
    clients,
    config_runner,
    consts,
    data_validation,
    exceptions,
    find_tables,
    gcs_helper,
    validation_runner,
)
from data_validation.query_builder import random_row_builder
from data_validation.query_builder.query_builder import QueryBuilder
from data_validation.result_handlers.bigquery import BQRH_WRITE_MESSAGE
from tests.system.data_sources.common_functions import (
    large_decimal_partition_test,
    connections_add_test,
    generate_and_run_table_partitions_test,
    large_decimal_partition_test,
    partition_table_test,
    partition_query_test,
    row_validation_many_columns_test,
    schema_validation_test,
    column_validation_test,
    raw_query_test,
    row_validation_test,
    custom_query_validation_test,
    exclude_columns_test,
)
from tests.system.result_handlers.test_bigquery import create_bigquery_results_table

PROJECT_ID = os.environ["PROJECT_ID"]
TEST_BUCKET = os.environ.get("TEST_BUCKET", PROJECT_ID)
BQ_CONN = {
    consts.SOURCE_TYPE: consts.SOURCE_TYPE_BIGQUERY,
    consts.PROJECT_ID: PROJECT_ID,
    consts.BILLING_PROJECT_ID: PROJECT_ID,
}
CONFIG_COUNT_VALID = {
    # BigQuery Specific Connection Name
    consts.CONFIG_SOURCE_CONN: BQ_CONN,
    consts.CONFIG_TARGET_CONN: BQ_CONN,
    # Validation Type
    consts.CONFIG_TYPE: "Column",
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: "bigquery-public-data.new_york_citibike",
    consts.CONFIG_TABLE_NAME: "citibike_trips",
    consts.CONFIG_GROUPED_COLUMNS: [],
    consts.CONFIG_AGGREGATES: [
        {
            consts.CONFIG_TYPE: consts.CONFIG_TYPE_COUNT,
            consts.CONFIG_SOURCE_COLUMN: None,
            consts.CONFIG_TARGET_COLUMN: None,
            consts.CONFIG_FIELD_ALIAS: "count",
        },
        {
            consts.CONFIG_TYPE: consts.CONFIG_TYPE_COUNT,
            consts.CONFIG_SOURCE_COLUMN: "tripduration",
            consts.CONFIG_TARGET_COLUMN: "tripduration",
            consts.CONFIG_FIELD_ALIAS: "count_tripduration",
        },
        {
            consts.CONFIG_TYPE: consts.CONFIG_TYPE_AVG,
            consts.CONFIG_SOURCE_COLUMN: "tripduration",
            consts.CONFIG_TARGET_COLUMN: "tripduration",
            consts.CONFIG_FIELD_ALIAS: "avg_tripduration",
        },
        {
            consts.CONFIG_TYPE: consts.CONFIG_TYPE_MAX,
            consts.CONFIG_SOURCE_COLUMN: "birth_year",
            consts.CONFIG_TARGET_COLUMN: "birth_year",
            consts.CONFIG_FIELD_ALIAS: "max_birth_year",
        },
        {
            consts.CONFIG_TYPE: consts.CONFIG_TYPE_MIN,
            consts.CONFIG_SOURCE_COLUMN: "birth_year",
            consts.CONFIG_TARGET_COLUMN: "birth_year",
            consts.CONFIG_FIELD_ALIAS: "min_birth_year",
        },
        {
            consts.CONFIG_TYPE: consts.CONFIG_TYPE_STD,
            consts.CONFIG_SOURCE_COLUMN: "tripduration",
            consts.CONFIG_TARGET_COLUMN: "tripduration",
            consts.CONFIG_FIELD_ALIAS: "std_tripduration",
        },
    ],
    consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
    consts.CONFIG_FILTER_STATUS: None,
}

CONFIG_GROUPED_COUNT_VALID = {
    # BigQuery Specific Connection Config
    consts.CONFIG_SOURCE_CONN: BQ_CONN,
    consts.CONFIG_TARGET_CONN: BQ_CONN,
    # Validation Type
    consts.CONFIG_TYPE: "Column",
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: "bigquery-public-data.new_york_citibike",
    consts.CONFIG_TABLE_NAME: "citibike_trips",
    consts.CONFIG_AGGREGATES: [
        {
            consts.CONFIG_TYPE: "count",
            consts.CONFIG_SOURCE_COLUMN: None,
            consts.CONFIG_TARGET_COLUMN: None,
            consts.CONFIG_FIELD_ALIAS: "count",
        },
        {
            consts.CONFIG_TYPE: "sum",
            consts.CONFIG_SOURCE_COLUMN: "tripduration",
            consts.CONFIG_TARGET_COLUMN: "tripduration",
            consts.CONFIG_FIELD_ALIAS: "sum_tripduration",
        },
    ],
    consts.CONFIG_GROUPED_COLUMNS: [
        {
            consts.CONFIG_FIELD_ALIAS: "starttime",
            consts.CONFIG_SOURCE_COLUMN: "starttime",
            consts.CONFIG_TARGET_COLUMN: "starttime",
            consts.CONFIG_CAST: "date",
        },
    ],
    consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
    consts.CONFIG_FILTER_STATUS: None,
}

CONFIG_TIMESTAMP_AGGS = {
    consts.CONFIG_TYPE: "Column",
    consts.CONFIG_SOURCE_CONN: BQ_CONN,
    consts.CONFIG_TARGET_CONN: BQ_CONN,
    consts.CONFIG_TABLE_NAME: "bikeshare_trips",
    consts.CONFIG_SCHEMA_NAME: "bigquery-public-data.san_francisco_bikeshare",
    consts.CONFIG_TARGET_SCHEMA_NAME: "bigquery-public-data.san_francisco_bikeshare",
    consts.CONFIG_TARGET_TABLE_NAME: "bikeshare_trips",
    consts.CONFIG_LABELS: [],
    consts.CONFIG_THRESHOLD: 0.0,
    consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
    consts.CONFIG_FILTER_STATUS: None,
    consts.CONFIG_RESULT_HANDLER: None,
    consts.CONFIG_FILTERS: [],
    consts.CONFIG_USE_RANDOM_ROWS: False,
    consts.CONFIG_RANDOM_ROW_BATCH_SIZE: None,
    consts.CONFIG_CALCULATED_FIELDS: [
        {
            consts.CONFIG_CALCULATED_SOURCE_COLUMNS: ["start_date"],
            consts.CONFIG_CALCULATED_TARGET_COLUMNS: ["start_date"],
            consts.CONFIG_FIELD_ALIAS: "cast_timestamp__start_date",
            consts.CONFIG_TYPE: consts.CALC_FIELD_CAST,
            consts.CONFIG_DEFAULT_CAST: "timestamp",
            consts.CONFIG_DEPTH: 0,
        },
        {
            consts.CONFIG_CALCULATED_SOURCE_COLUMNS: ["cast_timestamp__start_date"],
            consts.CONFIG_CALCULATED_TARGET_COLUMNS: ["cast_timestamp__start_date"],
            consts.CONFIG_FIELD_ALIAS: "epoch_seconds__cast_timestamp__start_date",
            consts.CONFIG_TYPE: consts.CALC_FIELD_EPOCH_SECONDS,
            consts.CONFIG_DEPTH: 1,
        },
    ],
    consts.CONFIG_AGGREGATES: [
        {
            consts.CONFIG_SOURCE_COLUMN: None,
            consts.CONFIG_TARGET_COLUMN: None,
            consts.CONFIG_FIELD_ALIAS: "count",
            consts.CONFIG_TYPE: consts.CONFIG_TYPE_COUNT,
        },
        {
            consts.CONFIG_SOURCE_COLUMN: "epoch_seconds__cast_timestamp__start_date",
            consts.CONFIG_TARGET_COLUMN: "epoch_seconds__cast_timestamp__start_date",
            consts.CONFIG_FIELD_ALIAS: "sum__epoch_seconds__cast_timestamp__start_date",
            consts.CONFIG_TYPE: consts.CONFIG_TYPE_SUM,
        },
        {
            consts.CONFIG_SOURCE_COLUMN: "epoch_seconds__cast_timestamp__start_date",
            consts.CONFIG_TARGET_COLUMN: "epoch_seconds__cast_timestamp__start_date",
            consts.CONFIG_FIELD_ALIAS: "avg__epoch_seconds__cast_timestamp__start_date",
            consts.CONFIG_TYPE: consts.CONFIG_TYPE_AVG,
        },
        {
            consts.CONFIG_SOURCE_COLUMN: "epoch_seconds__cast_timestamp__start_date",
            consts.CONFIG_TARGET_COLUMN: "epoch_seconds__cast_timestamp__start_date",
            consts.CONFIG_FIELD_ALIAS: "bit_xor__epoch_seconds__cast_timestamp__start_date",
            consts.CONFIG_TYPE: "bit_xor",
        },
        {
            consts.CONFIG_SOURCE_COLUMN: "start_date",
            consts.CONFIG_TARGET_COLUMN: "start_date",
            consts.CONFIG_FIELD_ALIAS: "min__start_date",
            consts.CONFIG_TYPE: consts.CONFIG_TYPE_MIN,
        },
        {
            consts.CONFIG_SOURCE_COLUMN: "start_date",
            consts.CONFIG_TARGET_COLUMN: "start_date",
            consts.CONFIG_FIELD_ALIAS: "max__start_date",
            consts.CONFIG_TYPE: consts.CONFIG_TYPE_MAX,
        },
    ],
}


# TODO: The definition for this table is stored in: ./tests/resources/
CONFIG_NUMERIC_AGG_VALID = {
    # BigQuery Specific Connection Config
    consts.CONFIG_SOURCE_CONN: BQ_CONN,
    consts.CONFIG_TARGET_CONN: BQ_CONN,
    # Validation Type
    consts.CONFIG_TYPE: "Column",
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: "pso_data_validator",
    consts.CONFIG_TABLE_NAME: "test_data_types",
    consts.CONFIG_AGGREGATES: [
        {
            consts.CONFIG_TYPE: "count",
            consts.CONFIG_SOURCE_COLUMN: None,
            consts.CONFIG_TARGET_COLUMN: None,
            consts.CONFIG_FIELD_ALIAS: "count",
        },
        {
            consts.CONFIG_TYPE: "sum",
            consts.CONFIG_SOURCE_COLUMN: "int_type",
            consts.CONFIG_TARGET_COLUMN: "decimal_type",
            consts.CONFIG_FIELD_ALIAS: "compare_int_decimal",
        },
        {
            consts.CONFIG_TYPE: "sum",
            consts.CONFIG_SOURCE_COLUMN: "bignumeric_type",
            consts.CONFIG_TARGET_COLUMN: "bignumeric_type",
            consts.CONFIG_FIELD_ALIAS: "compare_bignumeric",
        },
    ],
    consts.CONFIG_GROUPED_COLUMNS: [],
    consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
    consts.CONFIG_FILTER_STATUS: None,
}

BQ_CONN_NAME = "bq-integration-test"
CLI_CONFIG_FILE = "example_test.yaml"
CLI_CONFIG_FILE_GCS = f"gs://{TEST_BUCKET}/system_test/example_test.yaml"

BQ_CONN_ARGS = [
    "connections",
    "add",
    "--connection-name",
    BQ_CONN_NAME,
    "BigQuery",
    "--project-id",
    PROJECT_ID,
]
CLI_STORE_COLUMN_ARGS_LOCAL = [
    "validate",
    "column",
    "--source-conn",
    BQ_CONN_NAME,
    "--target-conn",
    BQ_CONN_NAME,
    "--tables-list",
    "bigquery-public-data.new_york_citibike.citibike_trips",
    "--config-file",
    CLI_CONFIG_FILE,
]
CLI_STORE_COLUMN_ARGS_GCS = [
    "validate",
    "column",
    "--source-conn",
    BQ_CONN_NAME,
    "--target-conn",
    BQ_CONN_NAME,
    "--tables-list",
    "bigquery-public-data.new_york_citibike.citibike_trips",
    "--config-file",
    CLI_CONFIG_FILE_GCS,
]

EXPECTED_NUM_YAML_LINES = 25  # Expected number of lines for validation config generated by CLI_STORE_COLUMN_ARGS
CLI_CONFIGS_RUN_ARGS_LOCAL = ["configs", "run", "--config-file", CLI_CONFIG_FILE]
CLI_CONFIGS_RUN_ARGS_GCS = ["configs", "run", "--config-file", CLI_CONFIG_FILE_GCS]

CLI_WILDCARD_COLUMN_ARGS = [
    "validate",
    "column",
    "--source-conn",
    BQ_CONN_NAME,
    "--target-conn",
    BQ_CONN_NAME,
    "--tables-list",
    "bigquery-public-data.new_york_citibike.citibike_trips",
    "--sum",
    "*",
    "--wildcard-include-string-len",
    "--wildcard-include-timestamp",
    "--config-file",
    CLI_CONFIG_FILE,
]
EXPECTED_NUM_YAML_LINES_WILDCARD = 155

CLI_TIMESTAMP_MIN_MAX_ARGS = [
    "validate",
    "column",
    "--source-conn",
    BQ_CONN_NAME,
    "--target-conn",
    BQ_CONN_NAME,
    "--tables-list",
    "bigquery-public-data.san_francisco_bikeshare.bikeshare_trips",
    "--min",
    "start_date",
    "--max",
    "end_date",
    "--config-file",
    CLI_CONFIG_FILE,
]
EXPECTED_NUM_YAML_LINES_TIMESTAMP_MIN_MAX = 33

CLI_TIMESTAMP_SUM_AVG_BITXOR_ARGS = [
    "validate",
    "column",
    "--source-conn",
    BQ_CONN_NAME,
    "--target-conn",
    BQ_CONN_NAME,
    "--tables-list",
    "bigquery-public-data.san_francisco_bikeshare.bikeshare_trips",
    "--sum",
    "start_date",
    "--avg",
    "start_date",
    "--bit_xor",
    "start_date",
    "--config-file",
    CLI_CONFIG_FILE,
]
EXPECTED_NUM_YAML_LINES_TIMESTAMP_SUM_AVG_BITXOR = 53

CLI_BQ_DATETIME_SUM_AVG_BITXOR_ARGS = [
    "validate",
    "column",
    "--source-conn",
    BQ_CONN_NAME,
    "--target-conn",
    BQ_CONN_NAME,
    "--tables-list",
    "bigquery-public-data.new_york_citibike.citibike_stations",
    "--sum",
    "last_reported",
    "--avg",
    "last_reported",
    "--bit_xor",
    "last_reported",
    "--config-file",
    CLI_CONFIG_FILE,
]
EXPECTED_NUM_YAML_LINES_BQ_DATETIME_SUM_AVG_BITXOR = 53

CLI_FIND_TABLES_ARGS = [
    "find-tables",
    "--source-conn",
    BQ_CONN_NAME,
    "--target-conn",
    BQ_CONN_NAME,
    "--allowed-schemas",
    "pso_data_validator",
]

STRING_MATCH_RESULT = '{"schema_name": "pso_data_validator", "table_name": "results", "target_schema_name": "pso_data_validator", "target_table_name": "results"}'

EXPECTED_RANDOM_ROW_QUERY = """
SELECT
  t0.*
FROM (
  SELECT
    t1.`station_id`
  FROM `bigquery-public-data`.new_york_citibike.citibike_stations AS t1
) AS t0
ORDER BY
  RAND() ASC
LIMIT 10
""".strip()


TEST_JSON_VALIDATION_CONFIG = {
    consts.CONFIG_TYPE: "Column",
    consts.CONFIG_SOURCE_CONN_NAME: "mock-conn",
    consts.CONFIG_TARGET_CONN_NAME: "mock-conn",
    consts.CONFIG_TABLE_NAME: "dvt_core_types",
    consts.CONFIG_SCHEMA_NAME: "pso_data_validator",
    consts.CONFIG_TARGET_SCHEMA_NAME: "pso_data_validator",
    consts.CONFIG_TARGET_TABLE_NAME: "dvt_core_types",
    consts.CONFIG_LABELS: [],
    consts.CONFIG_THRESHOLD: 0.0,
    consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
    consts.CONFIG_RESULT_HANDLER: None,
    consts.CONFIG_RUN_ID: None,
    consts.CONFIG_FILTERS: [],
    consts.CONFIG_USE_RANDOM_ROWS: False,
    consts.CONFIG_RANDOM_ROW_BATCH_SIZE: None,
    consts.CONFIG_FILTER_STATUS: ["fail"],
    consts.CONFIG_AGGREGATES: [
        {
            consts.CONFIG_SOURCE_COLUMN: None,
            consts.CONFIG_TARGET_COLUMN: None,
            consts.CONFIG_FIELD_ALIAS: "count",
            consts.CONFIG_TYPE: "count",
        },
    ],
    consts.CONFIG_CASE_INSENSITIVE_MATCH: False,
    consts.CONFIG_ROW_CONCAT: None,
    consts.CONFIG_ROW_HASH: None,
}


@pytest.fixture(autouse=True)
def use_local_conn_home(monkeypatch, tmp_path):
    """Store connections in a local temp directory, unless a test sets its own."""
    monkeypatch.setenv(consts.ENV_DIRECTORY_VAR, str(tmp_path))


def test_count_validator():
    validator = data_validation.DataValidation(CONFIG_COUNT_VALID, verbose=True)
    df = validator.execute()

    count_value = df[df[consts.VALIDATION_NAME] == "count"]["source_agg_value"].values[
        0
    ]
    count_tripduration_value = df[df[consts.VALIDATION_NAME] == "count_tripduration"][
        "source_agg_value"
    ].values[0]
    avg_tripduration_value = df[df[consts.VALIDATION_NAME] == "avg_tripduration"][
        "source_agg_value"
    ].values[0]
    max_birth_year_value = df[df[consts.VALIDATION_NAME] == "max_birth_year"][
        "source_agg_value"
    ].values[0]
    min_birth_year_value = df[df[consts.VALIDATION_NAME] == "min_birth_year"][
        "source_agg_value"
    ].values[0]
    std_tripduration_value = df[df[consts.VALIDATION_NAME] == "std_tripduration"][
        "source_agg_value"
    ].values[0]

    assert float(count_value) > 0
    assert float(count_tripduration_value) > 0
    assert float(avg_tripduration_value) > 0
    assert float(max_birth_year_value) > 0
    assert float(min_birth_year_value) > 0
    assert float(std_tripduration_value) > 0
    assert (
        df[consts.SOURCE_AGG_VALUE].astype(float).sum()
        == df[consts.TARGET_AGG_VALUE].astype(float).sum()
    )


def test_grouped_count_validator():
    validator = data_validation.DataValidation(CONFIG_GROUPED_COUNT_VALID, verbose=True)
    df = validator.execute()
    rows = list(df[df[consts.VALIDATION_NAME] == "count"].iterrows())

    # Check that all partitions are unique.
    partitions = frozenset(df[consts.GROUP_BY_COLUMNS])
    assert len(rows) == len(partitions)
    assert len(rows) > 1
    assert (
        df[consts.SOURCE_AGG_VALUE].astype(float).sum()
        == df[consts.TARGET_AGG_VALUE].astype(float).sum()
    )

    for _, row in rows:
        assert float(row[consts.SOURCE_AGG_VALUE]) > 0
        assert row[consts.SOURCE_AGG_VALUE] == row[consts.TARGET_AGG_VALUE]


def test_numeric_types():
    validator = data_validation.DataValidation(CONFIG_NUMERIC_AGG_VALID, verbose=True)
    df = validator.execute()

    for validation in df.to_dict(orient="records"):
        assert float(validation["source_agg_value"]) == float(
            validation[consts.TARGET_AGG_VALUE]
        )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_cli_store_yaml_then_run_gcs(mock_conn, monkeypatch):
    """Test storing and retrieving validation YAMLs in GCS."""
    # Store BQ Connection in GCS
    monkeypatch.setenv(
        consts.ENV_DIRECTORY_VAR, f"gs://{TEST_BUCKET}/integration_tests/"
    )
    _store_bq_conn()

    # Build validation and store to file
    parser = cli_tools.configure_arg_parser()
    mock_args = parser.parse_args(CLI_STORE_COLUMN_ARGS_GCS)
    main.run(mock_args)

    # The number of lines is not significant, except that it represents
    # the exact file expected to be created.  Any change to this value
    # is likely to be a breaking change and must be assessed.
    validation_bytes = gcs_helper.read_file(CLI_CONFIG_FILE_GCS)
    yaml_file_str = validation_bytes.decode("utf-8")
    assert len(yaml_file_str.splitlines()) == EXPECTED_NUM_YAML_LINES

    # Run generated config using 'configs run' command
    run_config_args = parser.parse_args(CLI_CONFIGS_RUN_ARGS_GCS)
    config_file_path = cli_tools.get_arg_config_file(run_config_args)
    config_managers = config_runner.build_config_managers_from_yaml(
        run_config_args, config_file_path
    )
    validation_runner.run_validations(run_config_args, config_managers)


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_cli_store_yaml_then_run_local(mock_conn):
    """Test storing and retrieving validation YAML locally."""
    # Store BQ Connection
    _store_bq_conn()

    # Build validation and store to file
    parser = cli_tools.configure_arg_parser()
    mock_args = parser.parse_args(CLI_STORE_COLUMN_ARGS_LOCAL)
    main.run(mock_args)

    yaml_file_path = CLI_CONFIG_FILE
    with open(yaml_file_path, "r") as yaml_file:
        # The number of lines is not significant, except that it represents
        # the exact file expected to be created.  Any change to this value
        # is likely to be a breaking change and must be assessed.
        assert len(yaml_file.readlines()) == EXPECTED_NUM_YAML_LINES

    # Run generated config using 'configs run' command
    run_config_args = parser.parse_args(CLI_CONFIGS_RUN_ARGS_LOCAL)
    config_file_path = cli_tools.get_arg_config_file(run_config_args)
    config_managers = config_runner.build_config_managers_from_yaml(
        run_config_args, config_file_path
    )
    validation_runner.run_validations(run_config_args, config_managers)

    os.remove(yaml_file_path)


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_cli_store_yaml_then_run_directory_gcs(mock_conn):
    """Test storing, retrieving, and executing two validation YAMLs in a provided GCS directory path."""
    bucket_name = f"gs://{TEST_BUCKET}"
    yaml_file_name1 = "system_test/test_dir/example_dir1.yaml"
    yaml_file_name2 = "system_test/test_dir/example_dir2.yaml"

    # Build validations and store in GCS directory
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "validate",
            "column",
            "-sc=mock-conn",
            "-tc=mock-conn",
            "-tbls=bigquery-public-data.new_york_citibike.citibike_trips",
            f"--config-file={bucket_name}/{yaml_file_name1}",
        ]
    )
    main.run(args)

    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "validate",
            "column",
            "-sc=mock-conn",
            "-tc=mock-conn",
            "-tbls=bigquery-public-data.new_york_citibike.citibike_trips",
            f"--config-file={bucket_name}/{yaml_file_name2}",
        ]
    )
    main.run(args)

    # Run generated config using 'configs run --config-dir' command
    run_config_args = parser.parse_args(
        [
            "configs",
            "run",
            "--config-dir",
            f"gs://{TEST_BUCKET}/system_test/test_dir",
        ]
    )
    config_runner.config_runner(run_config_args)

    # Clean up
    bucket = gcs_helper.get_gcs_bucket(bucket_name)
    bucket.blob(yaml_file_name1).delete()
    bucket.blob(yaml_file_name2).delete()


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_cli_store_yaml_then_run_directory_local(mock_conn):
    """Test storing, retrieving, and executing two validation YAMLs in a provided local directory path."""
    yaml_file_name1 = "./tmp_test_dir_dvt/example_test_dir1.yaml"
    yaml_file_name2 = "./tmp_test_dir_dvt/example_test_dir2.yaml"

    # Build validations and store in local directory
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "validate",
            "column",
            "-sc=mock-conn",
            "-tc=mock-conn",
            "-tbls=bigquery-public-data.new_york_citibike.citibike_trips",
            f"--config-file={yaml_file_name1}",
        ]
    )
    main.run(args)

    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "validate",
            "column",
            "-sc=mock-conn",
            "-tc=mock-conn",
            "-tbls=bigquery-public-data.new_york_citibike.citibike_trips",
            f"--config-file={yaml_file_name2}",
        ]
    )
    main.run(args)

    # Run generated config using 'configs run --config-dir' command
    run_config_args = parser.parse_args(
        [
            "configs",
            "run",
            "--config-dir",
            "./tmp_test_dir_dvt/",
        ]
    )
    config_runner.config_runner(run_config_args)

    # Clean up
    os.remove(yaml_file_name1)
    os.remove(yaml_file_name2)
    os.removedirs("./tmp_test_dir_dvt/")


def test_wildcard_column_agg_yaml():
    """Test storing column validation YAML with string and timestamp fields."""
    _test_cli_yaml_local_runner(
        CLI_WILDCARD_COLUMN_ARGS, EXPECTED_NUM_YAML_LINES_WILDCARD
    )


def test_timestamp_min_max_column_agg_yaml():
    """Test storing column validation YAML with timestamp fields for min, max aggregations."""
    _test_cli_yaml_local_runner(
        CLI_TIMESTAMP_MIN_MAX_ARGS, EXPECTED_NUM_YAML_LINES_TIMESTAMP_MIN_MAX
    )


def test_timestamp_sum_avg_bitxor_column_agg_yaml():
    """Test storing column validation YAML with timestamp fields for sum, avg, bit_xor aggregations."""
    _test_cli_yaml_local_runner(
        CLI_TIMESTAMP_SUM_AVG_BITXOR_ARGS,
        EXPECTED_NUM_YAML_LINES_TIMESTAMP_SUM_AVG_BITXOR,
    )


def test_bq_datetime_sum_avg_bitxor_column_agg_yaml():
    """Test storing column validation YAML with datetime fields for sum, avg, bit_xor aggregations, which are cast to timestamp when using the BigQuery client."""
    _test_cli_yaml_local_runner(
        CLI_BQ_DATETIME_SUM_AVG_BITXOR_ARGS,
        EXPECTED_NUM_YAML_LINES_BQ_DATETIME_SUM_AVG_BITXOR,
    )


def _test_cli_yaml_local_runner(cli_args, num_yaml_lines):
    """Test storing column validation YAML."""
    # Store BQ Connection
    _store_bq_conn()

    # Build validation and store to file
    parser = cli_tools.configure_arg_parser()
    mock_args = parser.parse_args(cli_args)
    main.run(mock_args)

    yaml_file_path = CLI_CONFIG_FILE
    with open(yaml_file_path, "r") as yaml_file:
        assert len(yaml_file.readlines()) == num_yaml_lines

    os.remove(yaml_file_path)


def test_timestamp_aggs():
    validator = data_validation.DataValidation(CONFIG_TIMESTAMP_AGGS)
    df = validator.execute()
    for validation in df.to_dict(orient="records"):
        assert validation["source_agg_value"] == validation[consts.TARGET_AGG_VALUE]


def test_cli_find_tables():
    _store_bq_conn()

    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(CLI_FIND_TABLES_ARGS)
    tables_json = find_tables.find_tables_using_string_matching(args)
    assert isinstance(tables_json, str)
    assert STRING_MATCH_RESULT in tables_json


def _store_bq_conn():
    parser = cli_tools.configure_arg_parser()
    mock_args = parser.parse_args(BQ_CONN_ARGS)
    main.run_connections(mock_args)


def test_random_row_query_builder():
    """Test random row query builder for BigQuery."""
    bq_client = clients.get_data_client(BQ_CONN)
    row_query_builder = random_row_builder.RandomRowBuilder(["station_id"], 10)
    query = row_query_builder.compile(
        bq_client,
        "bigquery-public-data.new_york_citibike",
        "citibike_stations",
        QueryBuilder([], [], [], [], [], None),
    )

    random_rows = bq_client.to_pyarrow(query)

    assert query.compile() == EXPECTED_RANDOM_ROW_QUERY
    assert random_rows.num_rows == 10
    assert random_rows["station_id"].to_pylist() != [
        4683,
        4676,
        4675,
        4674,
        4673,
        4671,
        4670,
        4666,
        4665,
        4664,
    ]


def test_bigquery_row():
    """Test BigQuery row-level validation config with various data types."""
    config_row_valid = {
        consts.CONFIG_SOURCE_CONN: BQ_CONN,
        consts.CONFIG_TARGET_CONN: BQ_CONN,
        # Validation Type
        consts.CONFIG_TYPE: "Row",
        # Configuration Required Depending on Validator Type
        consts.CONFIG_SCHEMA_NAME: "pso-kokoro-resources.pso_data_validator",
        consts.CONFIG_TABLE_NAME: "test_data_types_bq_row",
        consts.CONFIG_COMPARISON_FIELDS: [
            {
                "source_column": "hash__all",
                "target_column": "hash__all",
                "field_alias": "hash__all",
                "cast": None,
            }
        ],
        consts.CONFIG_CALCULATED_FIELDS: [
            {
                "source_calculated_columns": ["string_col"],
                "target_calculated_columns": ["string_col"],
                "field_alias": "cast__string_col",
                "type": consts.CALC_FIELD_CAST,
                "depth": 0,
            },
            {
                "source_calculated_columns": ["integer_col"],
                "target_calculated_columns": ["integer_col"],
                "field_alias": "cast__integer_col",
                "type": consts.CALC_FIELD_CAST,
                "depth": 0,
            },
            {
                "source_calculated_columns": ["float_col"],
                "target_calculated_columns": ["float_col"],
                "field_alias": "cast__float_col",
                "type": consts.CALC_FIELD_CAST,
                "depth": 0,
            },
            {
                "source_calculated_columns": ["numeric_col"],
                "target_calculated_columns": ["numeric_col"],
                "field_alias": "cast__numeric_col",
                "type": consts.CALC_FIELD_CAST,
                "depth": 0,
            },
            {
                "source_calculated_columns": ["big_numeric_col"],
                "target_calculated_columns": ["big_numeric_col"],
                "field_alias": "cast__big_numeric_col",
                "type": consts.CALC_FIELD_CAST,
                "depth": 0,
            },
            {
                "source_calculated_columns": ["timestamp_col"],
                "target_calculated_columns": ["timestamp_col"],
                "field_alias": "cast__timestamp_col",
                "type": consts.CALC_FIELD_CAST,
                "depth": 0,
            },
            {
                "source_calculated_columns": ["date_col"],
                "target_calculated_columns": ["date_col"],
                "field_alias": "cast__date_col",
                "type": consts.CALC_FIELD_CAST,
                "depth": 0,
            },
            {
                "source_calculated_columns": ["cast__string_col"],
                "target_calculated_columns": ["cast__string_col"],
                "field_alias": "ifnull__cast__string_col",
                "type": consts.CALC_FIELD_IFNULL,
                "depth": 1,
            },
            {
                "source_calculated_columns": ["cast__integer_col"],
                "target_calculated_columns": ["cast__integer_col"],
                "field_alias": "ifnull__cast__integer_col",
                "type": consts.CALC_FIELD_IFNULL,
                "depth": 1,
            },
            {
                "source_calculated_columns": ["cast__float_col"],
                "target_calculated_columns": ["cast__float_col"],
                "field_alias": "ifnull__cast__float_col",
                "type": consts.CALC_FIELD_IFNULL,
                "depth": 1,
            },
            {
                "source_calculated_columns": ["cast__numeric_col"],
                "target_calculated_columns": ["cast__numeric_col"],
                "field_alias": "ifnull__cast__numeric_col",
                "type": consts.CALC_FIELD_IFNULL,
                "depth": 1,
            },
            {
                "source_calculated_columns": ["cast__big_numeric_col"],
                "target_calculated_columns": ["cast__big_numeric_col"],
                "field_alias": "ifnull__cast__big_numeric_col",
                "type": consts.CALC_FIELD_IFNULL,
                "depth": 1,
            },
            {
                "source_calculated_columns": ["cast__timestamp_col"],
                "target_calculated_columns": ["cast__timestamp_col"],
                "field_alias": "ifnull__cast__timestamp_col",
                "type": consts.CALC_FIELD_IFNULL,
                "depth": 1,
            },
            {
                "source_calculated_columns": ["cast__date_col"],
                "target_calculated_columns": ["cast__date_col"],
                "field_alias": "ifnull__cast__date_col",
                "type": consts.CALC_FIELD_IFNULL,
                "depth": 1,
            },
            {
                "source_calculated_columns": ["ifnull__cast__string_col"],
                "target_calculated_columns": ["ifnull__cast__string_col"],
                "field_alias": "rstrip__ifnull__cast__string_col",
                "type": consts.CALC_FIELD_RSTRIP,
                "depth": 2,
            },
            {
                "source_calculated_columns": ["ifnull__cast__integer_col"],
                "target_calculated_columns": ["ifnull__cast__integer_col"],
                "field_alias": "rstrip__ifnull__cast__integer_col",
                "type": consts.CALC_FIELD_RSTRIP,
                "depth": 2,
            },
            {
                "source_calculated_columns": ["ifnull__cast__float_col"],
                "target_calculated_columns": ["ifnull__cast__float_col"],
                "field_alias": "rstrip__ifnull__cast__float_col",
                "type": consts.CALC_FIELD_RSTRIP,
                "depth": 2,
            },
            {
                "source_calculated_columns": ["ifnull__cast__numeric_col"],
                "target_calculated_columns": ["ifnull__cast__numeric_col"],
                "field_alias": "rstrip__ifnull__cast__numeric_col",
                "type": consts.CALC_FIELD_RSTRIP,
                "depth": 2,
            },
            {
                "source_calculated_columns": ["ifnull__cast__big_numeric_col"],
                "target_calculated_columns": ["ifnull__cast__big_numeric_col"],
                "field_alias": "rstrip__ifnull__cast__big_numeric_col",
                "type": consts.CALC_FIELD_RSTRIP,
                "depth": 2,
            },
            {
                "source_calculated_columns": ["ifnull__cast__timestamp_col"],
                "target_calculated_columns": ["ifnull__cast__timestamp_col"],
                "field_alias": "rstrip__ifnull__cast__timestamp_col",
                "type": consts.CALC_FIELD_RSTRIP,
                "depth": 2,
            },
            {
                "source_calculated_columns": ["ifnull__cast__date_col"],
                "target_calculated_columns": ["ifnull__cast__date_col"],
                "field_alias": "rstrip__ifnull__cast__date_col",
                "type": consts.CALC_FIELD_RSTRIP,
                "depth": 2,
            },
            {
                "source_calculated_columns": ["rstrip__ifnull__cast__string_col"],
                "target_calculated_columns": ["rstrip__ifnull__cast__string_col"],
                "field_alias": "upper__rstrip__ifnull__cast__string_col",
                "type": consts.CALC_FIELD_UPPER,
                "depth": 3,
            },
            {
                "source_calculated_columns": ["rstrip__ifnull__cast__integer_col"],
                "target_calculated_columns": ["rstrip__ifnull__cast__integer_col"],
                "field_alias": "upper__rstrip__ifnull__cast__integer_col",
                "type": consts.CALC_FIELD_UPPER,
                "depth": 3,
            },
            {
                "source_calculated_columns": ["rstrip__ifnull__cast__float_col"],
                "target_calculated_columns": ["rstrip__ifnull__cast__float_col"],
                "field_alias": "upper__rstrip__ifnull__cast__float_col",
                "type": consts.CALC_FIELD_UPPER,
                "depth": 3,
            },
            {
                "source_calculated_columns": ["rstrip__ifnull__cast__numeric_col"],
                "target_calculated_columns": ["rstrip__ifnull__cast__numeric_col"],
                "field_alias": "upper__rstrip__ifnull__cast__numeric_col",
                "type": consts.CALC_FIELD_UPPER,
                "depth": 3,
            },
            {
                "source_calculated_columns": ["rstrip__ifnull__cast__big_numeric_col"],
                "target_calculated_columns": ["rstrip__ifnull__cast__big_numeric_col"],
                "field_alias": "upper__rstrip__ifnull__cast__big_numeric_col",
                "type": consts.CALC_FIELD_UPPER,
                "depth": 3,
            },
            {
                "source_calculated_columns": ["rstrip__ifnull__cast__timestamp_col"],
                "target_calculated_columns": ["rstrip__ifnull__cast__timestamp_col"],
                "field_alias": "upper__rstrip__ifnull__cast__timestamp_col",
                "type": consts.CALC_FIELD_UPPER,
                "depth": 3,
            },
            {
                "source_calculated_columns": ["rstrip__ifnull__cast__date_col"],
                "target_calculated_columns": ["rstrip__ifnull__cast__date_col"],
                "field_alias": "upper__rstrip__ifnull__cast__date_col",
                "type": consts.CALC_FIELD_UPPER,
                "depth": 3,
            },
            {
                "source_calculated_columns": [
                    "upper__rstrip__ifnull__cast__string_col",
                    "upper__rstrip__ifnull__cast__integer_col",
                    "upper__rstrip__ifnull__cast__float_col",
                    "upper__rstrip__ifnull__cast__numeric_col",
                    "upper__rstrip__ifnull__cast__big_numeric_col",
                    "upper__rstrip__ifnull__cast__timestamp_col",
                    "upper__rstrip__ifnull__cast__date_col",
                ],
                "target_calculated_columns": [
                    "upper__rstrip__ifnull__cast__string_col",
                    "upper__rstrip__ifnull__cast__integer_col",
                    "upper__rstrip__ifnull__cast__float_col",
                    "upper__rstrip__ifnull__cast__numeric_col",
                    "upper__rstrip__ifnull__cast__big_numeric_col",
                    "upper__rstrip__ifnull__cast__timestamp_col",
                    "upper__rstrip__ifnull__cast__date_col",
                ],
                "field_alias": "concat__all",
                "type": consts.CALC_FIELD_CONCAT,
                "depth": 4,
            },
            {
                "source_calculated_columns": ["concat__all"],
                "target_calculated_columns": ["concat__all"],
                "field_alias": "hash__all",
                "type": consts.CALC_FIELD_HASH,
                "depth": 5,
            },
        ],
        consts.CONFIG_PRIMARY_KEYS: [
            {
                "source_column": "string_col",
                "target_column": "string_col",
                "field_alias": "string_col",
                "cast": None,
            }
        ],
        consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
    }

    data_validator = data_validation.DataValidation(
        config_row_valid,
        verbose=False,
    )
    df = data_validator.execute()

    assert df["source_agg_value"][0] == df[consts.TARGET_AGG_VALUE][0]


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_custom_query(mock_conn):
    """Test custom query validation config with row-level comparison."""
    SAMPLE_CUSTOMQUERY_CONFIG = {
        "type": "Custom-query",
        "source_conn_name": "mock-conn",
        "target_conn_name": "mock-conn",
        "table_name": None,
        "schema_name": None,
        "target_schema_name": None,
        "target_table_name": None,
        "labels": [],
        "threshold": 0.0,
        "format": consts.FORMAT_TYPE_TABLE,
        "result_handler": None,
        "filters": [],
        "use_random_rows": False,
        "random_row_batch_size": None,
        "filter_status": None,
        "custom_query_type": "row",
        "source_query": "select object_id,faa_identifier from bigquery-public-data.faa.us_airports limit 100",
        "target_query": "select object_id,faa_identifier from bigquery-public-data.faa.us_airports limit 100",
        "comparison_fields": [
            {
                "source_column": "hash__all",
                "target_column": "hash__all",
                "field_alias": "hash__all",
                "cast": None,
            }
        ],
        "calculated_fields": [
            {
                "source_calculated_columns": ["object_id"],
                "target_calculated_columns": ["object_id"],
                "field_alias": "cast__object_id",
                "type": consts.CALC_FIELD_CAST,
                "depth": 0,
            },
            {
                "source_calculated_columns": ["faa_identifier"],
                "target_calculated_columns": ["faa_identifier"],
                "field_alias": "cast__faa_identifier",
                "type": consts.CALC_FIELD_CAST,
                "depth": 0,
            },
            {
                "source_calculated_columns": ["cast__object_id"],
                "target_calculated_columns": ["cast__object_id"],
                "field_alias": "ifnull__cast__object_id",
                "type": consts.CALC_FIELD_IFNULL,
                "depth": 1,
            },
            {
                "source_calculated_columns": ["cast__faa_identifier"],
                "target_calculated_columns": ["cast__faa_identifier"],
                "field_alias": "ifnull__cast__faa_identifier",
                "type": consts.CALC_FIELD_IFNULL,
                "depth": 1,
            },
            {
                "source_calculated_columns": ["ifnull__cast__object_id"],
                "target_calculated_columns": ["ifnull__cast__object_id"],
                "field_alias": "rstrip__ifnull__cast__object_id",
                "type": consts.CALC_FIELD_RSTRIP,
                "depth": 2,
            },
            {
                "source_calculated_columns": ["ifnull__cast__faa_identifier"],
                "target_calculated_columns": ["ifnull__cast__faa_identifier"],
                "field_alias": "rstrip__ifnull__cast__faa_identifier",
                "type": consts.CALC_FIELD_RSTRIP,
                "depth": 2,
            },
            {
                "source_calculated_columns": ["rstrip__ifnull__cast__object_id"],
                "target_calculated_columns": ["rstrip__ifnull__cast__object_id"],
                "field_alias": "upper__rstrip__ifnull__cast__object_id",
                "type": consts.CALC_FIELD_UPPER,
                "depth": 3,
            },
            {
                "source_calculated_columns": ["rstrip__ifnull__cast__faa_identifier"],
                "target_calculated_columns": ["rstrip__ifnull__cast__faa_identifier"],
                "field_alias": "upper__rstrip__ifnull__cast__faa_identifier",
                "type": consts.CALC_FIELD_UPPER,
                "depth": 3,
            },
            {
                "source_calculated_columns": [
                    "upper__rstrip__ifnull__cast__object_id",
                    "upper__rstrip__ifnull__cast__faa_identifier",
                ],
                "target_calculated_columns": [
                    "upper__rstrip__ifnull__cast__object_id",
                    "upper__rstrip__ifnull__cast__faa_identifier",
                ],
                "field_alias": "concat__all",
                "type": consts.CALC_FIELD_CONCAT,
                "depth": 4,
            },
            {
                "source_calculated_columns": ["concat__all"],
                "target_calculated_columns": ["concat__all"],
                "field_alias": "hash__all",
                "type": consts.CALC_FIELD_HASH,
                "depth": 5,
            },
        ],
        "primary_keys": [
            {
                "source_column": "object_id",
                "target_column": "object_id",
                "field_alias": "object_id",
                "cast": None,
            }
        ],
    }

    client = data_validation.DataValidation(SAMPLE_CUSTOMQUERY_CONFIG)
    result_df = client.execute()
    assert result_df.source_agg_value.equals(result_df.target_agg_value)


# Expected result from partitioning table on 3 keys, 9 partitions
EXPECTED_PARTITION_FILTER = [
    [
        " ( quarter_id <> 1111 ) AND ( ( `course_id` < 'ALG001' ) OR ( ( `course_id` = 'ALG001' ) AND ( ( `quarter_id` < 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` < CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` < TRUE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'ALG001' ) OR ( ( `course_id` = 'ALG001' ) AND ( ( `quarter_id` > 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` > CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` >= TRUE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'ALG002  t0.' ) OR ( ( `course_id` = 'ALG002  t0.' ) AND ( ( `quarter_id` < 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` < CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` < TRUE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'ALG002  t0.' ) OR ( ( `course_id` = 'ALG002  t0.' ) AND ( ( `quarter_id` > 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` > CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` >= TRUE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'ALG003' ) OR ( ( `course_id` = 'ALG003' ) AND ( ( `quarter_id` < 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` < CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` < FALSE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'ALG003' ) OR ( ( `course_id` = 'ALG003' ) AND ( ( `quarter_id` > 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` > CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` >= FALSE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'ALG004' ) OR ( ( `course_id` = 'ALG004' ) AND ( ( `quarter_id` < 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` < CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` < FALSE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'ALG004' ) OR ( ( `course_id` = 'ALG004' ) AND ( ( `quarter_id` > 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` > CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` >= FALSE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'St. Edward\\'\\'s' ) OR ( ( `course_id` = 'St. Edward\\'\\'s' ) AND ( ( `quarter_id` < 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` < CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` < TRUE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'St. Edward\\'\\'s' ) OR ( ( `course_id` = 'St. Edward\\'\\'s' ) AND ( ( `quarter_id` > 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` > CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` >= TRUE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'St. John\\'\\'s' ) OR ( ( `course_id` = 'St. John\\'\\'s' ) AND ( ( `quarter_id` < 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` < CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` < TRUE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'St. John\\'\\'s' ) OR ( ( `course_id` = 'St. John\\'\\'s' ) AND ( ( `quarter_id` > 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` > CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` >= TRUE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'St. Jude\\'\\'s' ) OR ( ( `course_id` = 'St. Jude\\'\\'s' ) AND ( ( `quarter_id` < 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` < CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` < FALSE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'St. Jude\\'\\'s' ) OR ( ( `course_id` = 'St. Jude\\'\\'s' ) AND ( ( `quarter_id` > 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` > CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` >= FALSE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'St. Paul\\'\\'s' ) OR ( ( `course_id` = 'St. Paul\\'\\'s' ) AND ( ( `quarter_id` < 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` < CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` < FALSE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'St. Paul\\'\\'s' ) OR ( ( `course_id` = 'St. Paul\\'\\'s' ) AND ( ( `quarter_id` > 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` > CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` >= FALSE ) ) ) ) ) ) ) ) )",
    ],
    [
        " ( quarter_id <> 1111 ) AND ( ( `course_id` < 'ALG001' ) OR ( ( `course_id` = 'ALG001' ) AND ( ( `quarter_id` < 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` < CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` < TRUE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'ALG001' ) OR ( ( `course_id` = 'ALG001' ) AND ( ( `quarter_id` > 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` > CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` >= TRUE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'ALG002  t0.' ) OR ( ( `course_id` = 'ALG002  t0.' ) AND ( ( `quarter_id` < 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` < CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` < TRUE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'ALG002  t0.' ) OR ( ( `course_id` = 'ALG002  t0.' ) AND ( ( `quarter_id` > 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` > CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` >= TRUE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'ALG003' ) OR ( ( `course_id` = 'ALG003' ) AND ( ( `quarter_id` < 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` < CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` < FALSE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'ALG003' ) OR ( ( `course_id` = 'ALG003' ) AND ( ( `quarter_id` > 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` > CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` >= FALSE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'ALG004' ) OR ( ( `course_id` = 'ALG004' ) AND ( ( `quarter_id` < 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` < CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` < FALSE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'ALG004' ) OR ( ( `course_id` = 'ALG004' ) AND ( ( `quarter_id` > 5678 ) OR ( ( `quarter_id` = 5678 ) AND ( ( `recd_timestamp` > CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('2023-08-23' AS DATE) ) OR ( ( `registration_date` = CAST('2023-08-23' AS DATE) ) AND ( `approved` >= FALSE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'St. Edward\\'\\'s' ) OR ( ( `course_id` = 'St. Edward\\'\\'s' ) AND ( ( `quarter_id` < 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` < CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` < TRUE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'St. Edward\\'\\'s' ) OR ( ( `course_id` = 'St. Edward\\'\\'s' ) AND ( ( `quarter_id` > 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` > CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` >= TRUE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'St. John\\'\\'s' ) OR ( ( `course_id` = 'St. John\\'\\'s' ) AND ( ( `quarter_id` < 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` < CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` < TRUE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'St. John\\'\\'s' ) OR ( ( `course_id` = 'St. John\\'\\'s' ) AND ( ( `quarter_id` > 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` > CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-26 16:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` >= TRUE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'St. Jude\\'\\'s' ) OR ( ( `course_id` = 'St. Jude\\'\\'s' ) AND ( ( `quarter_id` < 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` < CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` < FALSE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'St. Jude\\'\\'s' ) OR ( ( `course_id` = 'St. Jude\\'\\'s' ) AND ( ( `quarter_id` > 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` > CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` >= FALSE ) ) ) ) ) ) ) ) ) AND ( ( `course_id` < 'St. Paul\\'\\'s' ) OR ( ( `course_id` = 'St. Paul\\'\\'s' ) AND ( ( `quarter_id` < 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` < CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` < CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` < FALSE ) ) ) ) ) ) ) ) )",
        " ( quarter_id <> 1111 ) AND ( ( `course_id` > 'St. Paul\\'\\'s' ) OR ( ( `course_id` = 'St. Paul\\'\\'s' ) AND ( ( `quarter_id` > 1234 ) OR ( ( `quarter_id` = 1234 ) AND ( ( `recd_timestamp` > CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) OR ( ( `recd_timestamp` = CAST('2023-08-27 15:00:00+00:00' AS TIMESTAMP) ) AND ( ( `registration_date` > CAST('1969-07-20' AS DATE) ) OR ( ( `registration_date` = CAST('1969-07-20' AS DATE) ) AND ( `approved` >= FALSE ) ) ) ) ) ) ) ) )",
    ],
]


@pytest.mark.parametrize(
    "rows_per_partition,expected_partition_sizes",
    [(10, [10, 10, 10, 2]), (8, [8, 8, 8, 8]), (32, [32])],
)
@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_generate_partitions_rows_per_partition(
    mock_conn, rows_per_partition, expected_partition_sizes
):
    partition_table_test(
        partition_num=None,
        rows_per_partition=rows_per_partition,
        expected_partition_count=len(expected_partition_sizes),
        expected_partition_sizes=expected_partition_sizes,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_generate_partitions(mock_conn, tmp_path: pathlib.Path):
    """Test generate partitions on BigQuery, first on table, then on custom query"""
    partition_table_test(
        EXPECTED_PARTITION_FILTER,
    )
    partition_query_test(
        EXPECTED_PARTITION_FILTER,
        tmp_path,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_generate_partitions_large_decimal_pk(mock_conn, tmp_path: pathlib.Path):
    """Test generate partitions on BigQuery with a large decimal primary key."""
    expected_filter = [
        [
            " `id` < CAST('323456789012345678901234567890' AS BIGNUMERIC)",
            " `id` >= CAST('323456789012345678901234567890' AS BIGNUMERIC)",
        ],
        [
            " `id` < CAST('323456789012345678901234567890' AS BIGNUMERIC)",
            " `id` >= CAST('323456789012345678901234567890' AS BIGNUMERIC)",
        ],
    ]
    partition_table_test(
        expected_filter,
        pk="id",
        tables="pso_data_validator.dvt_large_decimals",
        filters=None,
        partition_num=2,
        parts_per_file=2,
    )
    large_decimal_partition_test(tmp_path)


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_bigquery_dry_run(mock_conn, capsys):
    """Test BigQuery dry run mode and validate the generated SQL."""
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "validate",
            "row",
            "-sc=mock-conn",
            "-tc=mock-conn",
            "-tbls=pso_data_validator.dvt_core_types",
            "--primary-keys=id",
            "--hash=col_string",
        ]
    )
    config_managers = main.build_config_managers_from_args(args)
    assert len(config_managers) == 1
    validation_runner.run_validation(config_managers[0], dry_run=True)
    out, err = capsys.readouterr()
    assert err == ""
    dry_run = json.loads(out)
    assert (
        dry_run["source_query"]
        == f"WITH t0 AS (\n  SELECT\n    t5.*,\n    t5.`col_string` AS `cast__col_string`\n  FROM `{PROJECT_ID}`.pso_data_validator.dvt_core_types AS t5\n), t1 AS (\n  SELECT\n    t0.*,\n    coalesce(t0.`cast__col_string`, 'DEFAULT_REPLACEMENT_STRING') AS `ifnull__cast__col_string`\n  FROM t0\n), t2 AS (\n  SELECT\n    t1.*,\n    rtrim(t1.`ifnull__cast__col_string`) AS `rstrip__ifnull__cast__col_string`\n  FROM t1\n), t3 AS (\n  SELECT\n    t2.*,\n    ARRAY_TO_STRING([t2.`rstrip__ifnull__cast__col_string`], '') AS `concat__all`\n  FROM t2\n)\nSELECT\n  t4.`hash__all`,\n  t4.`id`\nFROM (\n  SELECT\n    t3.*,\n    TO_HEX(SHA256(t3.`concat__all`)) AS `hash__all`\n  FROM t3\n) AS t4"
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_bigquery_exclude_columns_row_hash_dry_run(mock_conn, capsys):
    """Test BigQuery dry run mode with --exclude-columns and validate the generated SQL.

    The code being tested is not BigQuery specific therefore we do not need this in other test files.
    """
    exclude_columns_test(capsys)


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_bigquery_exclude_columns_row_concat_dry_run(mock_conn, capsys):
    """Test BigQuery dry run mode with --exclude-columns and validate the generated SQL.

    The code being tested is not BigQuery specific therefore we do not need this in other test files.
    """
    exclude_columns_test(capsys, column_arg="concat")


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_bigquery_exclude_columns_row_comp_fields_dry_run(mock_conn, capsys):
    """Test BigQuery dry run mode with --exclude-columns and validate the generated SQL.

    The code being tested is not BigQuery specific therefore we do not need this in other test files.
    """
    exclude_columns_test(capsys, column_arg="comparison-fields")


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_bigquery_exclude_columns_column_count_dry_run(mock_conn, capsys):
    """Test BigQuery dry run mode with --exclude-columns and validate the generated SQL.

    The code being tested is not BigQuery specific therefore we do not need this in other test files.
    """
    exclude_columns_test(capsys, validation_type="column", column_arg="count")


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_bigquery_exclude_columns_column_sum_dry_run(mock_conn, capsys):
    """Test BigQuery dry run mode with --exclude-columns and validate the generated SQL.

    The code being tested is not BigQuery specific therefore we do not need this in other test files.
    """
    exclude_columns_test(capsys, validation_type="column", column_arg="sum")


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_schema_validation_core_types(mock_conn):
    """BigQuery to BigQuery dvt_core_types schema validation"""
    schema_validation_test(
        tables="pso_data_validator.dvt_core_types",
        tc="mock-conn",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_schema_validation_bool(mock_conn):
    """BigQuery to BigQuery dvt_bool schema validation"""
    schema_validation_test(tables="pso_data_validator.dvt_bool", tc="mock-conn")


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_column_validation_core_types(mock_conn):
    """BigQuery to BigQuery dvt_core_types column validation"""
    cols = "col_int8,col_int16,col_int32,col_int64,col_dec_20,col_dec_38,col_dec_10_2,col_float64,col_varchar_30,col_char_2,col_string,col_date,col_datetime,col_tstz"
    column_validation_test(
        tc="mock-conn",
        filters="id>0 AND col_int8>0",
        grouped_columns="col_varchar_30",
        sum_cols=cols,
        min_cols=cols,
        max_cols=cols,
        avg_cols=cols,
        std_cols=cols,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_row_validation_core_types(mock_conn):
    """BigQuery to BigQuery dvt_core_types row validation"""
    row_validation_test(
        tc="mock-conn",
        hash="*",
        filters="id>0 AND col_int8>0",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_row_validation_core_types_auto_pks(mock_conn):
    """Test auto population of -pks from BigQuery - expect an exception.

    Expects:
      ValueError: --primary-keys argument is required for this validation
    """
    with pytest.raises(exceptions.BuildConfigException):
        row_validation_test(
            tc="mock-conn",
            hash="col_int8,col_int16",
            primary_keys=None,
        )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_custom_query_validation_core_types(mock_conn):
    """BigQuery to BigQuery dvt_core_types custom-query validation"""
    custom_query_validation_test(
        tc="mock-conn", count_cols="*", grouped_columns="col_varchar_30"
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_column_validation_convert_config_to_json(mock_conn):
    """Test converting column validation parameters to a JSON config file"""
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "validate",
            "column",
            "-sc=mock-conn",
            "-tc=mock-conn",
            "-tbls=pso_data_validator.dvt_core_types",
            "--filter-status=fail",
            "--config-file-json=bq-column-validation.json",
        ]
    )
    config_managers = main.build_config_managers_from_args(args)
    assert len(config_managers) == 1

    json_config = main.convert_config_to_json(config_managers)
    # Assert structure
    assert json_config == TEST_JSON_VALIDATION_CONFIG
    # Ensure that raw connection info is not in the JSON anywhere.
    assert consts.SOURCE_TYPE not in str(json_config)

    # Ensure that the final validation executes successfully using the converted JSON config
    data_validator = data_validation.DataValidation(json_config, verbose=False)
    _ = data_validator.execute()
    # If we get to here then there was no exception, meaning the JSON was valid.


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_row_validation_many_columns(mock_conn):
    """BigQuery dvt_many_cols row validation.
    This is testing many columns logic for --hash, there's a Teradata test for --concat.
    """
    row_validation_many_columns_test()


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_custom_query_row_validation_many_columns(mock_conn):
    """BigQuery dvt_many_cols custom-query row validation.
    This is testing many columns logic for --hash, there's a Teradata test for --concat.
    """
    row_validation_many_columns_test(validation_type="custom-query")


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_schema_validation_identifiers(mock_conn):
    """Test schema validation on a table with special characters in table and column names."""
    schema_validation_test(
        tables="pso_data_validator.dvt-identifier___",
        tc="mock-conn",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_column_validation_identifiers(mock_conn):
    """Test column validation on a table with special characters in table and column names."""
    pytest.skip("Skipping test_column_validation_identifiers because of issue-1271")
    column_validation_test(
        tc="mock-conn",
        tables="pso_data_validator.dvt-identifier___",
        filters="'col#hash' IS NOT NULL",
        count_cols="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_row_validation_identifiers(mock_conn):
    """Test row validation on a table with special characters in table and column names."""
    pytest.skip("Skipping test_row_validation_identifiers because of issue-1271")
    row_validation_test(
        tables="pso_data_validator.dvt-identifier___",
        tc="mock-conn",
        hash="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_schema_validation_reserved_words(mock_conn):
    """Test schema validation on a table with reserved words in column names."""
    schema_validation_test(
        tables="pso_data_validator.dvt_reserved_word_columns",
        tc="mock-conn",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_column_validation_reserved_words(mock_conn):
    """Test column validation on a table with reserved words in column names."""
    column_validation_test(
        tc="mock-conn",
        tables="pso_data_validator.dvt_reserved_word_columns",
        count_cols="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_row_validation_reserved_words(mock_conn):
    """Test row validation on a table with reserved words in column names."""
    row_validation_test(
        tables="pso_data_validator.dvt_reserved_word_columns",
        tc="mock-conn",
        hash="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_row_validation_comp_fields_reserved_words(mock_conn):
    """Test row validation on a table with reserved words in column names."""
    row_validation_test(
        tables="pso_data_validator.dvt_reserved_word_columns",
        tc="mock-conn",
        comp_fields="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_generate_and_run_partitions(mock_conn, tmp_path: pathlib.Path):
    """Test generate and execute partition configs."""
    generate_and_run_table_partitions_test(
        tmp_path,
        sc="mock-conn",
        tc="mock-conn",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_bq_result_handler(mock_conn, bigquery_client, bigquery_dataset_id, caplog):
    """Test BigQuery result handler using dvt_core_types schema validation."""
    table_id = f"{bigquery_dataset_id}.test_bq_result_handler"
    create_bigquery_results_table(bigquery_client, table_id)
    caplog.set_level(logging.INFO)
    schema_validation_test(
        tables="pso_data_validator.dvt_core_types",
        tc="mock-conn",
        filter_status=None,
        result_handler=f"{PROJECT_ID}.{table_id}",
    )
    assert any(_ for _ in caplog.records if BQRH_WRITE_MESSAGE in _.msg)


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_raw_query_dvt_row_types(mock_conn, capsys):
    """Test data-validation query command."""
    raw_query_test(capsys)


####################
# CONNECTIONS TESTS
####################
def test_connections_add(caplog, tmp_path, monkeypatch):
    """Test data-validation connections add command."""
    conn_args = [
        "--project-id",
        PROJECT_ID,
    ]
    connections_add_test(
        caplog, consts.SOURCE_TYPE_BIGQUERY, conn_args, tmp_path, monkeypatch
    )


def test_connections_add_fail(caplog, tmp_path, monkeypatch):
    """Test data-validation connections add command with a project that does not exist."""
    conn_args = [
        "--project-id",
        "dvt-project-does-not-exist",
        "--billing-project-id",
        "dvt-project-does-not-exist",
    ]
    with pytest.raises(exceptions.DataClientConnectionFailure):
        connections_add_test(
            caplog, consts.SOURCE_TYPE_BIGQUERY, conn_args, tmp_path, monkeypatch
        )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    return_value=BQ_CONN,
)
def test_generate_partitions_large_decimal_keys(_mock_conn, tmp_path):
    large_decimal_partition_test(tmp_path)
