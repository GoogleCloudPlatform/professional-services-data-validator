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
import csv
from datetime import datetime, timedelta, timezone
import decimal
import io
import json
import logging
import random
from unittest import mock

from google.cloud import bigquery
import ibis
import ibis.expr.datatypes as dt
import pandas
import pyarrow
import pytest

# Import tabulate here because it is lazily loaded which fails when fakefs is in play.
import tabulate  # noqa: F401

from data_validation import consts, metadata, validation_runner
from data_validation.config_manager import ConfigManager
from data_validation.result_handlers.bigquery import BQRH_NO_WRITE_MESSAGE

SOURCE_TABLE_FILE_PATH = "source_table_data.json"
TARGET_TABLE_FILE_PATH = "target_table_data.json"

DUMMY_RUN_ID = "aa000000-0000-0000-0000-000000000001"

SOURCE_CONN_CONFIG = {
    consts.SOURCE_TYPE: "FileSystem",
    consts.CONFIG_TABLE_NAME: "my_table",
    "file_path": SOURCE_TABLE_FILE_PATH,
    "file_type": "json",
}

TARGET_CONN_CONFIG = {
    consts.SOURCE_TYPE: "FileSystem",
    consts.CONFIG_TABLE_NAME: "my_table",
    "file_path": TARGET_TABLE_FILE_PATH,
    "file_type": "json",
}

SAMPLE_CONFIG = {
    # BigQuery Specific Connection Config
    consts.CONFIG_SOURCE_CONN: SOURCE_CONN_CONFIG,
    consts.CONFIG_TARGET_CONN: TARGET_CONN_CONFIG,
    # Validation Type
    consts.CONFIG_TYPE: consts.COLUMN_VALIDATION,
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: None,
    consts.CONFIG_TABLE_NAME: "my_table",
    consts.CONFIG_TARGET_SCHEMA_NAME: None,
    consts.CONFIG_TARGET_TABLE_NAME: "my_table",
    consts.CONFIG_GROUPED_COLUMNS: [],
    consts.CONFIG_AGGREGATES: [
        {
            "source_column": "col_a",
            "target_column": "col_a",
            "field_alias": "count_col_a",
            "type": "count",
        },
        {
            "source_column": "col_b",
            "target_column": "col_b",
            "field_alias": "count_col_b",
            "type": "count",
        },
    ],
    consts.CONFIG_THRESHOLD: 0.0,
    consts.CONFIG_RESULT_HANDLER: None,
    consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
    consts.CONFIG_FILTER_STATUS: None,
}

SAMPLE_THRESHOLD_CONFIG = {
    # BigQuery Specific Connection Config
    consts.CONFIG_SOURCE_CONN: SOURCE_CONN_CONFIG,
    consts.CONFIG_TARGET_CONN: TARGET_CONN_CONFIG,
    # Validation Type
    consts.CONFIG_TYPE: consts.COLUMN_VALIDATION,
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: None,
    consts.CONFIG_TABLE_NAME: "my_table",
    consts.CONFIG_TARGET_SCHEMA_NAME: None,
    consts.CONFIG_TARGET_TABLE_NAME: "my_table",
    consts.CONFIG_GROUPED_COLUMNS: [],
    consts.CONFIG_AGGREGATES: [
        {
            "source_column": "col_a",
            "target_column": "col_a",
            "field_alias": "count_col_a",
            "type": "count",
        },
        {
            "source_column": "col_b",
            "target_column": "col_b",
            "field_alias": "count_col_b",
            "type": "count",
        },
    ],
    consts.CONFIG_THRESHOLD: 150.0,
    consts.CONFIG_RESULT_HANDLER: None,
    consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
    consts.CONFIG_FILTER_STATUS: None,
}

# Grouped Column Row config
SAMPLE_GC_CONFIG = {
    # BigQuery Specific Connection Config
    consts.CONFIG_SOURCE_CONN: SOURCE_CONN_CONFIG,
    consts.CONFIG_TARGET_CONN: TARGET_CONN_CONFIG,
    # Validation Type
    consts.CONFIG_TYPE: consts.COLUMN_VALIDATION,
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: None,
    consts.CONFIG_TABLE_NAME: "my_table",
    consts.CONFIG_TARGET_SCHEMA_NAME: None,
    consts.CONFIG_TARGET_TABLE_NAME: "my_table",
    consts.CONFIG_GROUPED_COLUMNS: [
        {
            consts.CONFIG_FIELD_ALIAS: "date_value",
            consts.CONFIG_SOURCE_COLUMN: "date_value",
            consts.CONFIG_TARGET_COLUMN: "date_value",
            consts.CONFIG_CAST: "date",
        },
    ],
    consts.CONFIG_PRIMARY_KEYS: [
        {
            consts.CONFIG_FIELD_ALIAS: "id",
            consts.CONFIG_SOURCE_COLUMN: "id",
            consts.CONFIG_TARGET_COLUMN: "id",
            consts.CONFIG_CAST: None,
        },
    ],
    consts.CONFIG_AGGREGATES: [
        {
            "source_column": "text_value",
            "target_column": "text_value",
            "field_alias": "count_text_value",
            "type": "count",
        },
    ],
    consts.CONFIG_RESULT_HANDLER: None,
    consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
    consts.CONFIG_FILTER_STATUS: None,
}

# Grouped Column Row config
SAMPLE_MULTI_GC_CONFIG = {
    # BigQuery Specific Connection Config
    consts.CONFIG_SOURCE_CONN: SOURCE_CONN_CONFIG,
    consts.CONFIG_TARGET_CONN: TARGET_CONN_CONFIG,
    # Validation Type
    consts.CONFIG_TYPE: consts.COLUMN_VALIDATION,
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: None,
    consts.CONFIG_TABLE_NAME: "my_table",
    consts.CONFIG_TARGET_SCHEMA_NAME: None,
    consts.CONFIG_TARGET_TABLE_NAME: "my_table",
    consts.CONFIG_GROUPED_COLUMNS: [
        {
            consts.CONFIG_FIELD_ALIAS: "date_value",
            consts.CONFIG_SOURCE_COLUMN: "date_value",
            consts.CONFIG_TARGET_COLUMN: "date_value",
            consts.CONFIG_CAST: "date",
        },
        {
            consts.CONFIG_FIELD_ALIAS: "id",
            consts.CONFIG_SOURCE_COLUMN: "id",
            consts.CONFIG_TARGET_COLUMN: "id",
            consts.CONFIG_CAST: None,
        },
    ],
    consts.CONFIG_PRIMARY_KEYS: [
        {
            consts.CONFIG_FIELD_ALIAS: "id",
            consts.CONFIG_SOURCE_COLUMN: "id",
            consts.CONFIG_TARGET_COLUMN: "id",
            consts.CONFIG_CAST: None,
        }
    ],
    consts.CONFIG_AGGREGATES: [
        {
            "source_column": "text_value",
            "target_column": "text_value",
            "field_alias": "count_text_value",
            "type": "count",
        },
    ],
    consts.CONFIG_RESULT_HANDLER: None,
    consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
    consts.CONFIG_FILTER_STATUS: None,
}

SAMPLE_GC_CALC_CONFIG = {
    # BigQuery Specific Connection Config
    consts.CONFIG_SOURCE_CONN: SOURCE_CONN_CONFIG,
    consts.CONFIG_TARGET_CONN: TARGET_CONN_CONFIG,
    # Validation Type
    consts.CONFIG_TYPE: consts.COLUMN_VALIDATION,
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: None,
    consts.CONFIG_TABLE_NAME: "my_table",
    consts.CONFIG_TARGET_SCHEMA_NAME: None,
    consts.CONFIG_TARGET_TABLE_NAME: "my_table",
    consts.CONFIG_GROUPED_COLUMNS: [
        {
            consts.CONFIG_FIELD_ALIAS: "date_value",
            consts.CONFIG_SOURCE_COLUMN: "date_value",
            consts.CONFIG_TARGET_COLUMN: "date_value",
            consts.CONFIG_CAST: "date",
        },
    ],
    consts.CONFIG_PRIMARY_KEYS: [
        {
            consts.CONFIG_FIELD_ALIAS: "id",
            consts.CONFIG_SOURCE_COLUMN: "id",
            consts.CONFIG_TARGET_COLUMN: "id",
            consts.CONFIG_CAST: None,
        },
    ],
    consts.CONFIG_CALCULATED_FIELDS: [
        {
            "source_calculated_columns": ["text_constant"],
            "target_calculated_columns": ["text_constant"],
            "field_alias": "length_text_constant",
            "type": consts.CALC_FIELD_LENGTH,
            "depth": 0,
        },
        {
            "source_calculated_columns": ["text_constant"],
            "target_calculated_columns": ["text_constant"],
            "field_alias": "upper_text_constant",
            "type": consts.CALC_FIELD_UPPER,
            "depth": 0,
        },
        {
            "source_calculated_columns": [
                "length_text_constant",
                "upper_text_constant",
            ],
            "target_calculated_columns": [
                "length_text_constant",
                "upper_text_constant",
            ],
            "field_alias": "concat_multi",
            "type": consts.CALC_FIELD_CONCAT,
            "depth": 1,
        },
        {
            "source_calculated_columns": ["concat_multi"],
            "target_calculated_columns": ["concat_multi"],
            "field_alias": "concat_length",
            "type": consts.CALC_FIELD_LENGTH,
            "depth": 2,
        },
    ],
    consts.CONFIG_AGGREGATES: [
        {
            "source_column": "text_value",
            "target_column": "text_value",
            "field_alias": "count_text_value",
            "type": "count",
        },
        {
            "source_column": "length_text_constant",
            "target_column": "length_text_constant",
            "field_alias": "sum_length",
            "type": "sum",
        },
        {
            "source_column": "text_numeric",
            "target_column": "text_numeric",
            "field_alias": "sum_text_numeric",
            "type": "sum",
            "cast": "int64",
        },
        {
            "source_column": "concat_length",
            "target_column": "concat_length",
            "field_alias": "sum_concat_length",
            "type": "sum",
        },
    ],
    consts.CONFIG_RESULT_HANDLER: None,
    consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
    consts.CONFIG_FILTER_STATUS: None,
}


# Row config
SAMPLE_ROW_CONFIG = {
    # BigQuery Specific Connection Config
    consts.CONFIG_SOURCE_CONN: SOURCE_CONN_CONFIG,
    consts.CONFIG_TARGET_CONN: TARGET_CONN_CONFIG,
    # Validation Type
    consts.CONFIG_TYPE: consts.ROW_VALIDATION,
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: None,
    consts.CONFIG_TABLE_NAME: "my_table",
    consts.CONFIG_TARGET_SCHEMA_NAME: None,
    consts.CONFIG_TARGET_TABLE_NAME: "my_table",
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
    consts.CONFIG_RESULT_HANDLER: {
        consts.CONFIG_TYPE: "BigQuery",
        consts.PROJECT_ID: "my-project",
        consts.TABLE_ID: "dataset.table_name",
    },
    consts.CONFIG_FORMAT: "text",
    consts.CONFIG_FILTER_STATUS: None,
}

# Row config
SAMPLE_JSON_ROW_CONFIG = {
    # BigQuery Specific Connection Config
    consts.CONFIG_SOURCE_CONN: SOURCE_CONN_CONFIG,
    consts.CONFIG_TARGET_CONN: TARGET_CONN_CONFIG,
    # Validation Type
    consts.CONFIG_TYPE: consts.ROW_VALIDATION,
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: None,
    consts.CONFIG_TABLE_NAME: "my_table",
    consts.CONFIG_TARGET_SCHEMA_NAME: None,
    consts.CONFIG_TARGET_TABLE_NAME: "my_table",
    consts.CONFIG_PRIMARY_KEYS: [
        {
            consts.CONFIG_FIELD_ALIAS: "pkey",
            consts.CONFIG_SOURCE_COLUMN: "pkey",
            consts.CONFIG_TARGET_COLUMN: "pkey",
            consts.CONFIG_CAST: None,
        },
    ],
    consts.CONFIG_COMPARISON_FIELDS: [
        {
            consts.CONFIG_FIELD_ALIAS: "col_b",
            consts.CONFIG_SOURCE_COLUMN: "col_b",
            consts.CONFIG_TARGET_COLUMN: "col_b",
            consts.CONFIG_CAST: None,
        },
    ],
    consts.CONFIG_RESULT_HANDLER: None,
    consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
    consts.CONFIG_FILTER_STATUS: None,
}

# Row validation where we only care about failures and we write them to BQ
SAMPLE_ROW_CONFIG_BQ_FAILURES = {
    # BigQuery Specific Connection Config
    consts.CONFIG_SOURCE_CONN: SOURCE_CONN_CONFIG,
    consts.CONFIG_TARGET_CONN: TARGET_CONN_CONFIG,
    # Validation Type
    consts.CONFIG_TYPE: consts.ROW_VALIDATION,
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: None,
    consts.CONFIG_TABLE_NAME: "my_table",
    consts.CONFIG_TARGET_SCHEMA_NAME: None,
    consts.CONFIG_TARGET_TABLE_NAME: "my_table",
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
    consts.CONFIG_RESULT_HANDLER: {
        consts.CONFIG_TYPE: "BigQuery",
        consts.PROJECT_ID: "my-project",
        consts.TABLE_ID: "dataset.table_name",
    },
    consts.CONFIG_FORMAT: "text",
    consts.CONFIG_FILTER_STATUS: ["fail"],
    consts.CONFIG_RUN_ID: DUMMY_RUN_ID,
}

JSON_DATA = """[{"col_a":1,"col_b":"a"},{"col_a":1,"col_b":"b"}]"""
JSON_COLA_ZERO_DATA = """[{"col_a":null,"col_b":"a"}]"""
JSON_BAD_DATA = """[{"col_a":0,"col_b":"a"},{"col_a":1,"col_b":"b"},{"col_a":2,"col_b":"c"},{"col_a":3,"col_b":"d"},{"col_a":4,"col_b":"e"}]"""
JSON_PK_DATA = (
    """[{"pkey":1, "col_a":1,"col_b":"a"},{"pkey":2, "col_a":1,"col_b":"b"}]"""
)
JSON_PK_BAD_DATA = """[{"pkey":1, "col_a":0,"col_b":"b"},{"pkey":2, "col_a":1,"col_b":"c"},{"pkey":3, "col_a":2,"col_b":"d"},{"pkey":4, "col_a":3,"col_b":"e"},{"pkey":5, "col_a":4,"col_b":"f"}]"""

STRING_CONSTANT = "constant"

SOURCE_QUERY_DATA = [
    {
        "date": "2020-01-01",
        "int_val": 1,
        "double_val": 2.3,
        "text_constant": STRING_CONSTANT,
        "text_numeric": "2",
        "text_val": "hello",
        "text_val_two": "goodbye",
    }
]
SOURCE_DF = pandas.DataFrame(SOURCE_QUERY_DATA)
JOIN_ON_DATE_FIELDS = {"date": dt.Date()}
NON_OBJECT_FIELDS = pandas.Index(["int_val", "double_val"])

RANDOM_STRINGS = ["a", "b", "c", "d"]

CAPLOG_DF_HEADER = "validation_name validation_type source_table_name source_column_name source_agg_value target_agg_value pct_difference validation_status"


@pytest.fixture
def ibis_pandas():
    import ibis

    return ibis.pandas.connect()


@pytest.fixture
def module_under_test(ibis_pandas):
    import data_validation.data_validation

    return data_validation.data_validation


def _create_table_file(table_path, data):
    """Create JSON File"""
    with open(table_path, "w") as f:
        f.write(data)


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


def _get_fake_json_data(data):
    for row in data:
        row["date_value"] = str(row["date_value"])
        row["timestamp_value"] = str(row["timestamp_value"])
        row["text_constant"] = row["text_constant"]
        row["text_numeric"] = row["text_numeric"]
        row["text_value"] = row["text_value"]
        row["text_value_two"] = row["text_value_two"]

    return json.dumps(data)


def test_import(module_under_test):
    assert True


def test_data_validation_client(module_under_test, fs):
    """Test getting a Data Validation Client"""
    _create_table_file(SOURCE_TABLE_FILE_PATH, JSON_DATA)
    _create_table_file(TARGET_TABLE_FILE_PATH, JSON_DATA)

    client = module_under_test.DataValidation(SAMPLE_CONFIG)
    result_df = client.execute()
    assert int(result_df.source_agg_value[0]) == 2


def test_zero_source_value(module_under_test, fs):
    _create_table_file(SOURCE_TABLE_FILE_PATH, JSON_COLA_ZERO_DATA)
    _create_table_file(TARGET_TABLE_FILE_PATH, JSON_DATA)

    client = module_under_test.DataValidation(SAMPLE_CONFIG)
    result_df = client.execute()

    col_a_result_df = result_df[result_df.validation_name == "count_col_a"]
    col_a_pct_diff = col_a_result_df.pct_difference.values[0]

    assert col_a_pct_diff == 100


def test_zero_target_value(module_under_test, fs):
    _create_table_file(SOURCE_TABLE_FILE_PATH, JSON_DATA)
    _create_table_file(TARGET_TABLE_FILE_PATH, JSON_COLA_ZERO_DATA)

    client = module_under_test.DataValidation(SAMPLE_CONFIG)
    result_df = client.execute()

    col_a_result_df = result_df[result_df.validation_name == "count_col_a"]
    col_a_pct_diff = col_a_result_df.pct_difference.values[0]

    assert col_a_pct_diff == -100


def test_zero_both_values(module_under_test, fs):
    _create_table_file(SOURCE_TABLE_FILE_PATH, JSON_COLA_ZERO_DATA)
    _create_table_file(TARGET_TABLE_FILE_PATH, JSON_COLA_ZERO_DATA)

    client = module_under_test.DataValidation(SAMPLE_CONFIG)
    result_df = client.execute()

    col_a_result_df = result_df[result_df.validation_name == "count_col_a"]
    col_a_pct_diff = col_a_result_df.pct_difference.values[0]

    assert col_a_pct_diff == 0.0


def test_status_success_validation(module_under_test, fs):
    _create_table_file(SOURCE_TABLE_FILE_PATH, JSON_DATA)
    _create_table_file(TARGET_TABLE_FILE_PATH, JSON_DATA)

    client = module_under_test.DataValidation(SAMPLE_CONFIG)
    result_df = client.execute()

    col_a_result_df = result_df[result_df.validation_name == "count_col_a"]
    col_a_pct_threshold = col_a_result_df.pct_threshold.values[0]
    col_a_status = col_a_result_df.validation_status.values[0]

    assert col_a_pct_threshold == 0.0
    assert col_a_status == consts.VALIDATION_STATUS_SUCCESS


def test_status_fail_validation(module_under_test, fs):
    _create_table_file(SOURCE_TABLE_FILE_PATH, JSON_DATA)
    _create_table_file(TARGET_TABLE_FILE_PATH, JSON_COLA_ZERO_DATA)

    client = module_under_test.DataValidation(SAMPLE_CONFIG)
    result_df = client.execute()
    col_a_result_df = result_df[result_df.validation_name == "count_col_a"]
    col_a_pct_threshold = col_a_result_df.pct_threshold.values[0]
    col_a_status = col_a_result_df.validation_status.values[0]

    assert col_a_pct_threshold == 0.0
    assert col_a_status == consts.VALIDATION_STATUS_FAIL


def test_csv_header_once_per_validation_batch(ibis_pandas, fs, capsys):
    _create_table_file(SOURCE_TABLE_FILE_PATH, JSON_DATA)
    _create_table_file(TARGET_TABLE_FILE_PATH, JSON_COLA_ZERO_DATA)
    config = {
        **SAMPLE_CONFIG,
        consts.CONFIG_AGGREGATES: SAMPLE_CONFIG[consts.CONFIG_AGGREGATES][:1],
        consts.CONFIG_FORMAT: consts.FORMAT_TYPE_CSV,
        consts.CONFIG_FILTER_STATUS: [consts.VALIDATION_STATUS_FAIL],
    }
    matching = ConfigManager({**config, consts.CONFIG_TARGET_CONN: SOURCE_CONN_CONFIG})
    failing = ConfigManager(config)
    args = argparse.Namespace(dry_run=False, verbose=False)

    # Filtering out every result must leave exactly one header.
    validation_runner.run_validations(args, [matching, matching])
    [header] = csv.reader(io.StringIO(capsys.readouterr().out))
    status = header.index(consts.VALIDATION_STATUS)

    # A new command must start with its own header, even after a filtered result.
    for _ in range(2):
        validation_runner.run_validations(args, [matching, failing, failing])
        rows = list(csv.reader(io.StringIO(capsys.readouterr().out)))
        assert len(rows) == 3
        assert rows[0] == header
        assert [row[status] for row in rows[1:]] == ["fail", "fail"]


@pytest.mark.parametrize(
    "concurrency, formats",
    [(1, ["csv", "json", "csv"]), (2, ["csv", "csv"])],
)
def test_separate_csv_reports_keep_their_headers(
    ibis_pandas, fs, capsys, concurrency, formats
):
    _create_table_file(SOURCE_TABLE_FILE_PATH, JSON_DATA)
    _create_table_file(TARGET_TABLE_FILE_PATH, JSON_DATA)
    managers = [
        ConfigManager({**SAMPLE_CONFIG, consts.CONFIG_FORMAT: fmt}) for fmt in formats
    ]
    args = argparse.Namespace(dry_run=False, verbose=False, concurrency=concurrency)

    validation_runner.run_validations(args, managers)
    lines = capsys.readouterr().out.splitlines()
    assert lines.count(lines[0]) == 2


def test_threshold_equals_diff(module_under_test, fs):
    _create_table_file(SOURCE_TABLE_FILE_PATH, JSON_DATA)
    _create_table_file(TARGET_TABLE_FILE_PATH, JSON_BAD_DATA)

    client = module_under_test.DataValidation(SAMPLE_THRESHOLD_CONFIG)
    result_df = client.execute()
    col_a_result_df = result_df[result_df.validation_name == "count_col_a"]
    col_a_pct_diff = col_a_result_df.pct_difference.values[0]
    col_a_pct_threshold = col_a_result_df.pct_threshold.values[0]
    col_a_status = col_a_result_df.validation_status.values[0]

    assert col_a_pct_diff == 150.0
    assert col_a_pct_threshold == 150.0
    assert col_a_status == consts.VALIDATION_STATUS_SUCCESS


def test_grouped_column_level_validation_perfect_match(module_under_test, fs):
    data = _generate_fake_data(second_range=0)
    json_data = _get_fake_json_data(data)

    _create_table_file(SOURCE_TABLE_FILE_PATH, json_data)
    _create_table_file(TARGET_TABLE_FILE_PATH, json_data)

    client = module_under_test.DataValidation(SAMPLE_GC_CONFIG)
    result_df = client.execute()

    expected_date_result = '{"date_value": "%s"}' % str(datetime.now().date())
    assert expected_date_result == result_df[consts.GROUP_BY_COLUMNS].max()

    assert result_df[consts.VALIDATION_DIFFERENCE].sum() == 0


def test_calc_field_validation_calc_match(module_under_test, fs):
    num_rows = 100
    data = _generate_fake_data(rows=num_rows, second_range=0)
    json_data = _get_fake_json_data(data)

    _create_table_file(SOURCE_TABLE_FILE_PATH, json_data)
    _create_table_file(TARGET_TABLE_FILE_PATH, json_data)

    client = module_under_test.DataValidation(SAMPLE_GC_CALC_CONFIG)
    result_df = client.execute()
    calc_val_df = result_df[result_df[consts.VALIDATION_NAME] == "sum_length"]
    calc_val_df2 = result_df[result_df[consts.VALIDATION_NAME] == "sum_concat_length"]
    calc_val_df3 = result_df[result_df[consts.VALIDATION_NAME] == "sum_text_numeric"]

    assert calc_val_df["source_agg_value"].sum() == str(num_rows * len(STRING_CONSTANT))

    assert calc_val_df2["source_agg_value"].sum() == str(
        num_rows * (len(STRING_CONSTANT + str(len(STRING_CONSTANT))))
    )

    assert calc_val_df3["source_agg_value"].sum() == str(num_rows * 2)


def test_grouped_column_level_validation_non_matching(module_under_test, fs):
    data = _generate_fake_data(rows=10, second_range=0)
    trg_data = _generate_fake_data(initial_id=11, rows=1, second_range=0)
    source_json_data = _get_fake_json_data(data)
    target_json_data = _get_fake_json_data(data + trg_data)

    _create_table_file(SOURCE_TABLE_FILE_PATH, source_json_data)
    _create_table_file(TARGET_TABLE_FILE_PATH, target_json_data)
    client = module_under_test.DataValidation(SAMPLE_GC_CONFIG)
    result_df = client.execute()
    validation_df = result_df[result_df[consts.VALIDATION_NAME] == "count_text_value"]
    # TODO: this value is 0 because a COUNT() on no rows returns Null
    assert result_df[consts.VALIDATION_DIFFERENCE].sum() == 1

    expected_date_result = '{"date_value": "%s"}' % str(datetime.now().date())
    grouped_column = validation_df[consts.GROUP_BY_COLUMNS].max()
    assert expected_date_result == grouped_column


def test_grouped_column_level_validation_smart_count(module_under_test, fs):
    data = _generate_fake_data(rows=100, second_range=0)

    source_json_data = _get_fake_json_data(data)
    target_json_data = _get_fake_json_data(data + data)

    _create_table_file(SOURCE_TABLE_FILE_PATH, source_json_data)
    _create_table_file(TARGET_TABLE_FILE_PATH, target_json_data)

    client = module_under_test.DataValidation(SAMPLE_GC_CONFIG)
    result_df = client.execute()
    expected_date_result = '{"date_value": "%s"}' % str(datetime.now().date())

    assert expected_date_result == result_df[consts.GROUP_BY_COLUMNS].max()

    smart_count_df = result_df[result_df[consts.VALIDATION_NAME] == "count_text_value"]
    assert smart_count_df[consts.SOURCE_AGG_VALUE].astype(int).sum() == 100
    assert smart_count_df[consts.TARGET_AGG_VALUE].astype(int).sum() == 200


def test_grouped_column_level_validation_multiple_aggregations(module_under_test):
    data = _generate_fake_data(rows=10, second_range=0)
    trg_data = _generate_fake_data(initial_id=11, rows=1, second_range=0)

    source_json_data = _get_fake_json_data(data)
    target_json_data = _get_fake_json_data(data + trg_data)

    _create_table_file(SOURCE_TABLE_FILE_PATH, source_json_data)
    _create_table_file(TARGET_TABLE_FILE_PATH, target_json_data)

    client = module_under_test.DataValidation(SAMPLE_MULTI_GC_CONFIG)
    result_df = client.execute()
    validation_df = (
        result_df  # [result_df[consts.VALIDATION_NAME] == "count_text_value"]
    )
    # Expect 11 rows, one for each PK value
    assert len(validation_df) == 11
    assert validation_df[consts.SOURCE_AGG_VALUE].astype(float).sum() == 10
    assert validation_df[consts.TARGET_AGG_VALUE].astype(float).sum() == 11


def test_row_level_validation(module_under_test, fs, monkeypatch):
    # Mock the big query client
    mock_bq_client = mock.create_autospec(bigquery.Client)
    monkeypatch.setattr(bigquery, "Client", value=mock_bq_client)
    # With some mocked data - source and target the same
    data = _generate_fake_data(rows=100, second_range=0)
    source_json_data = _get_fake_json_data(data)
    target_json_data = _get_fake_json_data(data)
    _create_table_file(SOURCE_TABLE_FILE_PATH, source_json_data)
    _create_table_file(TARGET_TABLE_FILE_PATH, target_json_data)
    # When we validate
    client = module_under_test.DataValidation(SAMPLE_ROW_CONFIG)
    result_df = client.execute()
    # Then we expect
    str_comparison_df = result_df[result_df[consts.VALIDATION_NAME] == "text_value"]
    int_comparison_df = result_df[result_df[consts.VALIDATION_NAME] == "int_value"]
    assert len(result_df) == 200
    assert len(str_comparison_df) == 100
    assert len(int_comparison_df) == 100


def test_fail_row_level_validation(module_under_test, fs):
    _create_table_file(SOURCE_TABLE_FILE_PATH, JSON_PK_DATA)
    _create_table_file(TARGET_TABLE_FILE_PATH, JSON_PK_BAD_DATA)

    client = module_under_test.DataValidation(SAMPLE_JSON_ROW_CONFIG)
    result_df = client.execute()

    # based on shared keys
    fail_df = result_df[
        result_df[consts.VALIDATION_STATUS] == consts.VALIDATION_STATUS_FAIL
    ]
    assert len(fail_df) == 5


def test_bad_join_row_level_validation(module_under_test, fs, caplog, monkeypatch):
    # Mock the big query client
    mock_bq_client = mock.create_autospec(bigquery.Client)
    monkeypatch.setattr(bigquery, "Client", value=mock_bq_client)
    # With some mocked data - source and target different
    data = _generate_fake_data(rows=100, second_range=0)
    target_data = _generate_fake_data(initial_id=100, rows=1, second_range=0)
    source_json_data = _get_fake_json_data(data)
    target_json_data = _get_fake_json_data(target_data)
    _create_table_file(SOURCE_TABLE_FILE_PATH, source_json_data)
    _create_table_file(TARGET_TABLE_FILE_PATH, target_json_data)
    # ... and the log level being DEBUG
    caplog.set_level(logging.DEBUG)
    # When we validate
    client = module_under_test.DataValidation(SAMPLE_ROW_CONFIG)
    result_df = client.execute()
    comparison_df = result_df[
        result_df[consts.VALIDATION_STATUS] == consts.VALIDATION_STATUS_FAIL
    ]
    # Then we expect
    # 2 validations * (100 source + 1 target)
    assert len(result_df) == 202
    assert len(comparison_df) == 202
    # The "Results written" message happens + info about the failed data, all against a generated run_id
    # assert len(caplog.records) == 202
    run_id = result_df.iloc[0][consts.CONFIG_RUN_ID]
    assert run_id != DUMMY_RUN_ID
    assert any(
        _
        for _ in caplog.records
        if _.message == f"Results written to BigQuery, run id: {run_id}"
    )
    assert any(
        _ for _ in caplog.records if CAPLOG_DF_HEADER in " ".join(_.message.split())
    )
    assert any(_ for _ in caplog.records if f"fail {run_id}" in _.message)


def test_no_console_data_shown_for_validation_with_result_written_to_bq_in_info_mode(
    module_under_test, fs, caplog, monkeypatch
):
    # Mock the big query client
    mock_bq_client = mock.create_autospec(bigquery.Client)
    monkeypatch.setattr(bigquery, "Client", value=mock_bq_client)
    # With some mocked data - source and target different
    data = _generate_fake_data(rows=10, second_range=0)
    trg_data = _generate_fake_data(initial_id=11, rows=1, second_range=0)
    source_json_data = _get_fake_json_data(data)
    target_json_data = _get_fake_json_data(data + trg_data)
    _create_table_file(SOURCE_TABLE_FILE_PATH, source_json_data)
    _create_table_file(TARGET_TABLE_FILE_PATH, target_json_data)
    # ... and the log level being INFO
    caplog.set_level(logging.INFO)
    # When we validate
    client = module_under_test.DataValidation(SAMPLE_ROW_CONFIG_BQ_FAILURES)
    result_df = client.execute()
    # Then...
    # 2 failures returned
    assert len(result_df) == 2
    fail_df = result_df[
        result_df[consts.VALIDATION_STATUS] == consts.VALIDATION_STATUS_FAIL
    ]
    assert len(fail_df) == 2
    # Only the "Results written" message happens
    # Important because the results could include sensitive data, which some users need to exclude
    caplog_messages = [_.message for _ in caplog.records]
    assert f"Results written to BigQuery, run id: {DUMMY_RUN_ID}" in caplog_messages


def test_no_console_data_shown_for_matching_validation_with_result_written_to_bq_in_info_mode(
    module_under_test, fs, caplog, monkeypatch
):
    # Mock the big query client
    mock_bq_client = mock.create_autospec(bigquery.Client)
    monkeypatch.setattr(bigquery, "Client", value=mock_bq_client)
    # With some mocked data - source and target the same
    data = _generate_fake_data(rows=10, second_range=0)
    source_json_data = _get_fake_json_data(data)
    target_json_data = _get_fake_json_data(data)
    _create_table_file(SOURCE_TABLE_FILE_PATH, source_json_data)
    _create_table_file(TARGET_TABLE_FILE_PATH, target_json_data)
    # ... and the log level being INFO
    caplog.set_level(logging.INFO)
    # When we validate
    client = module_under_test.DataValidation(SAMPLE_ROW_CONFIG_BQ_FAILURES)
    result_df = client.execute()
    # Then...
    # 0 failures returned
    assert len(result_df) == 0
    # Only the "No results" message happens
    caplog_messages = [_.message for _ in caplog.records]
    assert not any(
        [_ for _ in caplog_messages if CAPLOG_DF_HEADER in " ".join(_.split())]
    )
    assert BQRH_NO_WRITE_MESSAGE in caplog_messages


def test_console_data_shown_for_validation_with_result_written_to_bq_in_debug_mode(
    module_under_test, fs, caplog, monkeypatch
):
    # Mock the big query client
    mock_bq_client = mock.create_autospec(bigquery.Client)
    monkeypatch.setattr(bigquery, "Client", value=mock_bq_client)
    # With some mocked data - source and target different
    data = _generate_fake_data(rows=10, second_range=0)
    trg_data = _generate_fake_data(initial_id=11, rows=1, second_range=0)
    source_json_data = _get_fake_json_data(data)
    target_json_data = _get_fake_json_data(data + trg_data)
    _create_table_file(SOURCE_TABLE_FILE_PATH, source_json_data)
    _create_table_file(TARGET_TABLE_FILE_PATH, target_json_data)
    # ... and the log level being DEBUG
    caplog.set_level(logging.DEBUG)
    # When we validate
    client = module_under_test.DataValidation(SAMPLE_ROW_CONFIG_BQ_FAILURES)
    result_df = client.execute()
    # Then...
    # 2 failures returned
    assert len(result_df) == 2
    fail_df = result_df[
        result_df[consts.VALIDATION_STATUS] == consts.VALIDATION_STATUS_FAIL
    ]
    assert len(fail_df) == 2
    # The "Results written" message happens + info about the failed data
    caplog_messages = [_.message for _ in caplog.records]
    assert f"Results written to BigQuery, run id: {DUMMY_RUN_ID}" in caplog_messages
    assert any([_ for _ in caplog_messages if CAPLOG_DF_HEADER in " ".join(_.split())])
    assert any([_ for _ in caplog_messages if f"fail {DUMMY_RUN_ID}" in _])


def test_console_data_shown_for_matching_validation_with_result_written_to_bq_in_debug_mode(
    module_under_test, fs, caplog, monkeypatch
):
    # Mock the big query client
    mock_bq_client = mock.create_autospec(bigquery.Client)
    monkeypatch.setattr(bigquery, "Client", value=mock_bq_client)
    # With some mocked data - source and target the same
    data = _generate_fake_data(rows=10, second_range=0)
    source_json_data = _get_fake_json_data(data)
    target_json_data = _get_fake_json_data(data)
    _create_table_file(SOURCE_TABLE_FILE_PATH, source_json_data)
    _create_table_file(TARGET_TABLE_FILE_PATH, target_json_data)
    # ... and the log level being DEBUG
    caplog.set_level(logging.DEBUG)
    # When we validate
    client = module_under_test.DataValidation(SAMPLE_ROW_CONFIG_BQ_FAILURES)
    result_df = client.execute()
    # Then...
    # 0 failures returned
    assert len(result_df) == 0
    # The "No results" message happens + "Empty DataFrame" because there are no failures to display
    caplog_messages = [_.message for _ in caplog.records]
    assert BQRH_NO_WRITE_MESSAGE in caplog_messages
    assert any([_ for _ in caplog_messages if _.startswith("Empty DataFrame")])


def _random_row_data_validation(
    module_under_test,
    monkeypatch,
    query_schema: dict,
    random_rows: pyarrow.Table,
    primary_keys: list,
    source_name: str = "postgres",
    target_name: str = "mssql",
):
    """Return a DataValidation object ready for _add_random_row_filter().

    The random row query is a real Ibis table expression so column types are realistic
    and source_client.to_pyarrow() returns random_rows.
    """
    source_client = mock.MagicMock()
    source_client.name = source_name
    source_client.dvt_tuple_in_supported.return_value = source_name in (
        "postgres",
        "oracle",
    )
    source_client.to_pyarrow.return_value = random_rows
    target_client = mock.MagicMock()
    target_client.name = target_name
    target_client.dvt_tuple_in_supported.return_value = target_name in (
        "postgres",
        "oracle",
    )

    query = ibis.table(ibis.schema(query_schema), name="random_rows")
    monkeypatch.setattr(
        module_under_test.RandomRowBuilder, "compile", lambda *args, **kwargs: query
    )

    config_manager = mock.MagicMock()
    config_manager.primary_keys = [
        {consts.CONFIG_SOURCE_COLUMN: src, consts.CONFIG_TARGET_COLUMN: tgt}
        for src, tgt in primary_keys
    ]
    config_manager.random_row_batch_size.return_value = 10
    config_manager.validation_type = consts.ROW_VALIDATION
    config_manager.custom_query_type = None
    config_manager.source_client = source_client
    config_manager.target_client = target_client
    config_manager.get_source_raw_data_types.return_value = {}
    config_manager.get_target_raw_data_types.return_value = {}

    dv = module_under_test.DataValidation.__new__(module_under_test.DataValidation)
    dv.config_manager = config_manager
    dv.validation_builder = mock.MagicMock()
    return dv


def test_add_random_row_filter_composite_pk(module_under_test, monkeypatch):
    """Test _add_random_row_filter() with composite primary key columns across hybrid backends.

    Verifies that:
    1. All composite primary key columns are sampled (k1, k2 -> target_k1, target_k2).
    2. Column names are mapped from source to target key columns to prevent KeyError.
    3. The native SQL tuple IN filter (expr == 'tuple_in') is applied to the source builder
       when source_client.dvt_tuple_in_supported() is True (PostgreSQL).
    4. The disjunctive OR-of-ANDs fallback filter (expr == ibis.or_) is applied to the target
       builder when target_client.dvt_tuple_in_supported() is False (MSSQL).
    """
    random_rows = pyarrow.table({"k1": [101, 102], "k2": ["A", "B"]})
    dv = _random_row_data_validation(
        module_under_test,
        monkeypatch,
        {"k1": "int64", "k2": "string"},
        random_rows,
        [("k1", "target_k1"), ("k2", "target_k2")],
    )

    dv._add_random_row_filter()

    dv.config_manager.source_client.to_pyarrow.assert_called_once()
    dv.config_manager.source_client.execute.assert_not_called()
    dv.validation_builder.source_builder.add_filter_field.assert_called_once()
    dv.validation_builder.target_builder.add_filter_field.assert_called_once()

    source_filter = dv.validation_builder.source_builder.add_filter_field.call_args[0][
        0
    ]
    target_filter = dv.validation_builder.target_builder.add_filter_field.call_args[0][
        0
    ]

    # Source client (PostgreSQL) has dvt_tuple_in_supported = True, so native tuple_in filter is generated
    assert source_filter.expr == "tuple_in"
    assert source_filter.left == ["k1", "k2"]
    assert source_filter.right == [(101, "A"), (102, "B")]
    # Target client (MSSQL) has dvt_tuple_in_supported = False, falling back to disjunctive OR-of-ANDs filter (ibis.or_)
    assert target_filter.expr == ibis.or_
    assert [[eq.left_field for eq in row.left] for row in target_filter.left] == [
        ["target_k1", "target_k2"],
        ["target_k1", "target_k2"],
    ]
    assert [[eq.right for eq in row.left] for row in target_filter.left] == [
        [101, "A"],
        [102, "B"],
    ]


def test_add_random_row_filter_composite_pk_with_null(module_under_test, monkeypatch):
    """A null key value must become IS NULL, not an equality with NaN or None."""
    random_rows = pyarrow.table(
        {"k1": pyarrow.array([1, None], pyarrow.int64()), "k2": ["A", "B"]}
    )
    dv = _random_row_data_validation(
        module_under_test,
        monkeypatch,
        {"k1": "int64", "k2": "string"},
        random_rows,
        [("k1", "k1"), ("k2", "k2")],
        source_name="mssql",
    )

    dv._add_random_row_filter()

    source_filter = dv.validation_builder.source_builder.add_filter_field.call_args[0][
        0
    ]
    row1, row2 = source_filter.left
    # Integer survives as int, pandas would have converted the column to float.
    assert row1.left[0].right == 1
    assert isinstance(row1.left[0].right, int)
    assert row2.left[0].expr == ibis.expr.types.ColumnExpr.isnull
    assert row2.left[0].left_field == "k1"


@pytest.mark.parametrize(
    "arrow_type,ibis_type,values",
    [
        (
            pyarrow.decimal128(38, 0),
            "decimal(38, 0)",
            [
                decimal.Decimal("323456789012345678901234567891"),
                decimal.Decimal("-223456789012345678901234567890"),
            ],
        ),
        (
            pyarrow.decimal256(76, 38),
            "decimal(76, 38)",
            [
                decimal.Decimal("323456789012345678901234567891"),
                decimal.Decimal("1.5"),
            ],
        ),
    ],
)
def test_add_random_row_filter_large_decimal_pk(
    module_under_test, monkeypatch, arrow_type, ibis_type, values
):
    """Large decimal keys must reach the filter as exact decimal.Decimal values (issue-1822)."""
    random_rows = pyarrow.table({"id": pyarrow.array(values, arrow_type)})
    dv = _random_row_data_validation(
        module_under_test,
        monkeypatch,
        {"id": ibis_type},
        random_rows,
        [("id", "id")],
    )

    dv._add_random_row_filter()

    dv.validation_builder.add_filter.assert_called_once()
    filter_field = dv.validation_builder.add_filter.call_args[0][0]
    for key in (consts.CONFIG_FILTER_SOURCE_VALUE, consts.CONFIG_FILTER_TARGET_VALUE):
        assert all(isinstance(_, decimal.Decimal) for _ in filter_field[key])
        assert filter_field[key] == values


def test_add_random_row_filter_empty_result(module_under_test, monkeypatch):
    """No random rows means no filter is added."""
    random_rows = pyarrow.table({"id": pyarrow.array([], pyarrow.int64())})
    dv = _random_row_data_validation(
        module_under_test,
        monkeypatch,
        {"id": "int64"},
        random_rows,
        [("id", "id")],
    )

    dv._add_random_row_filter()

    dv.validation_builder.add_filter.assert_not_called()
    dv.validation_builder.source_builder.add_filter_field.assert_not_called()
    dv.validation_builder.target_builder.add_filter_field.assert_not_called()


def test_prepare_pk_filter_values_decimals_unchanged(module_under_test):
    """Decimal values from PyArrow are passed through unchanged, None stays None."""
    values = [
        decimal.Decimal("323456789012345678901234567891"),
        decimal.Decimal("1.50"),
        None,
    ]
    client = mock.MagicMock()
    client.name = "postgres"
    result = module_under_test.DataValidation._prepare_pk_filter_values(
        values=values,
        col_type=dt.Decimal(38, 2),
        client=client,
        raw_data_types={},
        col_name="id",
        is_binary=False,
    )
    assert result == values
    assert all(a is b for a, b in zip(result, values))


def test_prepare_pk_filter_values_binary(module_under_test):
    """Hex strings are cast back to binary, None stays None."""
    client = mock.MagicMock()
    client.name = "postgres"
    result = module_under_test.DataValidation._prepare_pk_filter_values(
        values=["0aff", None],
        col_type=dt.string,
        client=client,
        raw_data_types={},
        col_name="id",
        is_binary=True,
    )
    assert result[0].type().is_binary()
    assert result[1] is None


def test_prepare_pk_filter_values_oracle_case_insensitivity(module_under_test):
    """Verify _prepare_pk_filter_values case-folds column name when looking up Oracle padded char types."""
    oracle_client = mock.MagicMock()
    oracle_client.name = "oracle"
    oracle_client.is_char_type_padded.return_value = True

    raw_data_types = {
        "course_id": ("CHAR", "CHAR", 10, 10, 10, 0, True),
    }

    values = ["ALG001", "ALG002"]
    # Pass uppercase column name
    result = module_under_test.DataValidation._prepare_pk_filter_values(
        values=values,
        col_type=dt.string,
        client=oracle_client,
        raw_data_types=raw_data_types,
        col_name="COURSE_ID",
        is_binary=False,
    )
    assert result == ["ALG001    ", "ALG002    "]


def test_prepare_pk_filter_values_oracle_padded_char_with_null(module_under_test):
    """Nulls in an Oracle padded CHAR key stay None rather than being padded."""
    oracle_client = mock.MagicMock()
    oracle_client.name = "oracle"
    oracle_client.is_char_type_padded.return_value = True

    result = module_under_test.DataValidation._prepare_pk_filter_values(
        values=["ALG001", None],
        col_type=dt.string,
        client=oracle_client,
        raw_data_types={"course_id": ("CHAR", "CHAR", 10, 10, 10, 0, True)},
        col_name="course_id",
        is_binary=False,
    )
    assert result == ["ALG001    ", None]


def test_execute_populates_run_metadata_columns(module_under_test, fs):
    """DataValidation.execute() sets end_time and populates run_id, labels, start_time, end_time."""
    _create_table_file(SOURCE_TABLE_FILE_PATH, JSON_DATA)
    _create_table_file(TARGET_TABLE_FILE_PATH, JSON_DATA)

    config = {
        **SAMPLE_CONFIG,
        consts.CONFIG_RUN_ID: DUMMY_RUN_ID,
        consts.CONFIG_LABELS: [("env", "dev")],
    }
    client = module_under_test.DataValidation(config)
    result_df = client.execute()

    assert len(result_df) == 2
    assert len(result_df.columns) == 20
    assert client.run_metadata.end_time is not None
    assert client.run_metadata.end_time >= client.run_metadata.start_time
    assert list(result_df[consts.CONFIG_RUN_ID]) == [DUMMY_RUN_ID] * 2
    assert list(result_df[consts.CONFIG_LABELS]) == [[("env", "dev")]] * 2
    assert (result_df[consts.CONFIG_START_TIME] == client.run_metadata.start_time).all()
    assert (result_df[consts.CONFIG_END_TIME] == client.run_metadata.end_time).all()


def test_execute_populates_run_metadata_columns_when_empty(module_under_test, fs):
    """Empty row validation reports still include all 20 columns with UTC timestamp dtypes."""
    json_data = _get_fake_json_data(_generate_fake_data(rows=1, second_range=0))
    _create_table_file(SOURCE_TABLE_FILE_PATH, json_data)
    _create_table_file(TARGET_TABLE_FILE_PATH, json_data)

    config = {
        **SAMPLE_ROW_CONFIG,
        consts.CONFIG_FILTERS: [
            {
                consts.CONFIG_TYPE: consts.FILTER_TYPE_EQUALS,
                consts.CONFIG_FILTER_SOURCE_COLUMN: "id",
                consts.CONFIG_FILTER_SOURCE_VALUE: -999,
                consts.CONFIG_FILTER_TARGET_COLUMN: "id",
                consts.CONFIG_FILTER_TARGET_VALUE: -999,
            }
        ],
        consts.CONFIG_FILTER_STATUS: None,
        consts.CONFIG_RESULT_HANDLER: None,
        consts.CONFIG_LABELS: [("env", "dev")],
    }
    client = module_under_test.DataValidation(config)
    result_df = client.execute()

    assert result_df.empty
    assert len(result_df.columns) == 20
    assert client.run_metadata.end_time is not None
    assert str(result_df[consts.CONFIG_START_TIME].dtype) == "datetime64[ns, UTC]"
    assert str(result_df[consts.CONFIG_END_TIME].dtype) == "datetime64[ns, UTC]"


@pytest.mark.parametrize(
    "num_rows,labels,start_time,end_time",
    [
        (
            2,
            [("env", "dev"), ("team", "dvt")],
            datetime(2026, 12, 14, 12, 0, 0, 123456, tzinfo=timezone.utc),
            datetime(2026, 12, 14, 12, 0, 5, 654321, tzinfo=timezone.utc),
        ),
        (
            2,
            [],
            datetime(2026, 12, 14, 12, 0, 0),
            None,
        ),
        (
            0,
            [("env", "dev")],
            None,
            None,
        ),
    ],
)
def test_add_run_metadata_columns_edge_cases(
    module_under_test, num_rows, labels, start_time, end_time
):
    """_add_run_metadata_columns handles empty tables, empty labels, and None/naive timestamps."""
    table = pyarrow.table(
        {
            consts.VALIDATION_NAME: pyarrow.array(
                ["col"] * num_rows, type=pyarrow.string()
            )
        }
    )
    run_meta = metadata.RunMetadata(
        run_id=DUMMY_RUN_ID,
        labels=labels,
        start_time=start_time,
        end_time=end_time,
    )

    result_df = module_under_test.DataValidation._add_run_metadata_columns(
        table, run_meta
    )

    assert len(result_df) == num_rows
    assert list(result_df[consts.CONFIG_RUN_ID]) == [DUMMY_RUN_ID] * num_rows
    assert list(result_df[consts.CONFIG_LABELS]) == [labels] * num_rows
    assert all(isinstance(v, list) for v in result_df[consts.CONFIG_LABELS])
    assert str(result_df[consts.CONFIG_START_TIME].dtype) == "datetime64[ns, UTC]"
    assert str(result_df[consts.CONFIG_END_TIME].dtype) == "datetime64[ns, UTC]"
    if num_rows > 0:
        if start_time is not None:
            expected_start = (
                start_time.replace(tzinfo=timezone.utc)
                if start_time.tzinfo is None
                else start_time
            )
            assert (result_df[consts.CONFIG_START_TIME] == expected_start).all()
        else:
            assert result_df[consts.CONFIG_START_TIME].isna().all()
        if end_time is not None:
            assert (result_df[consts.CONFIG_END_TIME] == end_time).all()
        else:
            assert result_df[consts.CONFIG_END_TIME].isna().all()
