# Copyright 2023 Google LLC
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

import os
from unittest import mock

import pytest
import pathlib

from data_validation import cli_tools, data_validation, consts
from tests.system.data_sources.common_functions import (
    large_decimal_partition_test,
    DVT_CORE_TYPES_COLUMNS,
    DVT_TRICKY_DATES_COLUMNS,
    binary_key_assertions,
    connections_add_test,
    find_tables_test,
    id_column_row_validation_test,
    id_type_test_assertions,
    large_decimal_partition_test,
    null_not_null_assertions,
    raw_query_test,
    row_validation_many_columns_test,
    run_test_from_cli_args,
    schema_validation_test,
    column_validation_test,
    row_validation_test,
    custom_query_validation_test,
)
from tests.system.data_sources.test_bigquery import BQ_CONN
from tests.system.data_sources.common_functions import (
    partition_table_test,
    partition_query_test,
)

SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "pso_data_validator/public")

CONN = {
    consts.SOURCE_TYPE: consts.SOURCE_TYPE_SNOWFLAKE,
    "account": SNOWFLAKE_ACCOUNT,
    "user": SNOWFLAKE_USER,
    "password": SNOWFLAKE_PASSWORD,
    "database": SNOWFLAKE_DATABASE,
}

SNOWFLAKE_CONFIG = {
    # Specific Connection Config
    consts.CONFIG_SOURCE_CONN: CONN,
    consts.CONFIG_TARGET_CONN: CONN,
    # Validation Type
    consts.CONFIG_TYPE: "Column",
    # Configuration Required Depending on Validator Type
    consts.CONFIG_SCHEMA_NAME: "PSO_DATA_VALIDATOR.PUBLIC",
    consts.CONFIG_TABLE_NAME: "DVT_CORE_TYPES",
    consts.CONFIG_AGGREGATES: [
        {
            consts.CONFIG_TYPE: "count",
            consts.CONFIG_SOURCE_COLUMN: None,
            consts.CONFIG_TARGET_COLUMN: None,
            consts.CONFIG_FIELD_ALIAS: "count",
        },
    ],
    consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
    consts.CONFIG_FILTER_STATUS: None,
}


def test_count_validator():
    validator = data_validation.DataValidation(SNOWFLAKE_CONFIG, verbose=True)
    df = validator.execute()
    assert int(df["source_agg_value"][0]) > 0
    assert df["source_agg_value"][0] == df[consts.TARGET_AGG_VALUE][0]


def mock_get_connection_config(*args):
    if args[1] in ("snowflake-conn", "mock-conn"):
        return CONN
    elif args[1] == "bq-conn":
        return BQ_CONN


# Expected result from partitioning table on 3 keys
EXPECTED_PARTITION_FILTER = [
    [
        '(quarter_id != 1111) AND ("COURSE_ID" < \'ALG001\' OR "COURSE_ID" = \'ALG001\' AND ("QUARTER_ID" < 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" < true))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'ALG001\' OR "COURSE_ID" = \'ALG001\' AND ("QUARTER_ID" > 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" >= true)))) AND ("COURSE_ID" < \'ALG002  t0.\' OR "COURSE_ID" = \'ALG002  t0.\' AND ("QUARTER_ID" < 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" < true))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'ALG002  t0.\' OR "COURSE_ID" = \'ALG002  t0.\' AND ("QUARTER_ID" > 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" >= true)))) AND ("COURSE_ID" < \'ALG003\' OR "COURSE_ID" = \'ALG003\' AND ("QUARTER_ID" < 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" < false))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'ALG003\' OR "COURSE_ID" = \'ALG003\' AND ("QUARTER_ID" > 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" >= false)))) AND ("COURSE_ID" < \'ALG004\' OR "COURSE_ID" = \'ALG004\' AND ("QUARTER_ID" < 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" < false))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'ALG004\' OR "COURSE_ID" = \'ALG004\' AND ("QUARTER_ID" > 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" >= false)))) AND ("COURSE_ID" < \'St. Edward\'\'s\' OR "COURSE_ID" = \'St. Edward\'\'s\' AND ("QUARTER_ID" < 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" < true))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'St. Edward\'\'s\' OR "COURSE_ID" = \'St. Edward\'\'s\' AND ("QUARTER_ID" > 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" >= true)))) AND ("COURSE_ID" < \'St. John\'\'s\' OR "COURSE_ID" = \'St. John\'\'s\' AND ("QUARTER_ID" < 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" < true))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'St. John\'\'s\' OR "COURSE_ID" = \'St. John\'\'s\' AND ("QUARTER_ID" > 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" >= true)))) AND ("COURSE_ID" < \'St. Jude\'\'s\' OR "COURSE_ID" = \'St. Jude\'\'s\' AND ("QUARTER_ID" < 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" < false))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'St. Jude\'\'s\' OR "COURSE_ID" = \'St. Jude\'\'s\' AND ("QUARTER_ID" > 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" >= false)))) AND ("COURSE_ID" < \'St. Paul\'\'s\' OR "COURSE_ID" = \'St. Paul\'\'s\' AND ("QUARTER_ID" < 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" < false))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'St. Paul\'\'s\' OR "COURSE_ID" = \'St. Paul\'\'s\' AND ("QUARTER_ID" > 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" >= false))))',
    ],
    [
        '(quarter_id != 1111) AND ("COURSE_ID" < \'ALG001\' OR "COURSE_ID" = \'ALG001\' AND ("QUARTER_ID" < 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" < true))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'ALG001\' OR "COURSE_ID" = \'ALG001\' AND ("QUARTER_ID" > 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" >= true)))) AND ("COURSE_ID" < \'ALG002  t0.\' OR "COURSE_ID" = \'ALG002  t0.\' AND ("QUARTER_ID" < 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" < true))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'ALG002  t0.\' OR "COURSE_ID" = \'ALG002  t0.\' AND ("QUARTER_ID" > 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" >= true)))) AND ("COURSE_ID" < \'ALG003\' OR "COURSE_ID" = \'ALG003\' AND ("QUARTER_ID" < 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" < false))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'ALG003\' OR "COURSE_ID" = \'ALG003\' AND ("QUARTER_ID" > 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" >= false)))) AND ("COURSE_ID" < \'ALG004\' OR "COURSE_ID" = \'ALG004\' AND ("QUARTER_ID" < 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" < false))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'ALG004\' OR "COURSE_ID" = \'ALG004\' AND ("QUARTER_ID" > 5678 OR "QUARTER_ID" = 5678 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(2023, 8, 23) OR "REGISTRATION_DATE" = date_from_parts(2023, 8, 23) AND "APPROVED" >= false)))) AND ("COURSE_ID" < \'St. Edward\'\'s\' OR "COURSE_ID" = \'St. Edward\'\'s\' AND ("QUARTER_ID" < 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" < true))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'St. Edward\'\'s\' OR "COURSE_ID" = \'St. Edward\'\'s\' AND ("QUARTER_ID" > 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" >= true)))) AND ("COURSE_ID" < \'St. John\'\'s\' OR "COURSE_ID" = \'St. John\'\'s\' AND ("QUARTER_ID" < 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" < true))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'St. John\'\'s\' OR "COURSE_ID" = \'St. John\'\'s\' AND ("QUARTER_ID" > 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" >= true)))) AND ("COURSE_ID" < \'St. Jude\'\'s\' OR "COURSE_ID" = \'St. Jude\'\'s\' AND ("QUARTER_ID" < 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" < false))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'St. Jude\'\'s\' OR "COURSE_ID" = \'St. Jude\'\'s\' AND ("QUARTER_ID" > 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" >= false)))) AND ("COURSE_ID" < \'St. Paul\'\'s\' OR "COURSE_ID" = \'St. Paul\'\'s\' AND ("QUARTER_ID" < 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" < date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" < false))))',
        '(quarter_id != 1111) AND ("COURSE_ID" > \'St. Paul\'\'s\' OR "COURSE_ID" = \'St. Paul\'\'s\' AND ("QUARTER_ID" > 1234 OR "QUARTER_ID" = 1234 AND ("RECD_TIMESTAMP" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "RECD_TIMESTAMP" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("REGISTRATION_DATE" > date_from_parts(1969, 7, 20) OR "REGISTRATION_DATE" = date_from_parts(1969, 7, 20) AND "APPROVED" >= false))))',
    ],
]

# Notice the difference in case of column names and the quoting.
QUERY_PARTITION_FILTER = [
    [
        '"quarter_id" <> 1111 AND ("course_id" < \'ALG001\' OR "course_id" = \'ALG001\' AND ("quarter_id" < 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" < date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" < true))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'ALG001\' OR "course_id" = \'ALG001\' AND ("quarter_id" > 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" > date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" >= true)))) AND ("course_id" < \'ALG002  t0.\' OR "course_id" = \'ALG002  t0.\' AND ("quarter_id" < 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" < date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" < true))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'ALG002  t0.\' OR "course_id" = \'ALG002  t0.\' AND ("quarter_id" > 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" > date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" >= true)))) AND ("course_id" < \'ALG003\' OR "course_id" = \'ALG003\' AND ("quarter_id" < 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" < date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" < false))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'ALG003\' OR "course_id" = \'ALG003\' AND ("quarter_id" > 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" > date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" >= false)))) AND ("course_id" < \'ALG004\' OR "course_id" = \'ALG004\' AND ("quarter_id" < 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" < date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" < false))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'ALG004\' OR "course_id" = \'ALG004\' AND ("quarter_id" > 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" > date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" >= false)))) AND ("course_id" < \'St. Edward\'\'s\' OR "course_id" = \'St. Edward\'\'s\' AND ("quarter_id" < 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" < date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" < true))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'St. Edward\'\'s\' OR "course_id" = \'St. Edward\'\'s\' AND ("quarter_id" > 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" > date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" >= true)))) AND ("course_id" < \'St. John\'\'s\' OR "course_id" = \'St. John\'\'s\' AND ("quarter_id" < 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" < date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" < true))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'St. John\'\'s\' OR "course_id" = \'St. John\'\'s\' AND ("quarter_id" > 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" > date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" >= true)))) AND ("course_id" < \'St. Jude\'\'s\' OR "course_id" = \'St. Jude\'\'s\' AND ("quarter_id" < 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" < date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" < false))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'St. Jude\'\'s\' OR "course_id" = \'St. Jude\'\'s\' AND ("quarter_id" > 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" > date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" >= false)))) AND ("course_id" < \'St. Paul\'\'s\' OR "course_id" = \'St. Paul\'\'s\' AND ("quarter_id" < 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" < date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" < false))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'St. Paul\'\'s\' OR "course_id" = \'St. Paul\'\'s\' AND ("quarter_id" > 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" > date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" >= false))))',
    ],
    [
        '"quarter_id" <> 1111 AND ("course_id" < \'ALG001\' OR "course_id" = \'ALG001\' AND ("quarter_id" < 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" < date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" < true))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'ALG001\' OR "course_id" = \'ALG001\' AND ("quarter_id" > 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" > date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" >= true)))) AND ("course_id" < \'ALG002  t0.\' OR "course_id" = \'ALG002  t0.\' AND ("quarter_id" < 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" < date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" < true))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'ALG002  t0.\' OR "course_id" = \'ALG002  t0.\' AND ("quarter_id" > 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" > date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" >= true)))) AND ("course_id" < \'ALG003\' OR "course_id" = \'ALG003\' AND ("quarter_id" < 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" < date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" < false))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'ALG003\' OR "course_id" = \'ALG003\' AND ("quarter_id" > 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" > date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" >= false)))) AND ("course_id" < \'ALG004\' OR "course_id" = \'ALG004\' AND ("quarter_id" < 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" < date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" < false))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'ALG004\' OR "course_id" = \'ALG004\' AND ("quarter_id" > 5678 OR "quarter_id" = 5678 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" > date_from_parts(2023, 8, 23) OR "registration_date" = date_from_parts(2023, 8, 23) AND "approved" >= false)))) AND ("course_id" < \'St. Edward\'\'s\' OR "course_id" = \'St. Edward\'\'s\' AND ("quarter_id" < 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" < date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" < true))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'St. Edward\'\'s\' OR "course_id" = \'St. Edward\'\'s\' AND ("quarter_id" > 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" > date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" >= true)))) AND ("course_id" < \'St. John\'\'s\' OR "course_id" = \'St. John\'\'s\' AND ("quarter_id" < 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" < date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" < true))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'St. John\'\'s\' OR "course_id" = \'St. John\'\'s\' AND ("quarter_id" > 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 26, 16, 0, 0, 0) AND ("registration_date" > date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" >= true)))) AND ("course_id" < \'St. Jude\'\'s\' OR "course_id" = \'St. Jude\'\'s\' AND ("quarter_id" < 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" < date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" < false))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'St. Jude\'\'s\' OR "course_id" = \'St. Jude\'\'s\' AND ("quarter_id" > 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" > date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" >= false)))) AND ("course_id" < \'St. Paul\'\'s\' OR "course_id" = \'St. Paul\'\'s\' AND ("quarter_id" < 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" < timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" < date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" < false))))',
        '"quarter_id" <> 1111 AND ("course_id" > \'St. Paul\'\'s\' OR "course_id" = \'St. Paul\'\'s\' AND ("quarter_id" > 1234 OR "quarter_id" = 1234 AND ("recd_timestamp" > timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) OR "recd_timestamp" = timestamp_from_parts(2023, 8, 27, 15, 0, 0, 0) AND ("registration_date" > date_from_parts(1969, 7, 20) OR "registration_date" = date_from_parts(1969, 7, 20) AND "approved" >= false))))',
    ],
]


@pytest.mark.parametrize(
    "rows_per_partition,expected_partition_sizes",
    [(10, [10, 10, 10, 2]), (8, [8, 8, 8, 8]), (32, [32])],
)
@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_generate_partitions_rows_per_partition(
    rows_per_partition, expected_partition_sizes
):
    partition_table_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.TEST_GENERATE_PARTITIONS_V2",
        partition_num=None,
        rows_per_partition=rows_per_partition,
        expected_partition_count=len(expected_partition_sizes),
        expected_partition_sizes=expected_partition_sizes,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_generate_partitions(tmp_path: pathlib.Path):
    """Test generate table partitions on Snowflake"""
    partition_table_test(
        EXPECTED_PARTITION_FILTER,
        tables="PSO_DATA_VALIDATOR.PUBLIC.TEST_GENERATE_PARTITIONS_V2",
    )
    partition_query_test(
        QUERY_PARTITION_FILTER,
        tmp_path,
        tables="PSO_DATA_VALIDATOR.PUBLIC.TEST_GENERATE_PARTITIONS_V2",
        filters='"quarter_id" <> 1111',
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_generate_partitions_large_decimal_pk(tmp_path: pathlib.Path):
    """Test generate partitions on Snowflake with a large decimal primary key."""
    expected_filter = [
        [
            '"ID" < 323456789012345678901234567890',
            '"ID" >= 323456789012345678901234567890',
        ],
        [
            '"ID" < 323456789012345678901234567890',
            '"ID" >= 323456789012345678901234567890',
        ],
    ]
    partition_table_test(
        expected_filter,
        pk="id",
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_LARGE_DECIMALS",
        filters=None,
        partition_num=2,
        parts_per_file=2,
    )
    large_decimal_partition_test(
        tmp_path, table="PSO_DATA_VALIDATOR.PUBLIC.DVT_LARGE_DECIMALS"
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_schema_validation_core_types():
    """Snowflake to Snowflake dvt_core_types schema validation"""
    schema_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_CORE_TYPES", tc="mock-conn"
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_schema_validation_specific_types():
    """Snowflake to Snowflake test_specific_data_types schema validation"""
    schema_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.TEST_SPECIFIC_DATA_TYPES", tc="mock-conn"
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_schema_validation_core_types_to_bigquery():
    """Snowflake to BigQuery dvt_core_types schema validation"""
    schema_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_CORE_TYPES=pso_data_validator.dvt_core_types",
        tc="bq-conn",
        allow_list=(
            # Integer Snowflake NUMBERs to to BigQuery INT64.
            "decimal(38,0):int64"
        ),
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_schema_validation_not_null_vs_nullable():
    """Compares a source table with a BigQuery target and ensure we match/fail on nnot null/nullable correctly."""
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "validate",
            "schema",
            "-sc=snowflake-conn",
            "-tc=bq-conn",
            "-tbls=PUBLIC.DVT_NULL_NOT_NULL=pso_data_validator.dvt_null_not_null",
        ]
    )
    df = run_test_from_cli_args(args)
    null_not_null_assertions(df)


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_core_types():
    """Snowflake to Snowflake dvt_core_types column validation"""
    # TODO Change --sum/min/max to '*' when issue-916 is complete (support for col_tstz)
    cols = "COL_INT8,COL_INT16,COL_INT32,COL_INT64,COL_DEC_20,COL_DEC_38,COL_DEC_10_2,COL_FLOAT32,COL_FLOAT64,COL_VARCHAR_30,COL_CHAR_2,COL_STRING,COL_DATE,COL_DATETIME"
    column_validation_test(
        tc="mock-conn",
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_CORE_TYPES",
        filters="id>0 AND col_int8>0",
        grouped_columns="col_varchar_30",
        sum_cols=cols,
        min_cols=cols,
        max_cols=cols,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_core_types_to_bigquery():
    """Snowflake to BigQuery dvt_core_types column validation"""
    # TODO Add col_tstz to cols and std_cols when issue-916 is complete
    cols = ",".join(
        [
            _
            for _ in DVT_CORE_TYPES_COLUMNS
            if _ not in ("id", "col_float32", "col_tstz")
        ]
    )
    # Excluded col_dec_20,col_dec_38 from std_cols because they overflow STDDEV_SAMP fuction:
    # SELECT stddev("COL_DEC_20") FROM pso_data_validator.public."DVT_CORE_TYPES";
    #   Value overflow in a SUM aggregate
    # Excluded col_float64 from std_cols due to STDDEV_SAMP inconsistent results. See issue-1540.
    std_cols = ",".join(
        [
            _
            for _ in DVT_CORE_TYPES_COLUMNS
            if _ not in ("id", "col_float64", "col_dec_20", "col_dec_38", "col_tstz")
        ]
    )
    column_validation_test(
        tc="bq-conn",
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_CORE_TYPES=pso_data_validator.dvt_core_types",
        sum_cols=cols,
        min_cols=cols,
        max_cols=cols,
        avg_cols=cols,
        std_cols=std_cols,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_tricky_dates_to_bigquery():
    """Test with date values that are at the extremes, e.g. 9999-12-31."""
    cols = ",".join(DVT_TRICKY_DATES_COLUMNS)
    column_validation_test(
        tc="bq-conn",
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_TRICKY_DATES=pso_data_validator.dvt_tricky_dates",
        min_cols=cols,
        max_cols=cols,
        sum_cols=cols,
        wildcard_include_timestamp=True,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_large_decimals_to_bigquery():
    """Snowflake to BigQuery dvt_large_decimals column validation."""
    cols = "col_dec_18,col_dec_38_9,col_dec_38_30,col_dec_38"
    column_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_LARGE_DECIMALS=pso_data_validator.dvt_large_decimals",
        tc="bq-conn",
        count_cols=cols,
        min_cols=cols,
        sum_cols=cols,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_large_decimals_to_bigquery_mismatch():
    """Snowflake to BigQuery dvt_large_decimals column validation on columns we expect to have a mismatch.

    Regression test for:
      https://github.com/GoogleCloudPlatform/professional-services-data-validator/issues/1007
    """
    cols = "col_dec_18_fail,col_dec_18_1_fail"
    df = column_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_LARGE_DECIMALS=pso_data_validator.dvt_large_decimals",
        tc="bq-conn",
        count_cols=cols,
        sum_cols=cols,
        expected_rows=2,
    )
    # The columns below have mismatching data and should be in the Dataframe.
    assert "sum__col_dec_18_fail" in df[consts.VALIDATION_NAME].values
    assert "sum__col_dec_18_1_fail" in df[consts.VALIDATION_NAME].values


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_core_types():
    """Snowflake to Snowflake dvt_core_types row validation"""
    row_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_CORE_TYPES",
        tc="mock-conn",
        filters="id>0 AND col_int8>0",
        # TODO Change --hash to '*' when issue-916 is complete (support for col_tstz)
        hash="COL_INT8,COL_INT16,COL_INT32,COL_INT64,COL_DEC_20,COL_DEC_38,COL_DEC_10_2,COL_FLOAT32,COL_FLOAT64,COL_VARCHAR_30,COL_CHAR_2,COL_STRING,COL_DATE,COL_DATETIME",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_core_types_auto_pks():
    """Test auto population of -pks from Snowflake defined constraint."""
    row_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_CORE_TYPES",
        tc="mock-conn",
        hash="col_int8,col_int16",
        primary_keys=None,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_core_types_to_bigquery():
    """Snowflake to BigQuery dvt_core_types row validation"""
    row_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_CORE_TYPES=pso_data_validator.dvt_core_types",
        tc="bq-conn",
        # TODO Change --hash to '*' when issue-916 is complete (support for col_tstz)
        hash="col_int8,col_int16,col_int32,col_int64,col_dec_20,col_dec_38,col_dec_10_2,col_float64,col_varchar_30,col_char_2,col_string,col_date,col_datetime",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_binary_pk_to_bigquery():
    """Snowflake to BigQuery dvt_binary row validation.
    This is testing binary primary key join columns.
    Includes random row filter test.
    """
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "validate",
            "row",
            "-sc=snowflake-conn",
            "-tc=bq-conn",
            "-tbls=PSO_DATA_VALIDATOR.PUBLIC.DVT_BINARY=pso_data_validator.dvt_binary",
            "--primary-keys=binary_id",
            "--hash=int_id,other_data",
            "--use-random-row",
            "--random-row-batch-size=5",
        ]
    )
    df = run_test_from_cli_args(args)
    binary_key_assertions(df)


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_comp_fields_binary_values_to_bigquery():
    """dvt_binary row validation with comparison fields."""
    row_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_BINARY=pso_data_validator.dvt_binary",
        tc="bq-conn",
        primary_keys="int_id",
        comp_fields="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_char_pk_to_bigquery():
    """Test padded char primary key join columns.

    Snowflake currently deviates from common CHAR semantics in that strings
    shorter than the maximum length are not space-padded at the end.
    This test is skipped.
    """
    pytest.skip(
        "Skipping test_row_validation_char_pk_to_bigquery because of Snowflake CHAR semantics"
    )
    # TODO Remove use_random_row option below when issue-1445 is actioned.
    id_column_row_validation_test(
        "PSO_DATA_VALIDATOR.PUBLIC.DVT_CHAR_ID=pso_data_validator.dvt_char_id",
        use_random_row=False,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_datetime_pk_to_bigquery():
    """Test datetime primary key join columns"""
    # TODO Remove use_random_row option below when issue-1445 is actioned.
    id_column_row_validation_test(
        "PSO_DATA_VALIDATOR.PUBLIC.DVT_DATETIME_ID=pso_data_validator.dvt_datetime_id",
        use_random_row=False,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_large_decimals_to_bigquery():
    """Snowflake to BigQuery dvt_large_decimals row validation.
    See https://github.com/GoogleCloudPlatform/professional-services-data-validator/issues/956
    This is testing large decimals for the primary key join column plus the hash columns.
    """
    row_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_LARGE_DECIMALS=pso_data_validator.dvt_large_decimals",
        tc="bq-conn",
        hash="id,col_data,col_dec_18,col_dec_38,col_dec_38_9,col_dec_38_30",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_pangrams_to_bigquery():
    """Snowflake to BigQuery dvt_pangrams row validation.
    This is testing comparisons across a wider set of characters than standard test data.
    """
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "validate",
            "row",
            "-sc=snowflake-conn",
            "-tc=bq-conn",
            "-tbls=PSO_DATA_VALIDATOR.PUBLIC.DVT_PANGRAMS=pso_data_validator.dvt_pangrams",
            "--primary-keys=id",
            "--hash=*",
        ]
    )
    df = run_test_from_cli_args(args)
    id_type_test_assertions(df)


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_tricky_dates_to_bigquery():
    """Test with date values that are at the extremes, e.g. 9999-12-31."""
    cols = ",".join(DVT_TRICKY_DATES_COLUMNS)
    row_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_TRICKY_DATES=pso_data_validator.dvt_tricky_dates",
        tc="bq-conn",
        hash=cols,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_tricky_strings_to_bigquery():
    """Test with string values containing special characters."""
    row_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_TRICKY_STRINGS=pso_data_validator.dvt_tricky_strings",
        tc="bq-conn",
        hash="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_custom_query_validation_core_types():
    """Snowflake to Snowflake dvt_core_types custom-query validation"""
    custom_query_validation_test(
        tc="mock-conn",
        # TODO Change to 'select *' when issue-916 is complete (support for col_tstz)
        source_query="select col_int8,col_int16,col_int32,col_int64,col_dec_20,col_dec_38,col_dec_10_2,col_float64,col_varchar_30,col_char_2,col_string,col_date,col_datetime from PSO_DATA_VALIDATOR.PUBLIC.DVT_CORE_TYPES",
        target_query="select col_int8,col_int16,col_int32,col_int64,col_dec_20,col_dec_38,col_dec_10_2,col_float64,col_varchar_30,col_char_2,col_string,col_date,col_datetime from PSO_DATA_VALIDATOR.PUBLIC.DVT_CORE_TYPES",
        count_cols="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_find_tables():
    """Snowflake to Snowflake test of find-tables command."""
    pytest.skip("Skipping test_find_tables until issue 1198 has been resolved.")
    find_tables_test(tc="mock-conn", allowed_schema="PSO_DATA_VALIDATOR.PUBLIC")


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_many_columns():
    """Snowflake dvt_many_cols row validation.
    This is testing many columns logic for --hash, there's a Teradata test for --concat.
    """
    row_validation_many_columns_test(
        schema="PSO_DATA_VALIDATOR.PUBLIC",
        table="DVT_MANY_COLS",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_custom_query_row_validation_many_columns():
    """Snowflake dvt_many_cols custom-query row validation.
    This is testing many columns logic for --hash, there's a Teradata test for --concat.
    """
    row_validation_many_columns_test(
        validation_type="custom-query",
        schema="PSO_DATA_VALIDATOR.PUBLIC",
        table="DVT_MANY_COLS",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_schema_validation_identifiers():
    """Test schema validation on a table with special characters in table and column names."""
    schema_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT-IDENTIFIER$_#",
        tc="mock-conn",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_identifiers():
    """Test column validation on a table with special characters in table and column names."""
    column_validation_test(
        tc="mock-conn",
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT-IDENTIFIER$_#",
        count_cols="*",
        filters="'COL#HASH' IS NOT NULL",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_identifiers():
    """Test row validation on a table with special characters in table and column names."""
    row_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT-IDENTIFIER$_#",
        tc="mock-conn",
        hash="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_schema_validation_reserved_words():
    """Test schema validation on a table with reserved words in column names."""
    schema_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_RESERVED_WORD_COLUMNS",
        tc="mock-conn",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_reserved_words():
    """Test column validation on a table with reserved words in column names."""
    column_validation_test(
        tc="mock-conn",
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_RESERVED_WORD_COLUMNS",
        count_cols="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_reserved_words():
    """Test row validation on a table with reserved words in column names."""
    row_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_RESERVED_WORD_COLUMNS",
        tc="mock-conn",
        hash="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_comp_fields_reserved_words():
    """Test row validation on a table with reserved words in column names."""
    row_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_RESERVED_WORD_COLUMNS",
        tc="mock-conn",
        comp_fields="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_composite_pk_to_bigquery():
    """Test composite primary key (integer, varchar, char) row validation with random row sampling."""
    df = row_validation_test(
        tables="PSO_DATA_VALIDATOR.PUBLIC.DVT_COMPOSITE_PK",
        tc="bq-conn",
        hash="*",
        primary_keys="key1,key2,key3",
        use_random_row=True,
        random_row_batch_size=5,
        filter_status=None,
    )
    assert len(df) == 5
    assert (df["validation_status"] == consts.VALIDATION_STATUS_SUCCESS).all()


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_raw_query_dvt_row_types(capsys):
    """Test data-validation query command."""
    raw_query_test(capsys, table="PSO_DATA_VALIDATOR.PUBLIC.DVT_CORE_TYPES")


####################
# CONNECTIONS TESTS
####################
def test_connections_add(caplog, tmp_path, monkeypatch):
    """Test data-validation connections add command."""
    conn_args = [
        "--account",
        SNOWFLAKE_ACCOUNT,
        "--user",
        SNOWFLAKE_USER,
        "--password",
        SNOWFLAKE_PASSWORD,
        "--database",
        SNOWFLAKE_DATABASE,
    ]
    connections_add_test(
        caplog, consts.SOURCE_TYPE_SNOWFLAKE, conn_args, tmp_path, monkeypatch
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_generate_partitions_large_decimal_keys(tmp_path):
    large_decimal_partition_test(
        tmp_path, table="PSO_DATA_VALIDATOR.PUBLIC.DVT_LARGE_DECIMALS"
    )
