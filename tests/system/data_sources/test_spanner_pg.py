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

"""System tests for Spanner databases using the PostgreSQL dialect.

Test tables are defined in tests/resources/spanner_pg_test_tables.sql. They mirror
the GoogleSQL Spanner test tables under the pso_data_validator schema.
"""

from decimal import Decimal
import json
import os
from unittest import mock

import pytest

from data_validation import __main__ as main
from data_validation import (
    cli_tools,
    clients,
    consts,
    find_tables,
    validation_runner,
)
from tests.system.data_sources.common_functions import (
    DVT_CORE_TYPES_COLUMNS,
    DVT_TRICKY_DATES_COLUMNS,
    binary_key_assertions,
    column_validation_test,
    connections_add_test,
    custom_query_validation_test,
    find_tables_test,
    id_column_query_row_validation_test,
    id_column_row_validation_test,
    id_type_test_assertions,
    null_not_null_assertions,
    partition_table_test,
    raw_query_test,
    row_validation_many_columns_test,
    row_validation_test,
    run_test_from_cli_args,
    schema_validation_test,
)
from tests.system.data_sources.test_bigquery import BQ_CONN

PROJECT_ID = os.environ["PROJECT_ID"]
SPANNER_INSTANCE = os.getenv("SPANNER_INSTANCE", "span1")
SPANNER_PG_DATABASE = os.getenv("SPANNER_PG_DATABASE", "pso_data_validator_postgres")

SPANNER_PG_CONN = {
    consts.SOURCE_TYPE: consts.SOURCE_TYPE_SPANNER,
    "project_id": PROJECT_ID,
    "instance_id": SPANNER_INSTANCE,
    "database_id": SPANNER_PG_DATABASE,
}

# Spanner PostgreSQL numeric has no precision or scale. BigQuery's dvt_core_types uses
# NUMERIC (decimal(38,9)) and BIGNUMERIC (decimal(76,38)).
DECIMAL_ALLOW_LIST = "decimal:decimal(38,9),decimal:decimal(76,38)"


def mock_get_connection_config(*args):
    if args[1] in ("spanner-pg-conn", "mock-conn"):
        return SPANNER_PG_CONN
    elif args[1] == "bq-conn":
        return BQ_CONN


###############################
# SCHEMA VALIDATION
###############################
@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_schema_validation_core_types():
    """Spanner PostgreSQL to Spanner PostgreSQL dvt_core_types schema validation."""
    schema_validation_test(tables="pso_data_validator.dvt_core_types", tc="mock-conn")


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_schema_validation_core_types_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_core_types schema validation."""
    schema_validation_test(
        tables="pso_data_validator.dvt_core_types",
        tc="bq-conn",
        allow_list=(
            # BigQuery does not have a float32 type.
            "float32:float64,"
            # Spanner does not have a timezone-naive datetime type.
            "timestamp('UTC'):timestamp,"
            + DECIMAL_ALLOW_LIST
        ),
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_schema_validation_not_null_vs_nullable():
    """Compares a source table with a BigQuery target and ensure we match/fail on not null/nullable correctly."""
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "validate",
            "schema",
            "-sc=mock-conn",
            "-tc=bq-conn",
            "-tbls=pso_data_validator.dvt_null_not_null",
            # Spanner does not have a timezone-naive datetime type.
            "--allow-list=timestamp('UTC'):timestamp,!timestamp('UTC'):!timestamp",
        ]
    )
    df = run_test_from_cli_args(args)
    null_not_null_assertions(df)


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_schema_validation_reserved_words():
    """Test schema validation on a table with reserved words in column names."""
    schema_validation_test(
        tables="pso_data_validator.dvt_reserved_word_columns",
        tc="mock-conn",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_schema_validation_bool():
    """Spanner PostgreSQL to Spanner PostgreSQL dvt_bool schema validation."""
    schema_validation_test(tables="pso_data_validator.dvt_bool", tc="mock-conn")


###############################
# COLUMN VALIDATION
###############################
@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_core_types():
    """Spanner PostgreSQL to Spanner PostgreSQL dvt_core_types column validation."""
    column_validation_test(
        tc="mock-conn",
        tables="pso_data_validator.dvt_core_types",
        filters="id>0 AND col_int8>0",
        grouped_columns="col_varchar_30",
        sum_cols="*",
        min_cols="*",
        max_cols="*",
        avg_cols="*",
        std_cols="*",
        wildcard_include_timestamp=True,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_core_types_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_core_types column validation."""
    # Excluded col_float32 because BigQuery does not have an exact same type and
    # float32/64 are lossy and cannot be compared.
    # Excluded col_datetime because Spanner stores it as a timezone-aware TIMESTAMP
    # (interpreted in America/Los_Angeles) while BigQuery stores naive DATETIME
    # (see issue-1061).
    cols = ",".join(
        [
            _
            for _ in DVT_CORE_TYPES_COLUMNS
            if _ not in ("id", "col_float32", "col_datetime")
        ]
    )
    column_validation_test(
        tc="bq-conn",
        tables="pso_data_validator.dvt_core_types",
        grouped_columns="col_varchar_30",
        sum_cols=cols,
        min_cols=cols,
        max_cols=cols,
        avg_cols=cols,
        std_cols=cols,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_many_columns():
    """dvt_many_cols column validation."""
    column_validation_test(
        tc="mock-conn",
        tables="pso_data_validator.dvt_many_cols",
        count_cols="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_decimals_to_bigquery():
    """dvt_decimals column validation."""
    cols = "col_dec_16_8"
    column_validation_test(
        tables="pso_data_validator.dvt_decimals",
        tc="bq-conn",
        count_cols=cols,
        min_cols=cols,
        sum_cols=cols,
        avg_cols=cols,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_large_decimals_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_large_decimals column validation."""
    cols = "col_dec_18,col_dec_38_9"
    column_validation_test(
        tables="pso_data_validator.dvt_large_decimals",
        tc="bq-conn",
        count_cols=cols,
        min_cols=cols,
        sum_cols=cols,
        avg_cols=cols,
        std_cols=cols,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_large_decimals_to_bigquery_mismatch():
    """Spanner PostgreSQL to BigQuery dvt_large_decimals column validation on columns we expect to have a mismatch.

    Regression test for:
      https://github.com/GoogleCloudPlatform/professional-services-data-validator/issues/1007
    """
    cols = "col_dec_18_fail,col_dec_18_1_fail"
    df = column_validation_test(
        tables="pso_data_validator.dvt_large_decimals",
        tc="bq-conn",
        count_cols=cols,
        sum_cols=cols,
        expected_rows=2,
    )
    assert "sum__col_dec_18_fail" in df[consts.VALIDATION_NAME].values
    assert "sum__col_dec_18_1_fail" in df[consts.VALIDATION_NAME].values


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_tricky_dates_to_bigquery():
    """Test with date values that are at the extremes, e.g. 9999-12-31."""
    cols = ",".join(DVT_TRICKY_DATES_COLUMNS)
    column_validation_test(
        tc="bq-conn",
        tables="pso_data_validator.dvt_tricky_dates",
        min_cols=cols,
        max_cols=cols,
        sum_cols=cols,
        grouped_columns="id",
        wildcard_include_timestamp=True,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_reserved_words():
    """Test column validation on a table with reserved words in column names."""
    column_validation_test(
        tc="mock-conn",
        tables="pso_data_validator.dvt_reserved_word_columns",
        count_cols="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_pangrams_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_pangrams column validation.
    This is testing comparisons across a wider set of characters than standard test data.
    """
    column_validation_test(
        tc="bq-conn",
        tables="pso_data_validator.dvt_pangrams",
        sum_cols="words",
        min_cols="words",
        max_cols="words",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_uuid_to_bigquery():
    """Test column validation with UUID column and primary key to BigQuery."""
    column_validation_test(
        tables="pso_data_validator.dvt_uuid_id",
        count_cols="*",
        sum_cols="*",
        min_cols="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_column_validation_uuid_from_bigquery():
    """Test column validation with BigQuery STRING UUIDs as source and Spanner PostgreSQL uuid as target."""
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "validate",
            "column",
            "-sc=bq-conn",
            "-tc=spanner-pg-conn",
            "-tbls=pso_data_validator.dvt_uuid_id",
            "--filter-status=fail",
            "--count=*",
            "--min=*",
            "--max=*",
        ]
    )
    df = run_test_from_cli_args(args)
    assert len(df) == 0, f"Unexpected validation failures: {df}"


###############################
# ROW VALIDATION
###############################
@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_spanner_pg_dry_run(capsys):
    """Test Spanner PostgreSQL dry run mode and validate the generated SQL."""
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
    source_query = dry_run["source_query"]
    # The Spanner PostgreSQL specific parts of the generated SQL.
    assert "FROM pso_data_validator.dvt_core_types AS t5" in source_query
    assert "array_to_string(ARRAY[t2.rstrip__ifnull__cast__col_string], '')" in (
        source_query
    )
    assert "sha256(CAST(t3.concat__all AS BYTEA)) AS hash__all" in source_query
    assert "encode(" not in source_query


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_core_types():
    """Spanner PostgreSQL to Spanner PostgreSQL dvt_core_types row validation."""
    row_validation_test(
        tc="mock-conn",
        hash="*",
        filters="id>0 AND col_int8>0",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_concat_core_types():
    """Spanner PostgreSQL to Spanner PostgreSQL dvt_core_types row validation with --concat."""
    row_validation_test(
        tc="mock-conn",
        concat="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_core_types_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_core_types row validation."""
    row_validation_test(
        tc="bq-conn",
        # col_date and col_datetime are excluded for the same reason as test_spanner.py
        # (issue-1061).
        hash="col_int8,col_int16,col_int32,col_int64,col_dec_20,col_dec_38,col_dec_10_2,col_float32,col_float64,col_varchar_30,col_string,col_tstz",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_core_types_auto_pks():
    """Test auto population of -pks from the Spanner PostgreSQL primary key."""
    row_validation_test(
        tc="mock-conn",
        hash="col_int8,col_int16",
        primary_keys=None,
    )


@pytest.mark.parametrize(
    "table,expected",
    [
        ("dvt_core_types", ["id"]),
        # Table names are matched case sensitively, as in PostgreSQL.
        ("DVT_CORE_TYPES", []),
        # Composite keys are returned in key order.
        ("dvt_composite_pk", ["key1", "key2", "key3"]),
        # Views have no primary key.
        ("dvt_core_types_vw", []),
    ],
)
def test_list_primary_key_columns(table: str, expected: list):
    """Test Spanner PostgreSQL primary key detection directly from the client."""
    client = clients.get_data_client(SPANNER_PG_CONN)
    assert client.list_primary_key_columns("pso_data_validator", table) == expected


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_comp_fields_core_types():
    """Spanner PostgreSQL to Spanner PostgreSQL dvt_core_types row validation with --comparison-fields."""
    row_validation_test(
        tc="mock-conn",
        comp_fields="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_comp_fields_core_types_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_core_types row validation with --comparison-fields."""
    # Excluded col_float32 because BigQuery does not have an exact same type and
    # float32/64 are lossy and cannot be compared.
    # Excluded col_datetime for the same reason as test_spanner.py (issue-1061).
    cols = ",".join(
        [
            _
            for _ in DVT_CORE_TYPES_COLUMNS
            if _ not in ("id", "col_float32", "col_datetime")
        ]
    )
    row_validation_test(
        tc="bq-conn",
        comp_fields=cols,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_decimals_to_bigquery():
    """dvt_decimals row validation."""
    row_validation_test(
        tables="pso_data_validator.dvt_decimals",
        tc="bq-conn",
        hash="id,col_dec_16_8",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_large_decimals_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_large_decimals row validation.
    The id values match the GoogleSQL Spanner table, not BigQuery, so we join on col_data.
    """
    row_validation_test(
        tables="pso_data_validator.dvt_large_decimals",
        tc="bq-conn",
        primary_keys="col_data",
        hash="col_dec_18,col_dec_38_9",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_tricky_dates_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_tricky_dates row validation using --hash."""
    row_validation_test(
        tables="pso_data_validator.dvt_tricky_dates",
        tc="bq-conn",
        hash=",".join(DVT_TRICKY_DATES_COLUMNS),
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_comp_fields_tricky_dates_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_tricky_dates row validation using --comparison-fields."""
    row_validation_test(
        tables="pso_data_validator.dvt_tricky_dates",
        tc="bq-conn",
        comp_fields=",".join(DVT_TRICKY_DATES_COLUMNS),
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_reserved_words():
    """Test row validation using --hash on a table with reserved words in column names."""
    row_validation_test(
        tables="pso_data_validator.dvt_reserved_word_columns",
        tc="mock-conn",
        hash="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_comp_fields_reserved_words():
    """Test row validation using --comparison-fields on a table with reserved words in column names."""
    row_validation_test(
        tables="pso_data_validator.dvt_reserved_word_columns",
        tc="mock-conn",
        comp_fields="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_hash_bool_to_bigquery():
    """Test row validation using --hash on a table with bool data types."""
    row_validation_test(
        tables="pso_data_validator.dvt_bool",
        tc="bq-conn",
        hash="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_comp_fields_bool_to_bigquery():
    """Test row validation using --comparison-fields on a table with bool data types."""
    row_validation_test(
        tables="pso_data_validator.dvt_bool",
        tc="bq-conn",
        comp_fields="col_bool_dec,col_bool_int,col_bool_ch1,col_bool_chy",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_pangrams_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_pangrams row validation.
    This is testing comparisons across a wider set of characters than standard test data.
    """
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "validate",
            "row",
            "-sc=mock-conn",
            "-tc=bq-conn",
            "-tbls=pso_data_validator.dvt_pangrams",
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
def test_varchar_pk_row_validation_to_bigquery():
    """Test varchar primary keys."""
    id_column_row_validation_test("pso_data_validator.dvt_varchar_id")


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_uuid_hash_to_bigquery():
    """Test row validation with UUID column and primary key to BigQuery."""
    row_validation_test(
        tables="pso_data_validator.dvt_uuid_id",
        hash="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_uuid_comp_to_bigquery():
    """Test row validation using --comparison-fields with UUID columns to BigQuery."""
    row_validation_test(
        tables="pso_data_validator.dvt_uuid_id",
        comp_fields="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_datetime_pk_to_bigquery():
    """Test datetime primary key join columns."""
    id_column_row_validation_test(
        "pso_data_validator.dvt_datetime_id",
        use_random_row=False,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_binary_pk_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_binary row validation.
    This is testing binary primary key join columns.
    Includes random row filter test.
    """
    pytest.skip(
        "Spanner PostgreSQL has no SQL hex function, so binary primary keys are not "
        "supported (see docs/limitations.md)."
    )
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "validate",
            "row",
            "-sc=mock-conn",
            "-tc=bq-conn",
            "-tbls=pso_data_validator.dvt_binary",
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
def test_row_validation_decimal_pk_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_decimals row validation.
    This is testing decimal primary key join columns.
    """
    row_validation_test(
        tables="pso_data_validator.dvt_decimals",
        hash="*",
        primary_keys="col_dec_16_8",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_comp_fields_binary_values_to_bigquery():
    """dvt_binary row validation with comparison fields."""
    row_validation_test(
        tables="pso_data_validator.dvt_binary",
        tc="bq-conn",
        primary_keys="int_id",
        comp_fields="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_many_columns():
    """Spanner PostgreSQL dvt_many_cols row validation (400 columns)."""
    row_validation_many_columns_test(expected_config_managers=3)


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_tricky_strings_to_bigquery():
    """Test with string values containing special characters."""
    row_validation_test(
        tables="pso_data_validator.dvt_tricky_strings",
        tc="bq-conn",
        hash="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_row_validation_composite_pk_to_bigquery():
    """Test composite primary key (integer, varchar, char) row validation with random row sampling."""
    df = row_validation_test(
        tables="pso_data_validator.dvt_composite_pk",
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
def test_row_validation_vol_composite_pk_to_bigquery():
    """Test composite primary key high volume row sampling validation."""
    pytest.skip(
        "Spanner PostgreSQL rejects more than 50 composite key tuples in one IN list "
        "and more than 1000 functions in one query (see docs/limitations.md)."
    )
    df = row_validation_test(
        tables="pso_data_validator.dvt_vol_composite_pk",
        tc="bq-conn",
        hash="*",
        primary_keys="key1,key2,key3",
        use_random_row=True,
        random_row_batch_size=5000,
    )
    assert len(df) == 0


###############################
# CUSTOM QUERY VALIDATIONS
###############################
@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_custom_query_validation_core_types():
    """Spanner PostgreSQL to Spanner PostgreSQL dvt_core_types custom-query validation."""
    custom_query_validation_test(
        tc="mock-conn",
        count_cols="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_custom_query_column_validation_core_types_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_core_types custom-query column validation."""
    custom_query_validation_test(
        tc="bq-conn",
        count_cols="*",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_custom_query_row_validation_core_types_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_core_types custom-query row comparison-fields validation."""
    custom_query_validation_test(
        validation_type="row",
        tc="bq-conn",
        source_query="select id,col_int64,COL_VARCHAR_30,col_date from pso_data_validator.dvt_core_types",
        target_query="select id,col_int64,col_varchar_30,COL_DATE from pso_data_validator.dvt_core_types",
        comp_fields="col_int64,col_varchar_30,col_date",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_custom_query_row_validation_decimal_pk_to_bigquery():
    """Spanner PostgreSQL to BigQuery dvt_decimals decimal primary key custom-query row validation."""
    custom_query_validation_test(
        validation_type="row",
        source_query="select * from pso_data_validator.dvt_decimals",
        target_query="select * from pso_data_validator.dvt_decimals",
        hash="*",
        primary_keys="col_dec_16_8",
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_varchar_pk_query_row_validation_to_bigquery():
    """Test varchar primary keys on custom query."""
    id_column_query_row_validation_test("pso_data_validator.dvt_varchar_id")


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_custom_query_row_validation_many_columns():
    """Spanner PostgreSQL dvt_many_cols custom-query row validation."""
    row_validation_many_columns_test(
        validation_type="custom-query", expected_config_managers=3
    )


############################
# GENERATE PARTITIONS TESTS
############################
@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_generate_and_run_partitions():
    """Test generate and execute partition configs with Spanner PostgreSQL as the target.

    Spanner PostgreSQL does not support ROW_NUMBER(), which generate-table-partitions
    runs on the source connection, so BigQuery is the source.
    """
    partition_table_test(
        sc="bq-conn",
        tc="mock-conn",
        partition_num=2,
        filters=None,
        expected_rows=32,
    )


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_generate_partitions_large_decimal_keys():
    """Test partitioning on a decimal key with Spanner PostgreSQL as the target.

    The Spanner PostgreSQL id values have 29 digits, one fewer than BigQuery, so the
    BigQuery source query shortens them to match.
    """
    partition_table_test(
        sc="bq-conn",
        expected_ids=[Decimal(f"{i}2345678901234567890123456789") for i in range(1, 6)],
        tables="pso_data_validator.dvt_large_decimals",
        pk="id",
        filters=None,
        comparison="--comparison-fields=col_data",
        query_args=(
            "-sq=SELECT CAST(SUBSTR(CAST(id AS STRING), 1, 29) AS NUMERIC) AS id, col_data FROM pso_data_validator.dvt_large_decimals",
            "-tq=SELECT id, col_data FROM pso_data_validator.dvt_large_decimals",
        ),
    )


####################
# CONNECTIONS TESTS
####################
def test_get_data_client_postgresql_dialect():
    """Connecting to a PostgreSQL dialect database returns SpannerPostgresBackend."""
    client = clients.get_data_client(SPANNER_PG_CONN, verify_connection=True)
    assert client.name == "spanner_postgres"
    assert "pso_data_validator" in client.list_databases()
    assert "dvt_core_types" in client.list_tables(database="pso_data_validator")


def test_connections_add(caplog, tmp_path, monkeypatch):
    """Test data-validation connections add command."""
    conn_args = [
        "--project-id",
        PROJECT_ID,
        "--instance-id",
        SPANNER_INSTANCE,
        "--database-id",
        SPANNER_PG_DATABASE,
    ]
    connections_add_test(
        caplog, consts.SOURCE_TYPE_SPANNER, conn_args, tmp_path, monkeypatch
    )


##################
# RAW QUERY TESTS
##################
@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_raw_query_dvt_row_types(capsys):
    """Test data-validation query command."""
    raw_query_test(capsys, table="pso_data_validator.dvt_core_types")


##############################
# FIND-TABLE VALIDATION TESTS
##############################
@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_find_tables():
    """Spanner PostgreSQL to BigQuery test of find-tables command."""
    find_tables_test()


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_find_views_and_tables():
    """Spanner PostgreSQL to BigQuery test of find-tables command including views."""
    find_tables_test(include_views=True)


@mock.patch(
    "data_validation.state_manager.StateManager.get_connection_config",
    new=mock_get_connection_config,
)
def test_cli_find_tables():
    """Spanner PostgreSQL to Spanner PostgreSQL find-tables across all schemas.

    Views are excluded by default.
    """
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(
        [
            "find-tables",
            "-sc=mock-conn",
            "-tc=mock-conn",
        ]
    )
    tables = json.loads(find_tables.find_tables_using_string_matching(args))
    found = {
        (_["schema_name"], _["table_name"], _["target_schema_name"])
        for _ in tables
        if _["table_name"] == _["target_table_name"]
    }
    assert ("pso_data_validator", "dvt_core_types", "pso_data_validator") in found
    assert ("pso_data_validator", "array_table", "pso_data_validator") in found
    assert not any(_["table_name"] == "dvt_core_types_vw" for _ in tables)
