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
import logging
import os
import yaml
from unittest import mock

import pytest

from data_validation import cli_tools, consts, gcs_helper

TEST_CONN = '{"source_type":"Example"}'
VALIDATE_COLUMN_ARGS = ["column", "-sc", "src", "-tc", "tgt", "-tbls", "a.b,c.d"]
CLI_ARGS = {
    "command": "validate",
    "validate_cmd": "column",
    "source_conn": TEST_CONN,
    "target_conn": TEST_CONN,
    "tables_list": "my_schema.my_table",
    "sum": "col_a,col_b",
    "count": "col_a,col_b",
    "config_file": "example_test.yaml",
    "labels": "name=test_run",
    "threshold": 30.0,
    "run_id": "aa000000-0000-0000-0000-000000000001",
    "verbose": True,
}

# NOTE: The following constants depend on each other:
# CLI_ADD_CONNECTION_ARGS, EXPECTED_CONNECTION_NAME, CLI_EXPECTED_CONNECTION_FILE_PATH, and CLI_EXPECTED_CONNECTION
# If you change the any of those constant values, please update all others that rely on it.

CLI_ADD_CONNECTION_ARGS = [
    "connections",
    "add",
    "--connection-name",
    "test",
    consts.SOURCE_TYPE_BIGQUERY,
    "--project-id",
    "example-project",
]

EXPECTED_CONNECTION_NAME = "test"

CLI_EXPECTED_CONNECTION_FILE_PATH = (
    f"~/.config/google-pso-data-validator/{EXPECTED_CONNECTION_NAME}.connection.json"
)

CLI_EXPECTED_CONNECTION = {
    consts.SOURCE_TYPE: consts.SOURCE_TYPE_BIGQUERY,
    "secret_manager_type": None,
    "secret_manager_project_id": None,
    "project_id": "example-project",
}

CLI_ADD_CONNECTION_BAD_ARGS = [
    "connections",
    "add",
    "--bad-name",
    "test",
    consts.SOURCE_TYPE_BIGQUERY,
]

CLI_ADD_BQ_CONNECTION_ARGS = [
    "connections",
    "add",
    "--connection-name",
    "test_with_endpoint",
    consts.SOURCE_TYPE_BIGQUERY,
    "--project-id",
    "example-project",
    "--api-endpoint",
    "https://bigquery-mypsc.p.googleapis.com",
    "--storage-api-endpoint",
    "https://bigquerystorage-mypsc.p.googleapis.com",
]


SNOWFLAKE_CONNECTION_ARGS_DICT_STR = (
    '{"private_key_file": "/dir/rsa_key.p8", "private_key_file_pwd": "p@1"}'
)
CLI_ADD_SNOWFLAKE_CONNECTION_ARGS = [
    "connections",
    "add",
    "--connection-name",
    "snowflake_conn",
    "Snowflake",
    "--user=dvtuserp8",
    "--password=",
    "--account=some-str",
    "--database=pso_data_validator",
    f"--connect-args={SNOWFLAKE_CONNECTION_ARGS_DICT_STR}",
]

CONNECTION_ARGS_DICT_STR = '{"a": "1", "b": 2}'
CLI_ADD_TERADATA_CONNECTION_ARGS = [
    "connections",
    "add",
    "--connection-name",
    "teradata_conn",
    "Teradata",
    "--host=host_name",
    "--port=123",
    "--user-name=dvt_user",
    "--password=dvt_pass",
    f"--json-params={CONNECTION_ARGS_DICT_STR}",
]

CLI_ADD_ORACLE_STD_CONNECTION_ARGS = [
    "connections",
    "add",
    "--connection-name",
    "ora_std_test",
    "Oracle",
    "--password=p",
    "--host=localhost",
    "--port=1521",
    "--user=u",
    "--database=d",
]

CLI_DELETE_CONNECTION_ARGS = [
    "connections",
    "delete",
    "--connection-name",
    "test",  # must be same name as defined in CLI_ADD_CONNECTION_ARGS
]

CLI_DELETE_CONNECTION_BAD_ARGS = [
    "connections",
    "delete",
    "--connection-name",
    "connection-to-delete",
    "--bad-name",
    "test",
]

CLI_ADD_ORACLE_WALLET_CONNECTION_ARGS = [
    "connections",
    "add",
    "--connection-name",
    "ora_wal_test",
    "Oracle",
    """--connect-args='{"dsn": "@dvt_user_db", "config_dir": "/opt/oracle/client_files", "disable_oob": true}'""",
    "--thick-mode",
]

CLI_ADD_DB2_CONNECTION_ARGS = [
    "connections",
    "add",
    "--connection-name",
    "db2_conn",
    "DB2",
    "--host=host_name",
    "--port=123",
    "--user=dvt_user",
    "--password=dvt_pass",
    "--database=db",
    f"--connect-args={CONNECTION_ARGS_DICT_STR}",
]

CLI_ADD_DB2_ZOS_CONNECTION_ARGS = [
    "DB2_ZOS" if _ == "DB2" else _ for _ in CLI_ADD_DB2_CONNECTION_ARGS
]

TEST_VALIDATION_CONFIG = {
    "source": "example",
    "target": "example",
    "result_handler": {},
    "validations": [
        {
            "type": "Column",
            "table_name": "citibike_trips",
            "schema_name": "bigquery-public-data.new_york_citibike",
            "target_schema_name": "bigquery-public-data.new_york_citibike",
            "target_table_name": "citibike_trips",
            "labels": [("name", "test_run")],
            "threshold": 0.0,
            "format": consts.FORMAT_TYPE_TABLE,
            "filters": [],
            "aggregates": [
                {
                    "source_column": None,
                    "target_column": None,
                    "field_alias": "count",
                    "type": "count",
                }
            ],
            "run_id": "aa000000-0000-0000-0000-000000000001",
        }
    ],
}

CLI_FIND_TABLES_ARGS = [
    "find-tables",
    "--source-conn",
    TEST_CONN,
    "--target-conn",
    TEST_CONN,
    "--allowed-schemas",
    "my_schema",
]


@pytest.fixture
def mocked_connection_file(fs):
    expanded_path = os.path.expanduser(CLI_EXPECTED_CONNECTION_FILE_PATH)
    fs.makedirs(os.path.dirname(expanded_path), exist_ok=True)
    fs.create_file(expanded_path, contents=json.dumps(CLI_EXPECTED_CONNECTION))
    return fs


@mock.patch(
    "argparse.ArgumentParser.parse_args",
    return_value=argparse.Namespace(**CLI_ARGS),
)
def test_get_parsed_args(mock_args):
    """Test arg parser values with validate command."""
    args = cli_tools.get_parsed_args()
    assert args.command == "validate"
    assert args.labels == "name=test_run"
    assert args.threshold == 30.0
    assert args.run_id == "aa000000-0000-0000-0000-000000000001"
    assert args.verbose


def test_configure_arg_parser_list_connections():
    """Test configuring arg parse in different ways."""
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(["connections", "list"])

    assert args.command == "connections"
    assert args.connect_cmd == "list"


def test_configure_arg_parser_test_connection():
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(["connections", "test", "-c", "my_conn"])

    assert args.command == "connections"
    assert args.connect_cmd == "test"
    assert args.connection_name == "my_conn"


def test_configure_arg_parser_test_connection_needs_name(capsys):
    parser = cli_tools.configure_arg_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(["connections", "test"])
    assert "--connection-name" in capsys.readouterr().err


def test_get_connection_config_from_args():
    """Test configuring arg parse in different ways."""
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(CLI_ADD_CONNECTION_ARGS)
    conn = cli_tools.get_connection_config_from_args(args)

    assert conn["project_id"] == "example-project"


def test_store_connection(caplog):
    caplog.set_level(logging.INFO)
    parser = cli_tools.configure_arg_parser()
    add_args = parser.parse_args(CLI_ADD_CONNECTION_ARGS)
    conn = cli_tools.get_connection_config_from_args(add_args)
    cli_tools.store_connection(add_args.connection_name, conn)

    assert any(
        gcs_helper.WRITE_SUCCESS_STRING in record.msg
        and add_args.connection_name in record.msg
        for record in caplog.records
    ), f"Expected write log with connection name `{add_args.connection_name}`"


def test_list_connections(mocked_connection_file):
    connections = cli_tools.list_connections()
    assert (
        EXPECTED_CONNECTION_NAME in connections
    ), f"Expected '{EXPECTED_CONNECTION_NAME}' connection to be in the list!"


def test_get_connection(mocked_connection_file):
    conn_from_file = cli_tools.get_connection(EXPECTED_CONNECTION_NAME)
    assert conn_from_file == CLI_EXPECTED_CONNECTION
    # Test BigQuery connection type creates default None value for `api_endpoint`
    assert not conn_from_file.get("api_endpoint", None)


def test_describe_connection(mocked_connection_file):
    yaml_conn_str = cli_tools.describe_connection(
        EXPECTED_CONNECTION_NAME, output_format="yaml"
    )
    json_conn_str = cli_tools.describe_connection(
        EXPECTED_CONNECTION_NAME, output_format="json"
    )
    assert json_conn_str == CLI_EXPECTED_CONNECTION
    assert yaml.safe_load(yaml_conn_str) == json_conn_str


def test_delete_connection(mocked_connection_file, caplog):
    caplog.set_level(logging.INFO)
    cli_tools.delete_connection(EXPECTED_CONNECTION_NAME)
    assert any(
        gcs_helper.DELETE_SUCCESS_STRING in record.msg
        and EXPECTED_CONNECTION_NAME in record.msg
        for record in caplog.records
    ), f"Expected delete log with connection name `{EXPECTED_CONNECTION_NAME}`"


def test_bad_add_connection():
    with pytest.raises(SystemExit):
        parser = cli_tools.configure_arg_parser()
        _ = parser.parse_args(CLI_ADD_CONNECTION_BAD_ARGS)


def test_bad_delete_connection():
    with pytest.raises(SystemExit):
        parser = cli_tools.configure_arg_parser()
        _ = parser.parse_args(CLI_DELETE_CONNECTION_BAD_ARGS)


def test_create_bq_connection(caplog, fs):
    caplog.set_level(logging.INFO)
    # Create Connection
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(CLI_ADD_BQ_CONNECTION_ARGS)
    conn = cli_tools.get_connection_config_from_args(args)
    cli_tools.store_connection(args.connection_name, conn)

    assert gcs_helper.WRITE_SUCCESS_STRING in caplog.records[0].msg

    bq_conn = cli_tools.get_connection(args.connection_name)
    assert bq_conn[consts.SOURCE_TYPE] == consts.SOURCE_TYPE_BIGQUERY

    conn_from_file = cli_tools.get_connection(args.connection_name)
    assert conn_from_file["api_endpoint"] == "https://bigquery-mypsc.p.googleapis.com"


@mock.patch(
    "data_validation.gcs_helper.write_file",
)
def test_create_connections_oracle(mock_write_file):
    # Create standard connection
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(CLI_ADD_ORACLE_STD_CONNECTION_ARGS)
    conn = cli_tools.get_connection_config_from_args(args)
    assert "url" not in conn
    cli_tools.store_connection(args.connection_name, conn)

    # Create wallet based connection
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(CLI_ADD_ORACLE_WALLET_CONNECTION_ARGS)
    conn = cli_tools.get_connection_config_from_args(args)
    assert "connect_args" in conn
    assert "config_dir" in conn["connect_args"]
    assert "thick_mode" in conn
    cli_tools.store_connection(args.connection_name, conn)


def test_create_snowflake_connection(caplog, fs):
    caplog.set_level(logging.INFO)
    # Create Connection
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(CLI_ADD_SNOWFLAKE_CONNECTION_ARGS)
    conn = cli_tools.get_connection_config_from_args(args)
    cli_tools.store_connection(args.connection_name, conn)

    assert gcs_helper.WRITE_SUCCESS_STRING in caplog.records[0].msg

    conn = cli_tools.get_connection(args.connection_name)
    assert conn[consts.SOURCE_TYPE] == consts.SOURCE_TYPE_SNOWFLAKE
    assert conn["user"] == args.user
    assert conn["password"] == args.password
    assert conn["account"] == args.account

    conn_from_file = cli_tools.get_connection(args.connection_name)
    assert conn_from_file["connect_args"] == SNOWFLAKE_CONNECTION_ARGS_DICT_STR


def test_create_teradata_connection(caplog, fs):
    caplog.set_level(logging.INFO)
    # Create Connection
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(CLI_ADD_TERADATA_CONNECTION_ARGS)
    conn = cli_tools.get_connection_config_from_args(args)
    cli_tools.store_connection(args.connection_name, conn)

    assert gcs_helper.WRITE_SUCCESS_STRING in caplog.records[0].msg

    conn = cli_tools.get_connection(args.connection_name)
    assert conn[consts.SOURCE_TYPE] == consts.SOURCE_TYPE_TERADATA
    assert conn["host"] == args.host
    assert conn["port"] == args.port
    assert conn["user_name"] == args.user_name
    assert conn["password"] == args.password

    conn_from_file = cli_tools.get_connection(args.connection_name)
    assert conn_from_file["json_params"] == CONNECTION_ARGS_DICT_STR


def test_create_db2_connection(caplog, fs):
    caplog.set_level(logging.INFO)
    # Create Connection
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(CLI_ADD_DB2_CONNECTION_ARGS)
    conn = cli_tools.get_connection_config_from_args(args)
    cli_tools.store_connection(args.connection_name, conn)

    assert gcs_helper.WRITE_SUCCESS_STRING in caplog.records[0].msg

    conn = cli_tools.get_connection(args.connection_name)
    assert conn[consts.SOURCE_TYPE] == consts.SOURCE_TYPE_DB2
    assert conn["host"] == args.host
    assert conn["port"] == args.port
    assert conn["user"] == args.user
    assert conn["password"] == args.password
    assert conn["database"] == args.database

    conn_from_file = cli_tools.get_connection(args.connection_name)
    assert conn_from_file["connect_args"] == CONNECTION_ARGS_DICT_STR


def test_create_db2_zos_connection(caplog, fs):
    caplog.set_level(logging.INFO)
    # Create Connection
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(CLI_ADD_DB2_ZOS_CONNECTION_ARGS)
    conn = cli_tools.get_connection_config_from_args(args)
    cli_tools.store_connection(args.connection_name, conn)

    assert gcs_helper.WRITE_SUCCESS_STRING in caplog.records[0].msg

    conn = cli_tools.get_connection(args.connection_name)
    assert conn[consts.SOURCE_TYPE] == consts.SOURCE_TYPE_DB2_ZOS
    assert conn["host"] == args.host
    assert conn["port"] == args.port
    assert conn["user"] == args.user
    assert conn["password"] == args.password
    assert conn["database"] == args.database

    conn_from_file = cli_tools.get_connection(args.connection_name)
    assert conn_from_file["connect_args"] == CONNECTION_ARGS_DICT_STR


def test_configure_arg_parser_list_and_run_validation_configs():
    """Test configuring arg parse in different ways."""
    parser = cli_tools.configure_arg_parser()

    args = parser.parse_args(["configs", "list"])
    assert args.command == "configs"
    assert args.validation_config_cmd == "list"

    args = parser.parse_args(["configs", "run"])
    assert args.command == "configs"
    assert args.validation_config_cmd == "run"


def test_create_and_list_and_get_validations(caplog, fs):
    caplog.set_level(logging.INFO)
    # Create validation config file
    cli_tools.store_validation("example_validation.yaml", TEST_VALIDATION_CONFIG)
    assert gcs_helper.WRITE_SUCCESS_STRING in caplog.records[0].msg

    # List validation configs
    cli_tools.print_validations_in_dir()
    assert "Validation YAMLs found:" in caplog.records[2].msg

    # Retrieve the stored validation config
    yaml_config = cli_tools.get_validation("example_validation.yaml")
    assert yaml_config == TEST_VALIDATION_CONFIG


def test_get_validation_unsafe_yaml(fs):
    """Test that get_validation safely rejects unsafe YAML payloads.

    This regression test ensures that !!python/object/apply and other unsafe
    tags are rejected with a ConstructorError.
    """
    unsafe_yaml = "!!python/object/apply:eval ['print(\"hello\")']"
    validation_path = gcs_helper.get_validation_path("unsafe_validation.yaml")
    fs.create_file(validation_path, contents=unsafe_yaml)

    with pytest.raises(yaml.constructor.ConstructorError):
        cli_tools.get_validation("unsafe_validation.yaml")


def test_find_tables_config():
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(CLI_FIND_TABLES_ARGS)

    allowed_schemas = cli_tools.get_arg_list(args.allowed_schemas)
    assert allowed_schemas[0] == "my_schema"


def test_find_tables_incl_views():
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(CLI_FIND_TABLES_ARGS)
    assert not args.include_views
    args = parser.parse_args(CLI_FIND_TABLES_ARGS + ["--include-views"])
    assert args.include_views


@pytest.mark.parametrize(
    "test_input,expected",
    [
        ("key=value", [("key", "value")]),
        ("key1=value1,key2=value2", [("key1", "value1"), ("key2", "value2")]),
        (
            "key='longer value',key1='hyphen-value'",
            [("key", "'longer value'"), ("key1", "'hyphen-value'")],
        ),
        ("name=", [("name", "")]),
    ],
)
def test_get_labels(test_input, expected):
    """Test get labels."""
    res = cli_tools.get_labels(test_input)
    assert res == expected


@pytest.mark.parametrize(
    "test_input",
    [
        ("key==value"),
        ("key1=value1,badkey"),
        ("key"),
        (","),
        ("key=value,key"),
        ("key:value"),
    ],
)
def test_get_labels_err(test_input):
    """Ensure that Value Error is raised when incorrect label argument is provided."""
    with pytest.raises(ValueError):
        cli_tools.get_labels(test_input)


@pytest.mark.parametrize(
    "test_input,expected",
    [(0, 0.0), (50, 50.0), (100, 100.0)],
)
def test_threshold_float(test_input, expected):
    """Test threshold float function."""
    res = cli_tools.threshold_float(test_input)
    assert res == expected


@pytest.mark.parametrize(
    "test_input",
    [(-4), (float("nan")), (float("inf")), ("string")],
)
def test_threshold_float_err(test_input):
    """Test that threshold float only accepts positive floats."""
    with pytest.raises(argparse.ArgumentTypeError):
        cli_tools.threshold_float(test_input)


@pytest.mark.parametrize(
    "test_input,expected",
    [
        (
            "src.schema.src_table=targ.schema.targ_table",
            [
                {
                    "schema_name": "src.schema",
                    "table_name": "src_table",
                    "target_schema_name": "targ.schema",
                    "target_table_name": "targ_table",
                }
            ],
        ),
        (
            'src_schema."odd.table"=targ_schema.targ_table',
            [
                {
                    "schema_name": "src_schema",
                    "table_name": "odd.table",
                    "target_schema_name": "targ_schema",
                    "target_table_name": "targ_table",
                }
            ],
        ),
        (
            "src_schema.src_table = targ_schema. targ_table",
            [
                {
                    "schema_name": "src_schema",
                    "table_name": "src_table",
                    "target_schema_name": "targ_schema",
                    "target_table_name": "targ_table",
                }
            ],
        ),
        (
            "src_schema.src_table",
            [{"schema_name": "src_schema", "table_name": "src_table"}],
        ),
        (
            "src_schema.src_table = targ_table",
            [
                {
                    "schema_name": "src_schema",
                    "table_name": "src_table",
                    "target_table_name": "targ_table",
                }
            ],
        ),
        (
            "src.schema.src_table = targ.schema.targ_table",
            [
                {
                    "schema_name": "src.schema",
                    "table_name": "src_table",
                    "target_schema_name": "targ.schema",
                    "target_table_name": "targ_table",
                }
            ],
        ),
        (
            'src.schema."src.table"',
            [{"schema_name": "src.schema", "table_name": "src.table"}],
        ),
        (
            '[{"schema_name": "src", "table_name": "table", "target_schema_name": "trg", "target_table_name": "trg_table"}]',
            [
                {
                    "schema_name": "src",
                    "table_name": "table",
                    "target_schema_name": "trg",
                    "target_table_name": "trg_table",
                }
            ],
        ),
    ],
)
def test_get_tables_list(test_input, expected):
    """Test get tables list."""
    res = cli_tools.get_tables_list(test_input)
    assert res == expected


@pytest.mark.parametrize(
    "test_input",
    [
        ("schema.table=targ_schema.targ_table=extra_schema"),
        ("no_schema=target_table"),
        ("schema,table=target_table"),
    ],
)
def test_get_tables_list_err(test_input):
    """Test get tables list errors correclty."""
    with pytest.raises(ValueError):
        cli_tools.get_tables_list(test_input)


@pytest.mark.parametrize(
    "test_input,expected",
    [
        ("col_a,col_b", ["col_a", "col_b"]),
        ("col_a", ["col_a"]),
        ("col a,col b", ["col a", "col b"]),
        ("col_a, col_b ,  col_c", ["col_a", "col_b", "col_c"]),
    ],
)
def test_get_arg_list(test_input, expected):
    """Test get aggregations list of columns."""
    res = cli_tools.get_arg_list(test_input)
    assert res == expected


def test_pre_build_configs_exclude_columns_with_spaces():
    """A space after the comma must not stop a column being excluded."""
    cols = cli_tools._get_pre_build_configs_cols_from_arg(
        "col_b, col_c", ["col_a", "col_b", "col_c"], True
    )
    assert cols == ["col_a"]


@pytest.mark.parametrize(
    "test_input,expected",
    [
        (
            "project.dataset.table",
            {
                consts.RH_TYPE: consts.SOURCE_TYPE_BIGQUERY,
                consts.PROJECT_ID: "project",
                consts.TABLE_ID: "dataset.table",
            },
        ),
        (
            "project.data.data.table",
            {
                consts.RH_TYPE: consts.SOURCE_TYPE_BIGQUERY,
                consts.PROJECT_ID: "project",
                consts.TABLE_ID: "data.data.table",
            },
        ),
    ],
)
def test_get_result_handler_by_project(test_input, expected):
    """Test get result handler config dictionary for project.dataset.table format."""
    res = cli_tools._get_result_handler(test_input)
    assert res == expected


def test_get_result_handler_by_conn_file(fs):
    """Test get result handler config dictionary for connection.dataset.table format."""
    # First create the connection.
    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(CLI_ADD_BQ_CONNECTION_ARGS)
    conn = cli_tools.get_connection_config_from_args(args)
    cli_tools.store_connection(args.connection_name, conn)

    # Now check we can use it.
    res = cli_tools._get_result_handler(f"{args.connection_name}.dataset.table")
    assert res == {
        consts.RH_TYPE: consts.SOURCE_TYPE_BIGQUERY,
        consts.TABLE_ID: "dataset.table",
        consts.RH_CONN: args.connection_name,
    }

    # Plus check standard format still works.
    res = cli_tools._get_result_handler(
        "project.dataset.table", sa_file="/tmp/some-key.json"
    )
    assert res == {
        consts.RH_TYPE: consts.SOURCE_TYPE_BIGQUERY,
        consts.PROJECT_ID: "project",
        consts.TABLE_ID: "dataset.table",
        consts.GOOGLE_SERVICE_ACCOUNT_KEY_PATH: "/tmp/some-key.json",
    }


@pytest.mark.timeout(10)
@pytest.mark.parametrize(
    "test_input,expected",
    [
        # Simple filters.
        ("id < 5", [{"type": "custom", "source": "id < 5", "target": "id < 5"}]),
        ("id > 5", [{"type": "custom", "source": "id > 5", "target": "id > 5"}]),
        (
            "id = 'abc'",
            [{"type": "custom", "source": "id = 'abc'", "target": "id = 'abc'"}],
        ),
        (
            "name != 'John'",
            [
                {
                    "type": "custom",
                    "source": "name != 'John'",
                    "target": "name != 'John'",
                }
            ],
        ),
        # With an escaped single quote.
        (
            "name != 'St. John''s'",
            [
                {
                    "type": "custom",
                    "source": "name != 'St. John''s'",
                    "target": "name != 'St. John''s'",
                }
            ],
        ),
        # Filter pairs.
        (
            "id < 5:row_id <5",
            [{"type": "custom", "source": "id < 5", "target": "row_id <5"}],
        ),
        (
            "id = 'abc':row_id='abc'",
            [{"type": "custom", "source": "id = 'abc'", "target": "row_id='abc'"}],
        ),
        # Really long filters.
        (
            "id12345678901234567890 = 'abcdefghijklmnopqrstuvwxyz'",
            [
                {
                    "type": "custom",
                    "source": "id12345678901234567890 = 'abcdefghijklmnopqrstuvwxyz'",
                    "target": "id12345678901234567890 = 'abcdefghijklmnopqrstuvwxyz'",
                }
            ],
        ),
        (
            "id12345678901234567890=12345678901234567890:row_id12345678901234567890=12345678901234567890",
            [
                {
                    "type": "custom",
                    "source": "id12345678901234567890=12345678901234567890",
                    "target": "row_id12345678901234567890=12345678901234567890",
                }
            ],
        ),
    ],
)
def test_get_filters_simple(test_input: str, expected: list):
    """Test get filters."""
    res = cli_tools.get_filters(test_input)
    assert res == expected


@pytest.mark.parametrize(
    "test_input",
    [
        (""),
        ("  "),
        (":"),
        (" : "),
    ],
)
def test_get_filters_fail(test_input: str):
    """Test get filters."""
    with pytest.raises(argparse.ArgumentTypeError):
        _ = cli_tools.get_filters(test_input)


@pytest.mark.parametrize(
    "test_input,expected",
    [
        # A "::" type cast is not the source/target separator.
        (
            "id::text = '5'",
            [
                {
                    "type": "custom",
                    "source": "id::text = '5'",
                    "target": "id::text = '5'",
                }
            ],
        ),
        (
            "created_at::date > '2024-01-01':CAST(created_at AS DATE) > '2024-01-01'",
            [
                {
                    "type": "custom",
                    "source": "created_at::date > '2024-01-01'",
                    "target": "CAST(created_at AS DATE) > '2024-01-01'",
                }
            ],
        ),
        (
            "a::int > 1:b::int > 1",
            [{"type": "custom", "source": "a::int > 1", "target": "b::int > 1"}],
        ),
    ],
)
def test_get_filters_type_cast(test_input: str, expected: list):
    """Test get filters with PostgreSQL style "::" type casts."""
    res = cli_tools.get_filters(test_input)
    assert res == expected


@pytest.mark.parametrize(
    "test_input,expected",
    [
        # Timestamp related characters.
        (
            "col_ts >= '2024-04-01 16:00:00 UTC'",
            [
                {
                    "type": "custom",
                    "source": "col_ts >= '2024-04-01 16:00:00 UTC'",
                    "target": "col_ts >= '2024-04-01 16:00:00 UTC'",
                }
            ],
        ),
        # Timestamp related characters with a filter pair colon.
        (
            "col_ts >= '2024-04-01 16:00:00 UTC':col_ts >= '2020-04-01 16.00.00 +00:00'",
            [
                {
                    "type": "custom",
                    "source": "col_ts >= '2024-04-01 16:00:00 UTC'",
                    "target": "col_ts >= '2020-04-01 16.00.00 +00:00'",
                }
            ],
        ),
        # Timestamp with greater-than, less-than and parentheses.
        (
            "col_ts >= to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS') and col_ts < to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS')",
            [
                {
                    "type": "custom",
                    "source": "col_ts >= to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS') and col_ts < to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS')",
                    "target": "col_ts >= to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS') and col_ts < to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS')",
                }
            ],
        ),
    ],
)
def test_get_filters_datetimes(test_input, expected):
    """Test get filters with timestamps."""
    res = cli_tools.get_filters(test_input)
    assert res == expected


@pytest.mark.parametrize(
    "test_input",
    [(""), ("source:"), ("invalid:filter:count")],
)
def test_get_filters_err(test_input):
    """Test get filters function returns error."""
    with pytest.raises(argparse.ArgumentTypeError):
        cli_tools.get_filters(test_input)


@pytest.mark.parametrize(
    "test_input,expected",
    [
        (["schema.table"], ("schema", "table")),
        (["full.schema.table"], ("full.schema", "table")),
        (['full.schema."table.name"'], ("full.schema", "table.name")),
    ],
)
def test_split_table(test_input, expected):
    """Test split table into schema and table name."""
    res = cli_tools.split_table(test_input)
    assert res == expected


def test_split_table_no_schema():
    """Test split table not requiring schema."""
    expected = (None, "target_table")
    res = cli_tools.split_table(["target_table"], schema_required=False)
    assert res == expected


@pytest.mark.parametrize(
    "test_input",
    [["table"]],
)
def test_split_table_err(
    test_input,
):
    """Test split table throws the right errors."""
    with pytest.raises(ValueError):
        cli_tools.split_table(test_input)


@pytest.mark.parametrize(
    "list_of_cols,max_col_count,pre_build_config,expected_result",
    [
        (
            [str(_) for _ in range(5)],
            6,
            {"a": "a", consts.CONFIG_ROW_HASH: "*", consts.CONFIG_ROW_CONCAT: None},
            # Fewer columns than threshold therefore no change.
            None,
        ),
        (
            [str(_) for _ in range(5)],
            6,
            {"a": "a", consts.CONFIG_ROW_HASH: None, consts.CONFIG_ROW_CONCAT: "*"},
            # Fewer columns than threshold therefore no change.
            None,
        ),
        (
            [str(_) for _ in range(5)],
            3,
            {"a": "a", consts.CONFIG_ROW_HASH: "*", consts.CONFIG_ROW_CONCAT: None},
            # 5 columns with max of 3 should give us 2 configs of CONFIG_ROW_HASH.
            [
                {
                    "a": "a",
                    consts.CONFIG_ROW_HASH: "0,1,2",
                    consts.CONFIG_ROW_CONCAT: None,
                },
                {
                    "a": "a",
                    consts.CONFIG_ROW_HASH: "3,4",
                    consts.CONFIG_ROW_CONCAT: None,
                },
            ],
        ),
        (
            [str(_) for _ in range(5)],
            3,
            {"a": "a", consts.CONFIG_ROW_HASH: None, consts.CONFIG_ROW_CONCAT: "*"},
            # 5 columns with max of 3 should give us 2 configs of CONFIG_ROW_CONCAT.
            [
                {
                    "a": "a",
                    consts.CONFIG_ROW_HASH: None,
                    consts.CONFIG_ROW_CONCAT: "0,1,2",
                },
                {
                    "a": "a",
                    consts.CONFIG_ROW_HASH: None,
                    consts.CONFIG_ROW_CONCAT: "3,4",
                },
            ],
        ),
    ],
)
def test_concat_column_count_configs(
    list_of_cols: list,
    max_col_count: int,
    pre_build_config: dict,
    expected_result: list,
):
    arg_name = (
        consts.CONFIG_ROW_HASH
        if pre_build_config[consts.CONFIG_ROW_HASH]
        else consts.CONFIG_ROW_CONCAT
    )
    result = cli_tools._concat_column_count_configs(
        list_of_cols,
        pre_build_config,
        arg_name,
        max_col_count,
    )
    if expected_result:
        assert result == expected_result
    else:
        assert result == [pre_build_config]


class MockIbisSchema:
    def __init__(self, names):
        self.names = names


@pytest.mark.parametrize(
    "concat_arg,exclude_columns,base_columns,expected_result,expected_exception",
    [
        # Scenario 1: wildcard with exclude_columns raises ValueError
        (
            "*",
            True,
            ["col1", "col2"],
            None,
            ValueError,
        ),
        # Scenario 2a: wildcard with table_obj
        (
            "*",
            False,
            ["col1", "col2", "col3"],
            ["col1", "col2", "col3"],
            None,
        ),
        # Scenario 2b: wildcard with query_str
        (
            "*",
            False,
            ["col_a", "col_b"],
            ["col_a", "col_b"],
            None,
        ),
        # Scenario 3a: exclude_columns with table_obj
        (
            "col1,col3",
            True,
            ["col1", "col2", "col3", "col4"],
            ["col2", "col4"],
            None,
        ),
        # Scenario 3b: exclude_columns with query_str
        (
            "col_a",
            True,
            ["col_a", "col_b", "col_c"],
            ["col_b", "col_c"],
            None,
        ),
        # Scenario 4: simple column list
        ("col1,col2", False, [], ["col1", "col2"], None),
    ],
)
def test__get_pre_build_configs_cols_from_arg(
    concat_arg,
    exclude_columns,
    base_columns,
    expected_result,
    expected_exception,
):
    """Test _get_pre_build_configs_cols_from_arg."""
    if expected_exception:
        with pytest.raises(expected_exception):
            cli_tools._get_pre_build_configs_cols_from_arg(
                concat_arg, base_columns, exclude_columns
            )
    else:
        result = cli_tools._get_pre_build_configs_cols_from_arg(
            concat_arg, base_columns, exclude_columns
        )
        assert result == expected_result


@pytest.mark.parametrize(
    "test_input",
    ["tests/resources/custom-query.sql"],
)
def test_get_query_from_file(test_input: str):
    query = cli_tools.get_query_from_file(test_input)
    assert query == "SELECT * FROM bigquery-public-data.usa_names.usa_1910_2013"


@pytest.mark.parametrize(
    "file_content",
    ["select 1;", "select 1;\n", "select 1; \n", "select 1;\t\n\n", "\nselect 1 ;\n"],
)
def test_get_query_from_file_semicolon(tmp_path, file_content: str):
    """The trailing semicolon is removed, even with whitespace after it."""
    query_file = tmp_path / "query.sql"
    query_file.write_text(file_content)
    assert cli_tools.get_query_from_file(str(query_file)).strip() == "select 1"


def test_get_query_from_file_unreadable(tmp_path, caplog):
    """An unreadable query file should be logged with its path and reason."""
    missing_file = str(tmp_path / "missing.sql")
    with pytest.raises(ValueError):
        cli_tools.get_query_from_file(missing_file)
    messages = [
        record.getMessage() for record in caplog.records if record.levelname == "ERROR"
    ]
    assert len(messages) == 1
    assert missing_file in messages[0]
    assert "No such file or directory" in messages[0]


@pytest.mark.parametrize(
    "test_input,expect_exception",
    [
        (" 1; ", False),
        (" SELECT * FROM bigquery-public-data.usa_names.usa_1910_2013; ", False),
        (" ", True),
    ],
)
def test_get_query_from_inline(test_input: str, expect_exception: bool):
    # Assert query format
    if expect_exception:
        # Assert exception.
        with pytest.raises(ValueError):
            query = cli_tools.get_query_from_inline(test_input)
    else:
        query = cli_tools.get_query_from_inline(test_input)
        assert query in test_input


def test_arg_parser_help(capsys):
    """Test --help arg."""
    parser = cli_tools.configure_arg_parser()
    with pytest.raises(SystemExit):
        _ = parser.parse_args(["--help"])
    captured = capsys.readouterr()
    assert cli_tools.VALIDATE_HELP_TEXT in captured.out


def test_arg_parser_validate_help(capsys):
    """Test validate --help arg."""
    parser = cli_tools.configure_arg_parser()
    with pytest.raises(SystemExit):
        _ = parser.parse_args(["validate", "--help"])
    captured = capsys.readouterr()
    assert cli_tools.VALIDATE_COLUMN_HELP_TEXT in captured.out
    assert cli_tools.VALIDATE_ROW_HELP_TEXT in captured.out
    assert cli_tools.VALIDATE_SCHEMA_HELP_TEXT in captured.out
    assert cli_tools.VALIDATE_CUSTOM_QUERY_HELP_TEXT in captured.out


def test_arg_parser_validate_column_help(capsys):
    """Test validate column --help arg."""
    parser = cli_tools.configure_arg_parser()
    with pytest.raises(SystemExit):
        _ = parser.parse_args(["validate", "column", "--help"])
    captured = capsys.readouterr()
    assert "--sum" in captured.out
    assert "--hash" not in captured.out
    assert "--source-query" not in captured.out
    assert "--primary-keys" not in captured.out


def test_arg_parser_validate_row_help(capsys):
    """Test validate row --help arg."""
    parser = cli_tools.configure_arg_parser()
    with pytest.raises(SystemExit):
        _ = parser.parse_args(["validate", "row", "--help"])
    captured = capsys.readouterr()
    assert "--hash" in captured.out
    assert "--source-query" not in captured.out
    assert "--primary-keys" in captured.out


def test_arg_parser_validate_schema_help(capsys):
    """Test validate column --help arg."""
    parser = cli_tools.configure_arg_parser()
    with pytest.raises(SystemExit):
        _ = parser.parse_args(["validate", "column", "--help"])
    captured = capsys.readouterr()
    assert "--sum" in captured.out
    assert "--hash" not in captured.out
    assert "--source-query" not in captured.out
    assert "--primary-keys" not in captured.out


def test_arg_parser_validate_custom_query_row_help(capsys):
    """Test validate custom-query row --help arg."""
    parser = cli_tools.configure_arg_parser()
    with pytest.raises(SystemExit):
        _ = parser.parse_args(["validate", "custom-query", "row", "--help"])
    captured = capsys.readouterr()
    assert "--hash" in captured.out
    assert "--source-query" in captured.out
    assert "--primary-keys" in captured.out


def test_arg_parser_validate_custom_query_column_help(capsys):
    """Test validate custom-query column --help arg."""
    parser = cli_tools.configure_arg_parser()
    with pytest.raises(SystemExit):
        _ = parser.parse_args(["validate", "custom-query", "column", "--help"])
    captured = capsys.readouterr()
    assert "--grouped-columns" in captured.out


def test_configs_run_concurrency():
    parser = cli_tools.configure_arg_parser()
    args = ["configs", "run", "--config-dir", "configs"]
    assert parser.parse_args(args).concurrency == 1
    assert parser.parse_args(args + ["--concurrency", "3"]).concurrency == 3
    assert parser.parse_args(args + ["--concurrency", "128"]).concurrency == 128


@pytest.mark.parametrize(
    "default_args,flagged_args",
    [
        (
            ["configs", "run", "--config-dir", "configs"],
            ["configs", "run", "--config-dir", "configs", "--continue-on-error"],
        ),
        (
            ["validate"] + VALIDATE_COLUMN_ARGS,
            ["validate", "--continue-on-error"] + VALIDATE_COLUMN_ARGS,
        ),
    ],
)
def test_continue_on_error_flag(default_args, flagged_args):
    """--continue-on-error is off by default and can be enabled for validate and configs run."""
    parser = cli_tools.configure_arg_parser()
    assert parser.parse_args(default_args).continue_on_error is False
    assert parser.parse_args(flagged_args).continue_on_error is True


@pytest.mark.parametrize("concurrency", ["0", "-1", "many"])
def test_configs_run_invalid_concurrency(concurrency):
    parser = cli_tools.configure_arg_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(
            ["configs", "run", "--config-dir", "configs", "--concurrency", concurrency]
        )


@pytest.mark.parametrize("concurrency", ["129", "640"])
def test_configs_run_concurrency_over_limit(concurrency, capsys):
    parser = cli_tools.configure_arg_parser()
    with pytest.raises(SystemExit) as exc_info:
        parser.parse_args(
            ["configs", "run", "--config-dir", "configs", "--concurrency", concurrency]
        )
    assert exc_info.value.code == 2
    assert "concurrency must be between 1 and 128" in capsys.readouterr().err


def test_arg_parser_generate_table_partitions_help(capsys):
    """Test generate-table-partitions --help arg."""
    parser = cli_tools.configure_arg_parser()
    with pytest.raises(SystemExit):
        _ = parser.parse_args(["generate-table-partitions", "--help"])
    captured = capsys.readouterr()
    assert "--partition-num" in captured.out
    assert "--rows-per-partition" in captured.out
    assert "Target number of source rows per partition" in " ".join(
        captured.out.split()
    )


@pytest.mark.parametrize(
    "test_input",
    [
        (1),
        (100),
        (99999),
    ],
)
def test_check_positive_pass(test_input: int):
    """Test _check_positive."""
    _ = cli_tools._check_positive(test_input)


@pytest.mark.parametrize(
    "test_input",
    [
        (-1),
        (0),
        (-99999),
    ],
)
def test_check_positive_fail(test_input: int):
    """Test _check_positive."""
    with pytest.raises(argparse.ArgumentTypeError):
        _ = cli_tools._check_positive(test_input)


@pytest.mark.parametrize(
    "test_input",
    [
        (0),
    ],
)
def test_check_gt_one_fail(test_input: int):
    """Test _check_positive."""
    with pytest.raises(argparse.ArgumentTypeError):
        _ = cli_tools._check_gt_one(test_input)


def test_config_mutually_exclusive_args():
    parser = cli_tools.configure_arg_parser()
    base_args = [
        "validate",
        "column",
        "-sc",
        "source",
        "-tc",
        "target",
        "-tbls",
        "s.t=s.t",
    ]

    for arg1, arg2 in [
        ("-c", "-cj"),
        ("-c", "-cdir"),
        ("-c", "-cdirj"),
        ("-cj", "-cdir"),
        ("-cj", "-cdirj"),
        ("-cdir", "-cdirj"),
    ]:
        with pytest.raises(SystemExit):
            parser.parse_args(base_args + [arg1, "path1", arg2, "path2"])


def test_custom_query_with_config_dir_errors():
    parser = cli_tools.configure_arg_parser()
    base_args = [
        "validate",
        "custom-query",
        "row",
        "-sc",
        "source",
        "-tc",
        "target",
        "-sq",
        "SELECT 1",
        "-tq",
        "SELECT 1",
    ]

    with pytest.raises(SystemExit):
        cli_tools._check_custom_query_args(
            parser, parser.parse_args(base_args + ["--config-dir", "dir_path"])
        )

    with pytest.raises(SystemExit):
        cli_tools._check_custom_query_args(
            parser, parser.parse_args(base_args + ["--config-dir-json", "dir_path"])
        )


@pytest.mark.parametrize(
    "cli_args,expect_table_schema_called,expect_query_schema_called",
    [
        (
            [
                "validate",
                "column",
                "-sc=src",
                "-tc=tgt",
                "-tbls=s.t",
                "--sum=*",
            ],
            False,
            False,
        ),
        (
            [
                "validate",
                "schema",
                "-sc=src",
                "-tc=tgt",
                "-tbls=s.t",
            ],
            False,
            False,
        ),
        (
            [
                "validate",
                "row",
                "-sc=src",
                "-tc=tgt",
                "-tbls=s.t",
                "--primary-keys=id",
                "--comparison-fields=col1,col2",
            ],
            False,
            False,
        ),
        (
            [
                "validate",
                "row",
                "-sc=src",
                "-tc=tgt",
                "-tbls=s.t",
                "--primary-keys=id",
                "--hash=col1,col2",
            ],
            False,
            False,
        ),
        (
            [
                "validate",
                "row",
                "-sc=src",
                "-tc=tgt",
                "-tbls=s.t",
                "--primary-keys=id",
                "--hash=*",
            ],
            True,
            False,
        ),
        (
            [
                "validate",
                "row",
                "-sc=src",
                "-tc=tgt",
                "-tbls=s.t",
                "--primary-keys=id",
                "--concat=col1,col2",
                "--exclude-columns",
            ],
            True,
            False,
        ),
        (
            [
                "validate",
                "custom-query",
                "column",
                "-sc=src",
                "-tc=tgt",
                "-sq=SELECT id, col1 FROM s.t",
                "-tq=SELECT id, col1 FROM s.t",
                "--sum=*",
            ],
            False,
            False,
        ),
        (
            [
                "validate",
                "custom-query",
                "row",
                "-sc=src",
                "-tc=tgt",
                "-sq=SELECT id, col1 FROM s.t",
                "-tq=SELECT id, col1 FROM s.t",
                "--primary-keys=id",
                "--hash=col1",
            ],
            False,
            False,
        ),
        (
            [
                "validate",
                "custom-query",
                "row",
                "-sc=src",
                "-tc=tgt",
                "-sq=SELECT id, col1 FROM s.t",
                "-tq=SELECT id, col1 FROM s.t",
                "--primary-keys=id",
                "--hash=*",
            ],
            False,
            True,
        ),
    ],
)
@mock.patch(
    "data_validation.clients.get_ibis_query_schema",
    return_value=MockIbisSchema(["id", "col1", "col2", "col3"]),
)
@mock.patch(
    "data_validation.clients.get_ibis_table_schema",
    return_value=MockIbisSchema(["id", "col1", "col2", "col3"]),
)
@mock.patch("data_validation.clients.get_data_client")
@mock.patch("data_validation.state_manager.StateManager.get_connection_config")
def test_get_pre_build_configs_lazy_base_columns(
    mock_get_conn,
    mock_get_client,
    mock_table_schema,
    mock_query_schema,
    cli_args,
    expect_table_schema_called,
    expect_query_schema_called,
):
    """Ensure _get_pre_build_configs_base_columns is only called when row hash/concat uses '*' or --exclude-columns."""
    mock_client = mock.MagicMock()
    mock_client._source_type = "BigQuery"
    mock_client.name = "bigquery"
    mock_get_client.return_value = mock_client

    parser = cli_tools.configure_arg_parser()
    args = parser.parse_args(cli_args)
    cli_tools.get_pre_build_configs(args, None)

    assert mock_table_schema.called == expect_table_schema_called
    assert mock_query_schema.called == expect_query_schema_called
    if expect_query_schema_called:
        mock_query_schema.assert_called_once_with(
            mock_client, "SELECT id, col1 FROM s.t"
        )


def test_print_validations_in_dir(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    (tmp_path / "b.yaml").write_text("")
    (tmp_path / "a.yaml").write_text("")
    (tmp_path / "notes.txt").write_text("")
    cli_tools.print_validations_in_dir(config_dir=str(tmp_path))
    messages = [record.getMessage() for record in caplog.records]
    assert "a.yaml" in messages
    assert "b.yaml" in messages
    assert "notes.txt" not in messages


def test_print_validations_in_dir_no_yaml_files(tmp_path):
    """configs list must not report success when there is nothing to list (issue 1597)."""
    (tmp_path / "notes.txt").write_text("")
    with pytest.raises(ValueError, match="No validation YAML files found"):
        cli_tools.print_validations_in_dir(config_dir=str(tmp_path))


@mock.patch("data_validation.gcs_helper.list_gcs_directory", return_value=[])
def test_print_validations_in_dir_empty_gcs_prefix(mock_list_gcs):
    """A misspelt GCS prefix matches no objects, which must be reported as an error."""
    with pytest.raises(ValueError, match="No validation YAML files found"):
        cli_tools.print_validations_in_dir(config_dir="gs://my-bucket/typo-dir")
    mock_list_gcs.assert_called_once_with("gs://my-bucket/typo-dir/")


@pytest.mark.parametrize(
    "option,source,target,expected",
    [
        (None, "spanner_postgres", "bigquery", 150),
        (None, "bigquery", "spanner_postgres", 150),
        # The lower of the two limits is used.
        (None, "spanner_postgres", "postgres", 99),
        # A user specified limit takes precedence.
        (200, "spanner_postgres", "bigquery", 200),
        (None, "bigquery", "bigquery", None),
    ],
)
def test_max_concat_columns(option, source, target, expected):
    source_client, target_client = mock.Mock(), mock.Mock()
    source_client.name = source
    target_client.name = target
    assert (
        cli_tools._max_concat_columns(option, source_client, target_client) == expected
    )
