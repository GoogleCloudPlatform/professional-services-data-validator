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

import json

import ibis
import pytest

from data_validation import app, consts, exceptions
from data_validation.query_builder import custom_expressions
from data_validation.query_builder.query_builder import CalculatedField

TABLE = ibis.table(
    {
        "d": "date",
        "t": "time",
        "ts": "timestamp",
        "s": "string",
        "s2": "string",
        "i": "int64",
        "f": "float64",
        "n": "decimal(10,2)",
        "b": "boolean",
    },
    name="my_table",
)

# A column of the matching type for each supported Ibis class, without its suffix.
CLASS_COLUMNS = {
    "": "s",
    "String": "s",
    "Numeric": "f",
    "Integer": "i",
    "Floating": "f",
    "Decimal": "n",
    "Boolean": "b",
    "Date": "d",
    "Time": "t",
    "Timestamp": "ts",
}

# Arguments for the supported methods that require them.
METHOD_PARAMS = {
    "replace": {"pattern": "a", "replacement": "b"},
    "re_replace": {"pattern": "a", "replacement": "b"},
    "re_extract": {"pattern": "a", "index": 0},
    "substr": {"start": 0},
    "left": {"nchars": 1},
    "right": {"nchars": 1},
    "lpad": {"length": 5},
    "rpad": {"length": 5},
    "strftime": {"format_str": "%Y"},
    "cast": {"target_type": "string"},
    "fillna": {"fill_value": ibis.null()},
    "nullif": {"null_if_expr": ibis.null()},
}

LEGACY_LAMBDA = "lambda expr, format_str: expr.strftime(format_str)"


def _custom_field(ibis_expr, fields, params=None):
    config = {
        consts.CONFIG_FIELD_ALIAS: "calc",
        consts.CONFIG_TYPE: consts.CONFIG_CUSTOM,
        consts.CONFIG_CUSTOM_IBIS_EXPR: ibis_expr,
    }
    if params is not None:
        config[consts.CONFIG_CUSTOM_PARAMS] = params
    return CalculatedField.custom(config, fields)


@pytest.mark.parametrize(
    "class_name,method",
    [
        (class_name, method)
        for class_name, methods in custom_expressions.CLASS_METHODS.items()
        for method in methods + custom_expressions.GENERAL_METHODS
    ],
)
def test_supported_expressions_build_for_column_type(class_name, method):
    """Fails if an Ibis upgrade renames or removes a class or method.

    Also, a method can exist through inheritance but still not work on the column type.
    """
    column = CLASS_COLUMNS[class_name.removesuffix("Value").removesuffix("Column")]
    if method == "truncate":
        params = {"unit": "h" if column == "t" else "D"}
    else:
        params = METHOD_PARAMS.get(method, {})
    fields = [column, column] if method == "coalesce" else [column]
    field = _custom_field(f"ibis.expr.types.{class_name}.{method}", fields, [params])
    assert field.compile(TABLE).get_name() == "calc"


@pytest.mark.parametrize(
    "ibis_expr,fields,params,expected",
    [
        (
            "ibis.expr.types.StringValue.replace",
            ["s"],
            [{"pattern": "/"}, {"replacement": "-"}],
            TABLE.s.replace("/", "-"),
        ),
        ("ibis.expr.types.StringColumn.upper", ["s"], None, TABLE.s.upper()),
        (
            "ibis.expr.types.NumericValue.round",
            ["f"],
            [{"digits": 2}],
            TABLE.f.round(2),
        ),
        ("ibis.expr.types.IntegerValue.abs", ["i"], [], TABLE.i.abs()),
        # Documented replacements for the deprecated nullifzero and zeroifnull.
        (
            "ibis.expr.types.NumericValue.nullif",
            ["f"],
            [{"null_if_expr": 0}],
            TABLE.f.nullif(0),
        ),
        (
            "ibis.expr.types.NumericValue.fillna",
            ["f"],
            [{"fill_value": 0}],
            TABLE.f.fillna(0),
        ),
        (
            "ibis.expr.types.DateValue.truncate",
            ["d"],
            [{"unit": "M"}],
            TABLE.d.truncate("M"),
        ),
        ("ibis.expr.types.TimestampValue.date", ["ts"], None, TABLE.ts.date()),
        ("ibis.expr.types.TimeValue.hour", ["t"], None, TABLE.t.hour()),
        (
            "ibis.expr.types.StringValue.cast",
            ["s"],
            [{"target_type": "int64"}],
            TABLE.s.cast("int64"),
        ),
        (
            "ibis.expr.types.Value.coalesce",
            ["s", "s2"],
            None,
            TABLE.s.coalesce(TABLE.s2),
        ),
        # Prefix used by older versions of DVT.
        ("ibis.expr.api.StringValue.lower", ["s"], None, TABLE.s.lower()),
        # YAML block scalars have a trailing new line.
        ("ibis.expr.types.StringValue.lower\n", ["s"], None, TABLE.s.lower()),
    ],
)
def test_custom_supported_expressions(ibis_expr, fields, params, expected):
    field = _custom_field(ibis_expr, fields, params)
    assert field.compile(TABLE).equals(expected.name("calc"))


@pytest.mark.parametrize("column", ["d", "t", "ts"])
@pytest.mark.parametrize(
    "ibis_expr",
    [
        custom_expressions.STRFTIME_EXPR,
        "ibis.expr.types.DateValue.strftime",
        # Values that DVT has previously generated or documented.
        LEGACY_LAMBDA,
        "ibis.expr.types.TemporalValue.strftime",
        "ibis.expr.api.TimestampValue.strftime",
    ],
)
def test_custom_strftime(ibis_expr, column):
    """All strftime spellings give the same result on all temporal columns."""
    field = _custom_field(ibis_expr, [column], [{"format_str": "%m%d%Y"}])
    assert field.compile(TABLE).equals(TABLE[column].strftime("%m%d%Y").name("calc"))


@pytest.mark.parametrize(
    "ibis_expr",
    [
        None,
        "",
        " ",
        1,
        ["ibis.expr.types.StringValue.replace"],
        # Expr and Value methods that execute queries, write files or call functions.
        "ibis.expr.types.Value.execute",
        "ibis.expr.types.Value.pipe",
        "ibis.expr.types.Value.to_csv",
        "ibis.expr.types.Value.to_pandas",
        "ibis.expr.types.StringValue.to_parquet",
        "ibis.expr.types.StringValue.visualize",
        # Unknown or incomplete names.
        "ibis.expr.types.StringValue.not_a_method",
        "ibis.expr.types.NotAClass.replace",
        "ibis.expr.types.StringValue",
        "ibis.expr.types.StringValue.replace.__globals__",
        "ibis.expr.types.StringValue.__init__",
        "StringValue.replace",
        # Deprecated in Ibis 7 and removed in Ibis 8.
        "ibis.expr.types.NumericValue.nullifzero",
        "ibis.expr.types.NumericValue.zeroifnull",
        # Inherited by the Ibis class but not usable on boolean columns.
        "ibis.expr.types.BooleanValue.round",
        "ibis.expr.types.BooleanColumn.abs",
        # A method of a different class.
        "ibis.expr.types.DateValue.hour",
        # Code, including variations of supported values.
        "lambda expr: expr.upper()",
        LEGACY_LAMBDA.replace("format_str)", "'%Y')"),
        f"{LEGACY_LAMBDA} or None",
        "ibis.expr.types.StringValue.replace or None",
    ],
)
def test_custom_unsupported_expressions(ibis_expr):
    with pytest.raises(exceptions.ValidationException) as exc_info:
        _custom_field(ibis_expr, ["s"])
    message = str(exc_info.value)
    assert repr(ibis_expr) in message
    assert "  StringValue, StringColumn: replace, re_replace" in message
    assert (
        "  Value, Column, BooleanValue, BooleanColumn and all classes above: cast, fillna"
        in message
    )


def test_custom_missing_expression():
    with pytest.raises(exceptions.ValidationException):
        CalculatedField.custom({consts.CONFIG_FIELD_ALIAS: "calc"}, ["s"])


def test_custom_does_not_run_config_value(tmp_path):
    marker = tmp_path / "marker"
    with pytest.raises(exceptions.ValidationException):
        _custom_field(f"open({str(marker)!r}, 'w')", ["s"])
    assert not marker.exists()


def _post_custom_config(tmp_path, ibis_expr):
    """POST a FileSystem column validation with a custom calculated field to the service."""
    table_file = tmp_path / "table.json"
    table_file.write_text(json.dumps([{"col_a": "a"}, {"col_a": "bb"}]))
    connection = {
        consts.SOURCE_TYPE: "FileSystem",
        consts.CONFIG_TABLE_NAME: "my_table",
        "file_path": str(table_file),
        "file_type": "json",
    }
    config = {
        consts.CONFIG_SOURCE_CONN: connection,
        consts.CONFIG_TARGET_CONN: connection,
        consts.CONFIG_TYPE: consts.COLUMN_VALIDATION,
        consts.CONFIG_SCHEMA_NAME: None,
        consts.CONFIG_TABLE_NAME: "my_table",
        consts.CONFIG_TARGET_SCHEMA_NAME: None,
        consts.CONFIG_TARGET_TABLE_NAME: "my_table",
        consts.CONFIG_GROUPED_COLUMNS: [],
        consts.CONFIG_CALCULATED_FIELDS: [
            {
                consts.CONFIG_CALCULATED_SOURCE_COLUMNS: ["col_a"],
                consts.CONFIG_CALCULATED_TARGET_COLUMNS: ["col_a"],
                consts.CONFIG_FIELD_ALIAS: "calc",
                consts.CONFIG_TYPE: consts.CONFIG_CUSTOM,
                consts.CONFIG_DEPTH: 0,
                consts.CONFIG_CUSTOM_IBIS_EXPR: ibis_expr,
            }
        ],
        consts.CONFIG_AGGREGATES: [
            {
                consts.CONFIG_SOURCE_COLUMN: "calc",
                consts.CONFIG_TARGET_COLUMN: "calc",
                consts.CONFIG_FIELD_ALIAS: "sum__calc",
                consts.CONFIG_TYPE: "sum",
            }
        ],
        consts.CONFIG_THRESHOLD: 0.0,
        consts.CONFIG_RESULT_HANDLER: None,
        consts.CONFIG_FORMAT: consts.FORMAT_TYPE_TABLE,
        consts.CONFIG_FILTER_STATUS: None,
    }
    return app.app.test_client().post("/", json=config)


def test_service_accepts_supported_expression(tmp_path):
    response = _post_custom_config(tmp_path, "ibis.expr.types.StringValue.length")
    assert response.status_code == 200
    assert response.json[0][consts.SOURCE_AGG_VALUE] == "3"


def test_service_does_not_run_config_value(tmp_path):
    marker = tmp_path / "marker"
    response = _post_custom_config(tmp_path, f"open({str(marker)!r}, 'w')")
    assert response.status_code == 500
    assert not marker.exists()
