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

import pytest
from unittest import mock

from pandas import DataFrame

from data_validation import consts

SAMPLE_CONFIG = {}
SAMPLE_CONFIG_FILTER_STATUS = [
    consts.VALIDATION_STATUS_FAIL,
]

SAMPLE_RESULT_DATA = [
    [0, 1, 2, 3, "Column", "source", "target", "success"],
    [4, 5, 6, 7, "Column", "source", "target", "success"],
    [8, 9, 10, 11, "Column", "source", "target", "fail"],
]
SAMPLE_RESULT_COLUMNS = [
    "A",
    "B",
    "C",
    "D",
    consts.VALIDATION_TYPE,
    consts.SOURCE_AGG_VALUE,
    consts.TARGET_AGG_VALUE,
    consts.VALIDATION_STATUS,
]
SAMPLE_RESULT_COLUMNS_FILTER_LIST = [
    "B",
    "D",
    consts.VALIDATION_TYPE,
    consts.SOURCE_AGG_VALUE,
    consts.TARGET_AGG_VALUE,
    consts.VALIDATION_STATUS,
]


@pytest.fixture
def module_under_test():
    from data_validation.result_handlers import text

    return text


def test_import(module_under_test):
    """Test import cleanly"""
    assert module_under_test is not None


def test_basic_result_handler(module_under_test):
    """Test basic handler executes"""
    result_df = DataFrame(SAMPLE_RESULT_DATA, columns=SAMPLE_RESULT_COLUMNS)
    format = consts.FORMAT_TYPE_CSV
    result_handler = module_under_test.TextResultHandler(
        format, cols_filter_list=SAMPLE_RESULT_COLUMNS_FILTER_LIST
    )

    handler_output = result_handler.execute(result_df)
    assert handler_output["A"].sum() == result_df["A"].sum()


def test_result_handler_uses_serialized_output(module_under_test):
    result_df = DataFrame(SAMPLE_RESULT_DATA, columns=SAMPLE_RESULT_COLUMNS)
    result_handler = module_under_test.TextResultHandler(consts.FORMAT_TYPE_CSV)
    with mock.patch(
        "data_validation.result_handlers.text.util.print_output"
    ) as mock_print:
        result_handler.execute(result_df)
    mock_print.assert_called_once_with(result_handler._get_formatted(result_df))


def test_csv_output_skips_empty_results_and_preserves_column_order(
    module_under_test, capsys
):
    output = module_under_test.CsvOutput()
    result = DataFrame({"name": ["a,b"], "status": ["fail"]})
    output.write(result)
    output.write(result.iloc[:0])
    output.write(result[["status", "name"]])
    assert capsys.readouterr().out.splitlines() == [
        "name,status",
        '"a,b",fail',
        "status,name",
        'fail,"a,b"',
    ]


def test_basic_result_handler_filtered_results(module_under_test):
    """Test basic handler executes and shows only failed records"""
    result_df = DataFrame(SAMPLE_RESULT_DATA, columns=SAMPLE_RESULT_COLUMNS)
    format = consts.FORMAT_TYPE_TABLE
    result_handler = module_under_test.TextResultHandler(
        format, SAMPLE_CONFIG_FILTER_STATUS, SAMPLE_RESULT_COLUMNS_FILTER_LIST
    )

    handler_output = result_handler.execute(result_df)
    assert len(handler_output.index) == 1


def test_unsupported_result_format(module_under_test):
    """Check for invalid format"""
    with pytest.raises(ValueError):
        result_df = DataFrame(SAMPLE_RESULT_DATA, columns=SAMPLE_RESULT_COLUMNS)
        format = "foobar"
        result_handler = module_under_test.TextResultHandler(
            format, cols_filter_list=SAMPLE_RESULT_COLUMNS_FILTER_LIST
        )

        handler_output = result_handler.execute(result_df)
        assert handler_output["A"].sum() == result_df["A"].sum()


def test_columns_to_print(module_under_test, capsys):
    """Check for trimmed columns in grid print"""
    result_df = DataFrame(SAMPLE_RESULT_DATA, columns=SAMPLE_RESULT_COLUMNS)
    format = consts.FORMAT_TYPE_TABLE
    result_handler = module_under_test.TextResultHandler(
        format, cols_filter_list=SAMPLE_RESULT_COLUMNS_FILTER_LIST
    )
    result_handler.execute(result_df)

    grid_text = "│A│C││0│2││4│6││8│10│"
    printed_text = capsys.readouterr().out
    print(printed_text)
    printed_text = (
        printed_text.replace("\n", "")
        .replace("'", "")
        .replace(" ", "")
        .replace("╒═════╤═════╕", "")
        .replace("╞═════╪═════╡", "")
        .replace("├─────┼─────┤", "")
        .replace("╘═════╧═════╛", "")
    )
    assert printed_text == grid_text


@pytest.mark.parametrize(
    "format,module_under_test",
    [
        (consts.FORMAT_TYPE_CSV, None),
        (consts.FORMAT_TYPE_JSON, None),
        (consts.FORMAT_TYPE_TEXT, None),
        ("fancy_grid", None),
    ],
    indirect=["module_under_test"],
)
def test_column_filter_list(format, module_under_test):
    """CSV and JSON don't filter out columns."""
    result_df = DataFrame(SAMPLE_RESULT_DATA, columns=SAMPLE_RESULT_COLUMNS)
    result_handler = module_under_test.TextResultHandler(
        format, cols_filter_list=SAMPLE_RESULT_COLUMNS_FILTER_LIST
    )
    printed_output = result_handler._get_formatted(result_df)
    print("printed_output", printed_output)
    if format in (consts.FORMAT_TYPE_CSV, consts.FORMAT_TYPE_JSON):
        # CSV and JSON don't filter out columns.
        assert consts.VALIDATION_TYPE in printed_output
    else:
        # Other formats do filter out columns.
        assert consts.VALIDATION_TYPE not in printed_output
