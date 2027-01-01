# Copyright 2024 Google LLC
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

import logging
import pytest
import re
from concurrent.futures import ThreadPoolExecutor
from unittest import mock


@pytest.fixture
def module_under_test():
    from data_validation import util

    return util


def test_print_output_holds_lock_for_complete_blocks(module_under_test):
    messages = [f"report {index}\nsecond line" for index in range(10)]

    def print_locked(message):
        assert module_under_test._OUTPUT_LOCK.locked()
        assert message in messages

    with mock.patch("builtins.print", side_effect=print_locked) as mock_print:
        with ThreadPoolExecutor(max_workers=4) as executor:
            list(executor.map(module_under_test.print_output, messages))
    mock_print.assert_has_calls(
        [mock.call(message) for message in messages], any_order=True
    )
    assert mock_print.call_count == len(messages)
    assert not module_under_test._OUTPUT_LOCK.locked()


def test_timed_call_fn_no_args(module_under_test, caplog):
    """Test timed_call works with no parameters."""
    caplog.set_level(logging.DEBUG)

    caplog.clear()

    def fn():
        return 1

    assert fn() == module_under_test.timed_call("Pure fn", fn)
    assert any(_ for _ in caplog.messages if "Pure fn" in _)


def test_timed_call_fn_args(module_under_test, caplog):
    """Test timed_call works with positional parameters."""
    caplog.set_level(logging.DEBUG)

    caplog.clear()

    def fn_args(a1: int, a2: int):
        return a1

    assert fn_args(1, 2) == module_under_test.timed_call("args fn", fn_args, 1, 2)
    assert any(_ for _ in caplog.messages if "args fn" in _)


def test_timed_call_fn_cwargs(module_under_test, caplog):
    """Test timed_call works with named parameters."""
    caplog.set_level(logging.DEBUG)

    caplog.clear()

    def fn_cwargs(c1: int = None):
        return c1

    assert fn_cwargs(3) == module_under_test.timed_call("cwargs fn", fn_cwargs, c1=3)
    assert any(_ for _ in caplog.messages if "cwargs fn" in _)


@pytest.mark.parametrize(
    "test_input,expected,sep",
    [
        # Test with default separator of space.
        (
            "abc",
            [
                "abc",
            ],
            None,
        ),
        (
            "a b c",
            [
                "a",
                "b",
                "c",
            ],
            None,
        ),
        (
            "a 'b c'",
            [
                "a",
                "'b c'",
            ],
            None,
        ),
        # Test with separator of ":" which matches --filters separator.
        (
            "col1 = 1:col2 = 1",
            [
                "col1 = 1",
                "col2 = 1",
            ],
            ":",
        ),
        (
            "col1 = ':'",
            [
                "col1 = ':'",
            ],
            ":",
        ),
        (
            "col1 = ':':col2 = ''':'''",
            [
                "col1 = ':'",
                "col2 = ''':'''",
            ],
            ":",
        ),
        (
            "col_ts >= to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS') "
            "and col_ts < to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS')",
            [
                "col_ts >= to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS') "
                "and col_ts < to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS')",
            ],
            ":",
        ),
        (
            "col_ts1 between to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS') and to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS')"
            ":"
            "col_ts2 between to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS') and to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS')",
            [
                "col_ts1 between to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS') and to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS')",
                "col_ts2 between to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS') and to_timestamp('2024-04-01 16:00:00','YYYY-MM-DD HH24:MI:SS')",
            ],
            ":",
        ),
    ],
)
def test_split_not_in_quotes(
    module_under_test, test_input: str, expected: tuple, sep: str
):
    if sep:
        result = module_under_test.split_not_in_quotes(test_input, sep=sep)
    else:
        result = module_under_test.split_not_in_quotes(test_input)
    assert result == expected


@pytest.mark.parametrize(
    "test_input,expected",
    [
        ("", None),
        (None, None),
        ({"a": 123}, {"a": 123}),
        ('{"a": 123}', {"a": 123}),
        ("{'a': 123}", {"a": 123}),
        ("{\"a\": \"o'brien\"}", {"a": "o'brien"}),
    ],
)
def test_dvt_config_string_to_dict(module_under_test, test_input: str, expected):
    result = module_under_test.dvt_config_string_to_dict(test_input)
    assert result == expected


def test_dvt_temp_object_name(module_under_test):
    """Test generating a random temp object name."""
    # Test default prefix
    name = module_under_test.dvt_temp_object_name()
    assert name.startswith("dvt_temp_")
    assert name.islower()
    assert len(name) == 17  # 'dvt_temp_' (9) + 8 hex chars
    assert re.match(r"^dvt_temp_[a-f0-9]{8}$", name)

    # Test custom prefix with uppercase, should remain upper case.
    name = module_under_test.dvt_temp_object_name("CUSTOM_Prefix")
    assert name.startswith("CUSTOM_Prefix_")
    assert len(name) == 22  # 'CUSTOM_Prefix_' (14) + 8 hex chars
    assert re.match(r"^CUSTOM_Prefix_[a-f0-9]{8}$", name)

    # Test invalid prefixes
    with pytest.raises(module_under_test.exceptions.ValidationException):
        module_under_test.dvt_temp_object_name("invalid-prefix")

    with pytest.raises(module_under_test.exceptions.ValidationException):
        module_under_test.dvt_temp_object_name("invalid prefix")

    with pytest.raises(module_under_test.exceptions.ValidationException):
        module_under_test.dvt_temp_object_name("invalid!")

    with pytest.raises(module_under_test.exceptions.ValidationException):
        module_under_test.dvt_temp_object_name(None)


@pytest.mark.parametrize(
    "input_list,max_length,expected_result",
    [
        (
            [],
            3,
            [],
        ),
        (
            [1, 2],
            3,
            [
                [1, 2],
            ],
        ),
        (
            [1, 2, 3],
            3,
            [
                [1, 2, 3],
            ],
        ),
        (
            [1, 2, 3],
            2,
            [
                [1, 2],
                [3],
            ],
        ),
        (
            [1, 2, 3],
            3,
            [
                [1, 2, 3],
            ],
        ),
        (
            [1, 2, 3, 4],
            3,
            [
                [1, 2, 3],
                [
                    4,
                ],
            ],
        ),
        (
            [1, 2, 3, 4, 5, 6],
            3,
            [
                [1, 2, 3],
                [4, 5, 6],
            ],
        ),
    ],
)
def test_list_to_sublists(
    module_under_test, input_list: list, max_length: int, expected_result: list
):
    result = module_under_test.list_to_sublists(input_list, max_length)
    assert result == expected_result
