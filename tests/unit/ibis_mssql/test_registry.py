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

import pytest

from third_party.ibis.ibis_mssql import registry


@pytest.mark.parametrize(
    "value,expected",
    [
        (0, "0"),
        (2, "2"),
        (23, "23"),
    ],
)
def test_inline_int(value: int, expected: str):
    assert str(registry._inline_int(value)) == expected


@pytest.mark.parametrize(
    "value",
    [
        True,
        False,
        "2",
        "2; DROP TABLE x",
        2.0,
        None,
    ],
)
def test_inline_int_invalid(value):
    with pytest.raises(ValueError, match="is not an integer"):
        registry._inline_int(value)


@pytest.mark.parametrize(
    "value,expected",
    [
        ("G", "'G'"),
        ("0.##", "'0.##'"),
        ("0.#####", "'0.#####'"),
        ("", "''"),
    ],
)
def test_inline_str(value: str, expected: str):
    assert str(registry._inline_str(value)) == expected


@pytest.mark.parametrize(
    "value",
    [
        "bad'val",
        "bad val",
        "bad;DROP TABLE x;--",
        "\u02bc",
        "é",
        0,
        None,
    ],
)
def test_inline_str_invalid(value):
    with pytest.raises(ValueError, match="contains invalid characters"):
        registry._inline_str(value)
