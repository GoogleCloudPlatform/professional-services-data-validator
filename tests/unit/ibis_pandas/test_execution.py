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

import ibis
import pandas as pd
import pytest

from third_party.ibis.ibis_addon import operations  # noqa: F401


@pytest.mark.parametrize(
    "data_type,values,expected",
    [
        ("boolean", [True, False, None], [True, False, None]),
        ("boolean", pd.array([True, None], dtype="boolean"), [True, None]),
        ("int64", pd.array([1, 0, None], dtype="Int64"), [True, False, None]),
        ("float64", [1.0, 0.0, None], [True, False, None]),
        ("string", ["TRUE", "false", "t", "N"], [True, False, True, False]),
        ("string", ["maybe", None], [None, None]),
    ],
)
def test_force_cast_to_boolean(data_type, values, expected):
    """A NULL must stay NULL, otherwise it is equal to false in a row validation."""
    df = pd.DataFrame({"flag": values})
    table = ibis.pandas.connect({"t": df}).table("t", schema={"flag": data_type})
    result = table.flag.force_cast("bool").execute()
    assert [None if pd.isna(_) else _ for _ in result] == expected
