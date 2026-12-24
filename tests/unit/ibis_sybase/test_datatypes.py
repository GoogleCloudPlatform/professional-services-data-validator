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

import datetime
import decimal

import ibis.expr.datatypes as dt
import pytest


def get_module_under_test():
    try:
        from third_party.ibis.ibis_sybase import datatypes
    except ModuleNotFoundError:
        # We don't install Sybase client for all unit tests.
        datatypes = None
    return datatypes


@pytest.mark.skipif(not get_module_under_test(), reason="No Sybase driver")
@pytest.mark.parametrize(
    "type_name,precision,scale,nullable,expected",
    [
        # sp_columns (table) path reports type names.
        ("decimal", 10, 2, 1, dt.Decimal(10, 2)),
        ("numeric", 38, 9, 0, dt.Decimal(38, 9, nullable=False)),
        ("decimal", 20, 0, 1, dt.Decimal(20, 0)),
        # pyodbc cursor.description (custom query) path reports Python types.
        (decimal.Decimal, 10, 2, 1, dt.Decimal(10, 2)),
        (decimal.Decimal, 38, 30, 1, dt.Decimal(38, 30)),
        (decimal.Decimal, 38, 0, False, dt.Decimal(38, 0, nullable=False)),
        # Non-decimal types are unaffected.
        ("int", 10, 0, 1, dt.Int32()),
        (int, 10, 0, 1, dt.Int32()),
        (float, 53, None, 1, dt.Float64()),
        (str, 30, None, 1, dt.String()),
        (datetime.datetime, 23, 3, 1, dt.Timestamp()),
    ],
)
def test_type_from_result_set_info(type_name, precision, scale, nullable, expected):
    datatypes = get_module_under_test()
    result = datatypes.type_from_result_set_info(
        "col", type_name, precision, scale, nullable
    )
    assert result == expected


@pytest.mark.skipif(not get_module_under_test(), reason="No Sybase driver")
def test_type_from_result_set_info_unsupported():
    datatypes = get_module_under_test()
    with pytest.raises(NotImplementedError):
        datatypes.type_from_result_set_info("col", "not_a_type", None, None, 1)
