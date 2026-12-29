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

import ibis.expr.datatypes as dt
import pytest
from ibis.backends.mssql.datatypes import MSSQLType, _type_from_result_set_info
from sqlalchemy.dialects import mssql

# Import required in order to patch Ibis SQL Server data types.
import third_party.ibis.ibis_mssql.datatypes  # noqa: F401


@pytest.mark.parametrize("nullable", [True, False])
@pytest.mark.parametrize(
    "sa_type,type_name,precision",
    [
        (mssql.MONEY(), "money", 19),
        (mssql.SMALLMONEY(), "smallmoney", 10),
    ],
)
def test_money_types_are_decimal(sa_type, type_name, precision, nullable):
    expected = dt.Decimal(precision, 4, nullable=nullable)
    result_set_info = {
        "system_type_name": type_name,
        "precision": precision,
        "scale": 4,
        "is_nullable": nullable,
    }

    # Table columns.
    assert MSSQLType.to_ibis(sa_type, nullable=nullable) == expected
    # Custom query columns, which must map back to a money type.
    query_type = _type_from_result_set_info(result_set_info)
    assert query_type.is_decimal()
    assert str(query_type) == str(expected)
    assert MSSQLType.from_ibis(query_type) is mssql.MONEY
