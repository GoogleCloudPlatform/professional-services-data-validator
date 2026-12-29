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

from functools import partial

import ibis.expr.datatypes as dt
from ibis.backends.mssql.datatypes import (
    _from_mssql_typenames,
    _from_mssql_types,
    _to_mssql_types,
    MSSQLType,
)
from sqlalchemy.dialects import mssql

# Needs to be VARCHAR instead of NVARCHAR for Hash function
_to_mssql_types[dt.String] = mssql.VARCHAR
_to_mssql_types[dt.Float64] = mssql.FLOAT


class MoneyDecimal(dt.Decimal):
    """Decimal data type for money and smallmoney columns of custom queries.

    Ibis builds the SQLAlchemy columns of a custom query from their Ibis data types, this
    maps back to MONEY where a plain Decimal would become NUMERIC.
    """

    # DVT uses the string form of data types, so it must be the same as for a Decimal.
    name = "Decimal"


_to_mssql_types[MoneyDecimal] = mssql.MONEY

# Ibis maps money types to integers, for both table columns and custom queries.
_from_mssql_types[mssql.MONEY] = partial(dt.Decimal, 19, 4)
_from_mssql_types[mssql.SMALLMONEY] = partial(dt.Decimal, 10, 4)
_from_mssql_typenames["MONEY"] = partial(MoneyDecimal, 19, 4)
_from_mssql_typenames["SMALLMONEY"] = partial(MoneyDecimal, 10, 4)

_original_to_ibis = MSSQLType.to_ibis


@classmethod
def _sa_mssql_to_ibis(cls, typ, nullable=True):
    if isinstance(typ, mssql.DATETIMEOFFSET):
        # Override DATETIMEOFFSET to remove timestamp scale of 7 for valid schema matching
        return dt.Timestamp(timezone="UTC", nullable=nullable)
    elif isinstance(typ, (mssql.DATETIME2, mssql.DATETIME)):
        # Override DATETIME2 and DATETIME to remove timestamp scale of 7 for valid schema matching
        return dt.Timestamp(nullable=nullable)
    elif isinstance(typ, mssql.TINYINT):
        return dt.Int16(nullable=nullable)
    return _original_to_ibis(typ, nullable=nullable)


MSSQLType.to_ibis = _sa_mssql_to_ibis
