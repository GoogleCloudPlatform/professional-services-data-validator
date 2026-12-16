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

import importlib.util
import pathlib
import sys
import types

import ibis.expr.datatypes as dt
import pytest
import sqlalchemy.types as sat

_DATATYPES_PATH = (
    pathlib.Path(__file__).parents[3]
    / "third_party"
    / "ibis"
    / "ibis_db2"
    / "datatypes.py"
)


@pytest.fixture
def db2_type(monkeypatch):
    """Load Db2Type with the Db2 driver modules stubbed.

    The real drivers are not needed for unit tests: datatypes.py only reads
    constants from ibm_db_dbi and the ischema_names dict from ibm_db_sa.
    """
    ibm_db_dbi = types.ModuleType("ibm_db_dbi")
    for name in [
        "STRING",
        "NUMBER",
        "TEXT",
        "BINARY",
        "BIGINT",
        "FLOAT",
        "DECIMAL",
        "DATE",
        "TIME",
        "DATETIME",
        "BOOLEAN",
        "ROWID",
    ]:
        setattr(ibm_db_dbi, name, name)

    class DB2Dialect_ibm_db:
        ischema_names = {"VARGRAPHIC": sat.VARCHAR}

    ibm_db = types.ModuleType("ibm_db_sa.ibm_db")
    ibm_db.DB2Dialect_ibm_db = DB2Dialect_ibm_db
    ibm_db_sa = types.ModuleType("ibm_db_sa")
    ibm_db_sa.ibm_db = ibm_db
    monkeypatch.setitem(sys.modules, "ibm_db_dbi", ibm_db_dbi)
    monkeypatch.setitem(sys.modules, "ibm_db_sa", ibm_db_sa)
    monkeypatch.setitem(sys.modules, "ibm_db_sa.ibm_db", ibm_db)

    spec = importlib.util.spec_from_file_location(
        "db2_datatypes_under_test", _DATATYPES_PATH
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.Db2Type, DB2Dialect_ibm_db.ischema_names


@pytest.mark.parametrize(
    "typ",
    [
        # ibm-db-sa >= 0.5.0 builds these directly for FOR BIT DATA columns.
        sat.VARBINARY(16),
        sat.BINARY(16),
        # ibm-db-sa < 0.5.0 gets BINARY through ischema_names.
        sat.BINARY(),
    ],
)
def test_binary_types_map_to_binary(db2_type, typ):
    dtype = db2_type[0].to_ibis(typ, nullable=False)

    assert dtype == dt.Binary(nullable=False)


@pytest.mark.parametrize(
    "typ",
    [
        # DECFLOAT without a precision (ibm-db-sa < 0.5.0).
        sat.DOUBLE(),
        # DECFLOAT(16) and DECFLOAT(34) (ibm-db-sa >= 0.5.0).
        sat.DOUBLE(precision=16),
        sat.DOUBLE(precision=34),
    ],
)
def test_decfloat_maps_to_plain_decimal(db2_type, typ):
    dtype = db2_type[0].to_ibis(typ)

    assert dtype == dt.Decimal()
    assert dtype.precision is None
    assert dtype.scale is None


def test_other_types_use_the_default_mapping(db2_type):
    assert db2_type[0].to_ibis(sat.INTEGER()) == dt.Int32()
    assert db2_type[0].to_ibis(sat.FLOAT()) == dt.Float64()
    assert db2_type[0].to_ibis(sat.NUMERIC(10, 2)) == dt.Decimal(10, 2)


def test_ischema_names_overrides_are_registered(db2_type):
    ischema_names = db2_type[1]

    assert ischema_names["BINARY"] is sat.BINARY
    assert ischema_names["VARBINARY"] is sat.BINARY
    assert ischema_names["DECFLOAT"] is sat.DOUBLE
