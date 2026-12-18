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

import os
from decimal import Decimal

import pytest

from tests.system.data_sources.common_functions import partition_table_test


@pytest.mark.parametrize(
    "connection_env, precision, from_clause",
    [
        pytest.param("DVT_TEST_REDSHIFT_CONN", 38, "", id="redshift"),
        pytest.param(
            "DVT_TEST_DB2_ZOS_CONN", 31, " FROM SYSIBM.SYSDUMMY1", id="db2-zos"
        ),
    ],
)
def test_generate_partitions_large_decimal_keys(connection_env, precision, from_clause):
    """Run against a saved DVT connection without requiring a seeded table."""
    connection = os.getenv(connection_env)
    if not connection:
        pytest.skip(f"Set {connection_env} to a saved DVT connection name")

    keys = [
        Decimal("123456789012345678901234567889"),
        Decimal("123456789012345678901234567890"),
        Decimal("123456789012345678901234567891"),
    ]
    query = " UNION ALL ".join(
        f"SELECT CAST('{key}' AS DECIMAL({precision}, 0)) AS id, "
        f"{row} AS col_data{from_clause}"
        for row, key in enumerate(keys, start=1)
    )
    partition_table_test(
        sc=connection,
        tc=connection,
        expected_ids=keys,
        tables="pso_data_validator.dvt_large_decimals",
        pk="id",
        filters=None,
        comparison="--comparison-fields=col_data",
        query_args=(f"-sq={query}", f"-tq={query}"),
    )
