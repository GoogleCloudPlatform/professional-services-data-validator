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

"""Unit tests for third_party/ibis/ibis_cloud_spanner/registry.py."""

import ibis
import ibis.expr.datatypes as dt
import pytest

from third_party.ibis.ibis_cloud_spanner.compiler import SpannerCompiler


@pytest.mark.parametrize("nullable", [True, False])
@pytest.mark.parametrize(
    ("dtype", "format_str", "expected"),
    [
        (
            dt.Timestamp(timezone="UTC"),
            "%Y-%m-%d %H:%M:%S",
            "FORMAT_TIMESTAMP('%E4Y-%m-%d %H:%M:%S', t0.`id`, 'UTC')",
        ),
        # A timestamp without a timezone is formatted in UTC.
        (
            dt.Timestamp(),
            "%Y-%m-%d %H:%M:%S",
            "FORMAT_TIMESTAMP('%E4Y-%m-%d %H:%M:%S', t0.`id`, 'UTC')",
        ),
        (dt.date, "%Y-%m-%d", "FORMAT_DATE('%E4Y-%m-%d', t0.`id`)"),
    ],
)
def test_strftime_nullable_and_not_null_columns(dtype, format_str, expected, nullable):
    """NOT NULL columns, e.g. primary keys, format like nullable ones (issue-1891)."""
    table = ibis.table({"id": dtype.copy(nullable=nullable)}, name="dvt_datetime_id")

    sql = SpannerCompiler.to_sql(table.id.strftime(format_str).name("id_str"))

    assert expected in sql
