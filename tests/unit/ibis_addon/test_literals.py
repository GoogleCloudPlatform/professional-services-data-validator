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

import decimal

import pytest

from third_party.ibis.ibis_addon.literals import format_decimal_literal


@pytest.mark.parametrize(
    "value,expected",
    [
        (decimal.Decimal("0"), "0"),
        (decimal.Decimal("-0.000"), "0"),
        (decimal.Decimal("123"), "123"),
        (decimal.Decimal("-123"), "-123"),
        (decimal.Decimal("12.3400"), "12.34"),
        (decimal.Decimal("-12.3400"), "-12.34"),
        (decimal.Decimal("100.00"), "100"),
        (decimal.Decimal("0.000000001"), "0.000000001"),
        (decimal.Decimal("5.2E+3"), "5200"),
        (decimal.Decimal("1E-10"), "0.0000000001"),
        # More digits than the default decimal context precision (28).
        (
            decimal.Decimal("323456789012345678901234567891"),
            "323456789012345678901234567891",
        ),
        # Full BigQuery BIGNUMERIC scale as returned by PyArrow.
        (
            decimal.Decimal(
                "323456789012345678901234567891.00000000000000000000000000000000000000"
            ),
            "323456789012345678901234567891",
        ),
        (
            decimal.Decimal("12345678901234567890123456789.123456789"),
            "12345678901234567890123456789.123456789",
        ),
        # Non-decimal inputs.
        (123, "123"),
        (1.5, "1.5"),
    ],
)
def test_format_decimal_literal(value, expected):
    assert format_decimal_literal(value) == expected


@pytest.mark.parametrize(
    "value,expected",
    [
        (decimal.Decimal("NaN"), "NaN"),
        (decimal.Decimal("Infinity"), "Infinity"),
        (decimal.Decimal("-Infinity"), "-Infinity"),
    ],
)
def test_format_decimal_literal_non_finite(value, expected):
    assert format_decimal_literal(value) == expected
