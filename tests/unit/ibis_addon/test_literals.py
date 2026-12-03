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
from unittest import mock

import ibis.expr.datatypes as dt
import pytest

from third_party.ibis.ibis_addon.literals import (
    format_decimal_literal,
    is_finite_decimal_literal,
)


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
    "value",
    [
        decimal.Decimal("NaN"),
        decimal.Decimal("Infinity"),
        decimal.Decimal("-Infinity"),
        float("nan"),
    ],
)
def test_format_decimal_literal_non_finite(value):
    """Bare NaN/Infinity would be parsed as SQL identifiers so we refuse to format them."""
    with pytest.raises(ValueError, match="non-finite"):
        format_decimal_literal(value)


@pytest.mark.parametrize(
    "dtype,value,expected",
    [
        (dt.Decimal(38, 0), decimal.Decimal("123"), True),
        (dt.Decimal(38, 2), 123, True),
        (dt.Decimal(38, 0), decimal.Decimal("NaN"), False),
        (dt.Decimal(38, 0), decimal.Decimal("Infinity"), False),
        (dt.Decimal(38, 0), decimal.Decimal("-Infinity"), False),
        (dt.Decimal(38, 0), None, False),
        # A Decimal value is formatted even if the literal is not typed as decimal.
        (dt.float64, decimal.Decimal("1.5"), True),
        (dt.float64, 1.5, False),
        (dt.int64, 1, False),
        (dt.string, "1", False),
    ],
)
def test_is_finite_decimal_literal(dtype, value, expected):
    op = mock.Mock(dtype=dtype, value=value)
    assert is_finite_decimal_literal(op) is expected
