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

"""Helpers for rendering literal values in backend specific SQL."""

import decimal


def is_finite_decimal_literal(op) -> bool:
    """Return True if an ops.Literal should be rendered with format_decimal_literal().

    That is a non-null, finite value that is either typed as a decimal or is a decimal.Decimal.
    Non-finite decimals (NaN, Infinity) return False so callers fall back to the dialect's
    standard literal handling.
    """
    value = op.value
    if value is None:
        return False
    if not (op.dtype.is_decimal() or isinstance(value, decimal.Decimal)):
        return False
    try:
        return decimal.Decimal(value).is_finite()
    except (TypeError, ValueError, decimal.InvalidOperation):
        return False


def format_decimal_literal(value) -> str:
    """Return a fixed-point SQL literal string for a finite decimal value.

    The output has no scientific notation and no trailing fractional zeros, for example
    Decimal("5.2E+3") -> "5200" and Decimal("12.3400") -> "12.34".

    Values fetched via PyArrow carry the full scale of the source column, e.g. a BigQuery
    BIGNUMERIC key has 38 fractional digits. Trimming the zeros keeps literals within the
    precision limits of engines such as Db2 (31 digits).

    We deliberately do not use Decimal.normalize() because it rounds to the current
    decimal context precision (28 digits by default).

    Raises:
        ValueError: For NaN and Infinity. There is no portable unquoted SQL literal for these,
            the bare words would be parsed as identifiers. Callers should check
            is_finite_decimal_literal() and use the dialect's own handling instead.
    """
    if not isinstance(value, decimal.Decimal):
        value = decimal.Decimal(str(value))
    if not value.is_finite():
        raise ValueError(f"Cannot format non-finite decimal as a SQL literal: {value}")
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    if text == "-0":
        text = "0"
    return text
