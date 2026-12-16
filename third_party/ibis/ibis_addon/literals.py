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


def format_googlesql_numeric_literal(
    value, dtype=None, allow_bignumeric: bool = True
) -> str:
    """Return a typed GoogleSQL literal for a finite decimal, e.g. NUMERIC '12.34'.

    GoogleSQL parses an unquoted decimal-point literal as FLOAT64 and rejects unquoted
    integers beyond INT64, so exact decimals must be written as typed literals.

    BIGNUMERIC is chosen when the value has more than 29 integer digits or more than 9
    fractional digits, or when dtype has precision > 38 or scale > 9, which exceed
    NUMERIC bounds. Spanner has no BIGNUMERIC so callers pass allow_bignumeric=False.
    """
    val_str = format_decimal_literal(value)
    if not allow_bignumeric:
        return f"NUMERIC '{val_str}'"
    parts = val_str.lstrip("-").split(".")
    int_len = len(parts[0])
    frac_len = len(parts[1]) if len(parts) > 1 else 0
    if (
        int_len > 29
        or frac_len > 9
        or (getattr(dtype, "precision", None) and dtype.precision > 38)
        or (getattr(dtype, "scale", None) and dtype.scale > 9)
    ):
        return f"BIGNUMERIC '{val_str}'"
    return f"NUMERIC '{val_str}'"
