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


def format_decimal_literal(value) -> str:
    """Return a fixed-point SQL literal string for a decimal value.

    The output has no scientific notation and no trailing fractional zeros, for example
    Decimal("5.2E+3") -> "5200" and Decimal("12.3400") -> "12.34".

    Values fetched via PyArrow carry the full scale of the source column, e.g. a BigQuery
    BIGNUMERIC key has 38 fractional digits. Trimming the zeros keeps literals within the
    precision limits of engines such as Db2 (31 digits).

    We deliberately do not use Decimal.normalize() because it rounds to the current
    decimal context precision (28 digits by default).
    """
    if not isinstance(value, decimal.Decimal):
        value = decimal.Decimal(str(value))
    if not value.is_finite():
        return str(value)
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    if text == "-0":
        text = "0"
    return text
