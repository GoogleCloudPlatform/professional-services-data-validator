# Copyright 2023 Google Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import ibis.expr.operations as ops
import ibis.expr.datatypes as dt
from ibis.backends.base.sql import compiler as sql_compiler
from ibis.backends.bigquery.registry import OPERATION_REGISTRY, bigquery_cast
from ibis.backends.bigquery.registry import _literal as bigquery_literal

from third_party.ibis.ibis_addon.literals import (
    format_googlesql_numeric_literal,
    is_finite_decimal_literal,
)

_registry = OPERATION_REGISTRY.copy()

STRFTIME_FORMAT_FUNCTIONS = {
    dt.date: "DATE",
    dt.Timestamp(timezone="UTC"): "TIMESTAMP",
}


def _compiles_strftime(translator, op):
    """Timestamp formatting."""
    arg = op.arg
    format_str = op.format_str
    arg_type = arg.dtype
    # NOT NULL columns have a different Ibis type, ignore nullability in the lookup.
    strftime_format_func_name = STRFTIME_FORMAT_FUNCTIONS[arg_type.copy(nullable=True)]
    fmt_string = translator.translate(format_str)
    # Deal with issue 1181 due a GoogleSQL bug with dates before 1000 CE affects both date and timestamp types
    if format_str.value.startswith("%Y"):
        fmt_string = fmt_string.replace("%Y", "%E4Y", 1)
    arg_formatted = translator.translate(arg)
    if isinstance(arg_type, dt.Timestamp) and arg_type.timezone is None:
        # As per issue-767, fixes issue in Spanner where TIMESTAMP() function
        # throws exception if column is already a TIMESTAMP
        arg_formatted = arg_formatted.rstrip(")")
        arg_formatted = arg_formatted.lstrip("TIMESTAMP(")
        return "FORMAT_{}({}, {})".format(
            strftime_format_func_name,
            fmt_string,
            arg_formatted,
        )
    elif isinstance(arg_type, dt.Timestamp):
        # As per issue-767, fixes issue in Spanner where TIMESTAMP() function
        # throws exception if column is already a TIMESTAMP
        arg_formatted = arg_formatted.rstrip(")")
        arg_formatted = arg_formatted.lstrip("TIMESTAMP(")
        return "FORMAT_{}({}, {}, {!r})".format(
            strftime_format_func_name,
            fmt_string,
            arg_formatted,
            arg_type.timezone,
        )
    else:
        return "FORMAT_{}({}, {})".format(
            strftime_format_func_name, fmt_string, arg_formatted
        )


def _date_to_utc_timestamp(arg_formatted: str) -> str:
    """Convert a Spanner DATE expression to a TIMESTAMP at midnight UTC.

    A bare CAST(date AS TIMESTAMP) in Spanner uses the default time zone
    (America/Los_Angeles) rather than UTC, therefore we specify UTC explicitly.
    """
    return f"TIMESTAMP({arg_formatted}, 'UTC')"


def _cast(translator: sql_compiler.ExprTranslator, op: ops.Cast) -> str:
    """Compile a Cast operation with Spanner-specific TIMESTAMP handling.

    Spanner GoogleSQL has no DATETIME type, so casts to a timezone-naive or UTC
    timestamp map to Spanner TIMESTAMP (converting DATE values at midnight UTC).
    Casts from TIMESTAMP to DATE use the UTC date rather than Spanner's default
    time zone (America/Los_Angeles). All other casts delegate to bigquery_cast.

    Note: Casting a timezone-naive STRING expression to TIMESTAMP uses Spanner's
    default time zone (America/Los_Angeles) rather than UTC.

    Args:
        translator: The Spanner SQL expression translator.
        op: The Ibis Cast operation node.

    Returns:
        Compiled GoogleSQL expression string.

    Raises:
        TypeError: If casting to a Timestamp with a non-UTC timezone.
    """
    arg, target_type = op.arg, op.to
    arg_formatted = translator.translate(arg)
    if target_type.is_date() and arg.dtype.is_timestamp():
        return f"DATE({arg_formatted}, 'UTC')"
    if not target_type.is_timestamp():
        return bigquery_cast(arg_formatted, arg.dtype, target_type)
    if target_type.timezone not in (None, "UTC"):
        raise TypeError(
            "DVT Spanner backend does not support casting to timestamps with "
            "timezones other than 'UTC'"
        )
    if arg.dtype.is_date():
        return _date_to_utc_timestamp(arg_formatted)
    if arg.dtype.is_timestamp():
        # All Spanner timestamps are TIMESTAMP, no cast required.
        return arg_formatted
    # Preserve BigQuery special cases (e.g. INT64 -> TIMESTAMP_SECONDS).
    return bigquery_cast(arg_formatted, arg.dtype, dt.Timestamp(timezone="UTC"))


def _extract_epoch_seconds(
    translator: sql_compiler.ExprTranslator, op: ops.ExtractEpochSeconds
) -> str:
    """Compile ExtractEpochSeconds to Spanner UNIX_SECONDS.

    Spanner UNIX_SECONDS only accepts TIMESTAMP, so DATE inputs are first
    converted to midnight UTC TIMESTAMP expressions.

    Args:
        translator: The Spanner SQL expression translator.
        op: The Ibis ExtractEpochSeconds operation node.

    Returns:
        Compiled GoogleSQL UNIX_SECONDS(...) expression string.
    """
    arg = op.arg
    arg_formatted = translator.translate(arg)
    if arg.dtype.is_date():
        arg_formatted = _date_to_utc_timestamp(arg_formatted)
    return f"UNIX_SECONDS({arg_formatted})"


def _literal(translator: sql_compiler.ExprTranslator, op: ops.Literal) -> str:
    """Format literals for Spanner SQL.

    Finite decimals are written as NUMERIC '<fixed-point>' because Spanner has no
    BIGNUMERIC type and the upstream BigQuery formatter can emit BIGNUMERIC, scientific
    notation (e.g. NUMERIC '5.2E+3') or raise for decimal types other than (38, 9) and
    (76, 38). Everything else, including NULL and NaN, uses the upstream formatter.
    """
    if op.dtype.is_decimal() and is_finite_decimal_literal(op):
        return format_googlesql_numeric_literal(op.value, allow_bignumeric=False)
    return bigquery_literal(translator, op)


_registry.update(
    {
        ops.Cast: _cast,
        ops.ExtractEpochSeconds: _extract_epoch_seconds,
        ops.Literal: _literal,
        ops.Strftime: _compiles_strftime,
    }
)
