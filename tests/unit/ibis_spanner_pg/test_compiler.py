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

"""SQL-text unit tests for every Spanner PostgreSQL compiler and registry delta."""

import datetime

import ibis
from ibis.backends.postgres.compiler import PostgreSQLCompiler
import pytest

from data_validation import consts
import third_party.ibis.ibis_addon.operations as dvt_ops
from third_party.ibis.ibis_spanner_postgres import SpannerPostgresBackend

TABLE = ibis.table(
    {
        "id": "int64",
        "s": "string",
        "s2": "string",
        "b": "binary",
        "d": "decimal",
        "d_fixed": "decimal(10, 2)",
        "j": "json",
        "dt": "date",
        "ts": "timestamp('UTC')",
        "f": "float64",
        "flag": "bool",
        "u": "uuid",
    },
    name="t",
)


def _compile(expr) -> str:
    return SpannerPostgresBackend().compile(expr)


def test_string_join_uses_array_to_string():
    sql = _compile(ibis.literal("|").join([TABLE.s, TABLE.s2]).name("joined"))

    assert "array_to_string(ARRAY[t0.s, t0.s2], '|') AS joined" in sql
    assert "concat_ws" not in sql


def test_string_join_wide_400_columns():
    wide_table = ibis.table({f"c{i}": "string" for i in range(400)}, name="wide")
    cols = [wide_table[f"c{i}"] for i in range(400)]

    sql = _compile(ibis.literal("").join(cols).name("joined"))

    assert "array_to_string(ARRAY[t0.c0," in sql
    assert "t0.c399], '') AS joined" in sql


def test_hashbytes_sha256_casts_to_bytea_without_encode():
    sql = _compile(TABLE.s.hashbytes().name("h"))

    assert "sha256(CAST(t0.s AS BYTEA)) AS h" in sql
    assert "encode(" not in sql
    assert "convert_to(" not in sql


def test_hashbytes_non_sha256_raises():
    with pytest.raises(NotImplementedError, match="sha256"):
        _compile(TABLE.s.hashbytes(how="md5").name("h"))


@pytest.mark.parametrize("col_name", ["d", "d_fixed", "j"])
def test_count_decimal_and_json_casts_to_text(col_name):
    sql = _compile(TABLE[col_name].count().name("cnt"))

    assert f"count(CAST(t0.{col_name} AS TEXT)) AS cnt" in sql


@pytest.mark.parametrize("col_name", ["id", "s", "b", "u", "flag"])
def test_count_other_types_not_cast_to_text(col_name):
    sql = _compile(TABLE[col_name].count().name("cnt"))

    assert f"count(t0.{col_name}) AS cnt" in sql


def test_standard_dev_sample_uses_numeric_algebraic_formula():
    sql = _compile(TABLE.d.std(how="sample").name("sd"))

    assert "stddev" not in sql.lower()
    assert "CASE WHEN (count(CAST(t0.d AS TEXT)) > 1)" in sql
    assert "sum(CAST(t0.d AS NUMERIC) * CAST(t0.d AS NUMERIC))" in sql
    assert "sum(CAST(t0.d AS NUMERIC)) * sum(CAST(t0.d AS NUMERIC))" in sql
    # Dividing more than once loses precision on large values that are close together.
    assert sql.count(" / ") == 1
    assert "greatest(" in sql
    assert "AS DOUBLE PRECISION" in sql
    assert "sqrt(" in sql
    assert "ELSE NULL END AS sd" in sql


def test_standard_dev_pop_uses_n_denominator():
    sql = _compile(TABLE.f.std(how="pop").name("sd"))

    assert "CASE WHEN (count(CAST(t0.f AS TEXT)) > 0)" in sql
    assert "count(CAST(t0.f AS TEXT)) - 1" not in sql
    assert "stddev" not in sql.lower()


@pytest.mark.parametrize("target_type", ["timestamp", "timestamp('UTC')"])
def test_cast_date_to_timestamp_appends_utc_midnight(target_type):
    sql = _compile(TABLE.dt.cast(target_type).name("x"))

    assert "CAST(CAST(t0.dt AS TEXT) || ' 00:00:00+00:00' AS timestamptz) AS x" in sql


def test_cast_timestamp_to_date_uses_spanner_utc_date():
    sql = _compile(TABLE.ts.cast("date").name("x"))

    assert "spanner.date(t0.ts, 'UTC') AS x" in sql
    assert "CAST(t0.ts AS DATE)" not in sql


def test_timestamp_date_method_uses_spanner_utc_date():
    sql = _compile(TABLE.ts.date().name("x"))

    assert "spanner.date(t0.ts, 'UTC') AS x" in sql


@pytest.mark.parametrize("target_type", ["timestamp", "timestamp('UTC')"])
def test_cast_timestamp_to_timestamp_is_noop(target_type):
    sql = _compile(TABLE.ts.cast(target_type).name("x"))

    assert "SELECT t0.ts AS x" in sql
    assert "CAST(" not in sql


@pytest.mark.parametrize("target_type", ["timestamp", "timestamp('UTC')"])
def test_cast_string_to_timestamp_uses_timestamptz(target_type):
    sql = _compile(TABLE.s.cast(target_type).name("x"))

    assert "CAST(t0.s AS timestamptz) AS x" in sql


def test_cast_non_utc_timestamp_raises():
    with pytest.raises(TypeError, match="other than 'UTC'"):
        _compile(TABLE.dt.cast("timestamp('Europe/London')").name("x"))


@pytest.mark.parametrize("col_name", ["d", "d_fixed"])
def test_cast_decimal_to_string_trims_trailing_fraction_zeros(col_name):
    sql = _compile(TABLE[col_name].cast("string").name("x"))

    assert (
        f"CASE WHEN (strpos(CAST(t0.{col_name} AS TEXT), '.') > 0) "
        f"THEN rtrim(rtrim(CAST(t0.{col_name} AS TEXT), '0'), '.') "
        f"ELSE CAST(t0.{col_name} AS TEXT) END AS x" in sql
    )
    assert "trim_scale" not in sql
    assert "to_char" not in sql


def test_cast_binary_to_string_raises():
    with pytest.raises(NotImplementedError, match="hex"):
        _compile(TABLE.b.cast("string").name("x"))


def test_cast_string_to_binary_raises():
    with pytest.raises(NotImplementedError, match="hex"):
        _compile(TABLE.s.cast("binary").name("x"))


def test_cast_uuid_string_normalises_lowercase():
    sql = _compile(TABLE.u.force_cast(consts.CONFIG_CAST_UUID_STRING).name("x"))

    assert "lower(CAST(t0.u AS TEXT)) AS x" in sql


def test_extract_epoch_seconds_date_uses_utc_subtraction():
    sql = _compile(TABLE.dt.epoch_seconds().name("x"))

    assert "(t0.dt - DATE '1970-01-01') * 86400 AS x" in sql
    assert "date_trunc" not in sql


def test_extract_epoch_seconds_timestamp_truncates_seconds():
    sql = _compile(TABLE.ts.epoch_seconds().name("x"))

    assert "CAST(EXTRACT(epoch FROM date_trunc('second', t0.ts)) AS BIGINT) AS x" in sql


def test_strftime_date_ymd():
    sql = _compile(TABLE.dt.strftime("%Y-%m-%d").name("x"))

    assert "to_char(t0.dt, 'YYYY-MM-DD') AS x" in sql


def test_strftime_timestamp_ymd_uses_spanner_utc_date():
    sql = _compile(TABLE.ts.strftime("%Y-%m-%d").name("x"))

    assert "CAST(spanner.date(t0.ts, 'UTC') AS TEXT) AS x" in sql
    assert "to_char" not in sql


def test_strftime_timestamp_ymdhms_uses_pure_sql_utc():
    sql = _compile(TABLE.ts.strftime("%Y-%m-%d %H:%M:%S").name("x"))

    s = "CAST(floor(EXTRACT(epoch FROM t0.ts)) AS BIGINT)"
    sec = f"mod(mod({s}, 86400) + 86400, 86400)"
    expected = (
        "CAST(spanner.date(t0.ts, 'UTC') AS TEXT)"
        f" || ' ' || lpad(CAST(CAST({sec} / 3600 AS BIGINT) AS TEXT), 2, '0')"
        f" || ':' || lpad(CAST(CAST(mod({sec}, 3600) / 60 AS BIGINT) AS TEXT), 2, '0')"
        f" || ':' || lpad(CAST({sec} % 60 AS TEXT), 2, '0')"
    )
    assert expected in sql
    assert "to_char" not in sql
    assert "%%" not in sql
    # Integer division must not cast divisor to NUMERIC (which would round half away from zero).
    assert "CAST(3600 AS NUMERIC)" not in sql
    assert "CAST(60 AS NUMERIC)" not in sql


def test_strftime_timestamp_unsupported_format_raises():
    with pytest.raises(NotImplementedError, match="strftime"):
        _compile(TABLE.ts.strftime("%Y/%m/%d").name("x"))


def test_literal_naive_datetime_attaches_utc():
    expr = TABLE.filter(TABLE.ts == datetime.datetime(2020, 1, 2, 3, 4, 5)).select(
        TABLE.id
    )
    sql = _compile(expr)

    assert "t0.ts = '2020-01-02 03:04:05+00:00'" in sql


def test_literal_aware_datetime_converts_to_utc_with_microseconds():
    tz_plus_2 = datetime.timezone(datetime.timedelta(hours=2))
    dt_val = datetime.datetime(2020, 1, 2, 5, 4, 5, 123456, tzinfo=tz_plus_2)
    expr = TABLE.filter(TABLE.ts == dt_val).select(TABLE.id)
    sql = _compile(expr)

    assert "t0.ts = '2020-01-02 03:04:05.123456+00:00'" in sql


def test_literal_datetime_isin_has_no_type_casts():
    """Spanner PG rejects more than 1000 type casts, random row sampling can exceed that."""
    values = [datetime.datetime(2020, 1, 1), datetime.datetime(2020, 1, 2)]
    sql = _compile(TABLE.filter(TABLE.ts.isin(values)).select(TABLE.id))

    assert "IN ('2020-01-01 00:00:00+00:00', '2020-01-02 00:00:00+00:00')" in sql
    assert "TIMESTAMPTZ" not in sql


def test_literal_string_backslash_is_not_doubled():
    sql = _compile(TABLE.filter(TABLE.s.isin([r"dir\file"])).select(TABLE.id))

    assert r"IN ('dir\file')" in sql


def test_literal_null_timestamp():
    sql = _compile(TABLE.select(ibis.null().cast("timestamp").name("x")))

    assert "NULL" in sql


def test_table_column_omits_at_time_zone():
    sql = _compile(TABLE.select(TABLE.ts))

    assert "AT TIME ZONE" not in sql
    assert "t0.ts" in sql


def test_random_scalar_uses_gen_random_uuid():
    sql = _compile(TABLE.select(TABLE.id).order_by(ibis.random()).limit(5))

    assert "ORDER BY gen_random_uuid() ASC" in sql
    assert "LIMIT 5" in sql
    assert "random()" not in sql.lower()


def test_rstrip_strips_all_whitespace():
    sql = _compile(TABLE.s.rstrip().name("x"))

    assert "rtrim(t0.s, ' \t\n\r\x0b\x0c') AS x" in sql


def test_raw_sql_addon_op():
    sql = _compile(
        TABLE.filter(dvt_ops.compile_raw_sql(TABLE, "id > 0")).select(TABLE.id)
    )

    assert "WHERE (id > 0)" in sql


def test_binary_length_addon_op():
    sql = _compile(TABLE.b.byte_length().name("x"))

    assert "length(t0.b) AS x" in sql


def test_padded_char_length_addon_op():
    sql = _compile(TABLE.s.padded_char_length().name("x"))

    assert "char_length(t0.s) AS x" in sql


def test_percent_signs_are_not_doubled():
    """numeric_dollar paramstyle avoids pyformat escaping '%' to '%%'."""
    expr = TABLE.filter(TABLE.s.like("%100%")).select(
        (TABLE.id % 10).name("m"),
        ibis.literal("50%").name("pct"),
    )
    sql = _compile(expr)

    assert "LIKE '%100%'" in sql
    assert "'50%' AS pct" in sql
    assert "t0.id % 10" in sql
    assert "%%" not in sql


def test_postgres_translator_registry_is_unaffected():
    """Copying upstream operation_registry leaves open-source PostgreSQL untouched."""
    pg_sql = str(PostgreSQLCompiler().to_sql(TABLE.s.hashbytes().name("h")))

    assert "encode(sha256(convert_to(t0.s, 'UTF8')), 'hex')" in pg_sql
