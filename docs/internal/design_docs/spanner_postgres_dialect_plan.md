# Spanner PostgreSQL Dialect: Implementation Plan (issue #1725)

> [!IMPORTANT]
> **Approach:** Native `google-cloud-spanner` client with automatic dialect detection on the existing `Spanner` connection, paired with a compile-only SQLAlchemy PostgreSQL compiler. All technical spikes (compile-only Alchemy, dialect detection, and live Spanner PG SQL verification) are complete.

**Baseline:** branch `1725-spanner-postgresql-dialect` (`b09b3560`, merged with `origin/develop` @ `964b27c2`; Ibis 7.1.0, SQLAlchemy 2.0.51, `google-cloud-spanner` >=3.62.0).

---

## 1. Starting point

The PyArrow migration (**#1823**) and several GoogleSQL Spanner improvements are already merged into this branch. The PG-dialect implementation builds directly on them:

| Already in `develop` | What it provides for Spanner PG |
|---|---|
| PyArrow combiner & execution patches (`ad2a3522`, #1823) | Validation queries and random-row sampling fetch Arrow tables via `to_pyarrow()`. `third_party/ibis/ibis_pyarrow/execution.py` provides `_unify_record_batches()` and `_align_table_preserving_precision()`. |
| Standalone Spanner Arrow converter (`third_party/ibis/ibis_cloud_spanner/to_pyarrow.py`) | Converts `StreamedResultSet` rows into typed Arrow record batches from `result.metadata.row_type.fields`, with unit tests in `tests/unit/ibis_spanner/test_to_pyarrow.py`. |
| Data-plane dialect query (`7023b0b2`, #1879) | `SPANNER_DIALECT_QUERY` (`information_schema.database_options`) identifies `'GOOGLE_STANDARD_SQL'` vs `'POSTGRESQL'` using only `roles/spanner.databaseReader` and zero Admin API calls. |
| Expanded Spanner types (`16f26083` #1878, `ba82c439` #1907, `bc88a725` #1929) | `FLOAT32`, `ARRAY`, `UUID`, and clear `TypeError` handling for unsupported types are already implemented in `datatypes.py` and `to_pyarrow.py`. |
| `information_schema` metadata (`70a8a9f3` #1896, `64fe5403` #1904, `f66e6a4a` #1919) | `NOT NULL` detection, primary-key auto-detection, and view-aware `list_tables()` / `dvt_list_tables()` already run as data queries without Admin API calls. |
| Spanner parity suite (`c95fe124`, #1892) & CI wiring | `tests/system/data_sources/test_spanner.py` (1,114 lines) defines the parity bar. `cloudbuild.yaml` and `noxfile.py` already run `integration_spanner_pg` against `tests/system/data_sources/test_spanner_pg.py`. |
| `connections test` (`7d485df3`, #1895) & decimal PK literals (`4476be35`, #1927) | Dialect detection on connect validates credentials automatically. `FilterField._format_decimal_literal()` emits plain fixed-point decimals for any backend other than `"bigquery"` and `"spanner"`. |

**Existing `test_spanner_pg.py` and CI:** `tests/system/data_sources/test_spanner_pg.py` already exists with two tests asserting the old "not supported" error against `public.dvt_core_types`. It reads `SPANNER_INSTANCE` (default `span1`) and `SPANNER_PG_DATABASE` (default `pso_data_validator_postgres`), which `cloudbuild.yaml` runs with `PROJECT_ID=pso-kokoro-resources`. Rewriting those tests into live smoke tests belongs in **Phase 2** so CI stays green as soon as dialect routing lands.

**Test database gap:** The CI Spanner PG database (`span1`/`pso_data_validator_postgres`) has only `public.dvt_core_types`, versus 21 tables and views in the GoogleSQL database. Phase 3 adds a `pso_data_validator` schema that mirrors the GoogleSQL test tables and `dvt_core_types_vw` in `tests/resources/spanner_pg_test_tables.sql`. Like the GoogleSQL tests, the Spanner PG tests use a single `dvt_core_types`, in `pso_data_validator`; `public.dvt_core_types` stays in the database only because unrelated views depend on it.

---

## 2. Target architecture

```mermaid
flowchart TD
  CFG["Existing 'Spanner' connection<br/>(project / instance / database)"] --> CONNECT["spanner_connect()"]
  CONNECT --> DETECT{"detect_database_dialect()<br/>(SPANNER_DIALECT_QUERY)"}
  DETECT -- GOOGLE_STANDARD_SQL --> GSQL["SpannerBackend<br/>(name='spanner')"]
  DETECT -- POSTGRESQL --> PG["SpannerPostgresBackend<br/>(name='spanner_postgres')"]
  GSQL --> SHARED["ibis_cloud_spanner/native.py<br/>standalone helpers + to_pyarrow + datatypes"]
  PG --> SHARED
  PG --> COMP["SpannerPostgresCompiler (compile-only)<br/>SQLAlchemy PG dialect + registry deltas<br/>(sole SQLAlchemy-aware module)"]
  PG --> META["PG metadata via native SQL:<br/>information_schema.schemata / tables /<br/>columns / index_columns + LIMIT 0 fields"]
  SHARED --> SPANNER[("Cloud Spanner (gRPC)")]
```

### Shared native helpers and connection routing

Put shared native Spanner functions in a standalone module `third_party/ibis/ibis_cloud_spanner/native.py` rather than a shared base class (`SpannerBackend` extends `BaseSQLBackend`, whereas `SpannerPostgresBackend` extends `BaseAlchemyBackend`; standalone functions avoid MRO clashes):

- `create_spanner_handles(instance_id, database_id, project_id, credentials, api_endpoint)` -> `(client, instance, database)`.
- `detect_database_dialect(database)` -> runs `SPANNER_DIALECT_QUERY` on `database.snapshot()` and returns the dialect string.
- `schema_from_query(database, sql)` -> runs `sql` on `database.snapshot()`, reads `result.fields`, and maps them via `schema_from_spanner()`.
- `execute_to_pyarrow_batches(database, sql, fallback_schema, chunk_size, hex_columns=())` -> runs `sql` inside `database.snapshot()` and returns a `pa.ipc.RecordBatchReader`.

In `third_party/ibis/ibis_cloud_spanner/api.py::spanner_connect()`:
1. Open `(client, instance, database)` once with `create_spanner_handles(...)`.
2. Call `detect_database_dialect(database)`.
3. Instantiate `SpannerBackend` or `SpannerPostgresBackend` and pass the opened handles into `do_connect(..., client=client, instance=instance, database=database)`. Keep those handle parameters optional on `do_connect()` so existing direct callers and unit tests keep working unchanged. When handles are passed in, `do_connect()` does not run `SPANNER_DIALECT_QUERY` again: the caller has already detected the dialect, so the query runs once per connect. `SpannerBackend.do_connect()` only checks the dialect itself, raising for PostgreSQL, when it opens the handles.
4. Reuse `self.database_name` everywhere (fixing the six places in `ibis_cloud_spanner/__init__.py` that still create a new `self.instance.database(...)` per call and leak a session pool and maintenance thread).
5. Replace Admin API `Table.schema` and `Table.exists()` calls (which trigger `database.reload()` -> two Admin API RPCs) with direct `SELECT * FROM ... LIMIT 0` snapshot queries via `schema_from_query()`.

### Compile-only SQLAlchemy backend skeleton (verified on Ibis 7.1.0)

Keep all SQLAlchemy code inside `third_party/ibis/ibis_spanner_postgres/`. The backend extends `BaseAlchemyBackend` with `con = None` and returns a bound SQL string from `compile()`:

```python
class SpannerPostgresExprTranslator(PostgreSQLExprTranslator):
    _registry = operation_registry  # copied from ibis.backends.postgres.registry
    _dialect_name = "postgresql"    # keeps sqlglot happy for UnboundTable tests


class SpannerPostgresCompiler(PostgreSQLCompiler):
    translator_class = SpannerPostgresExprTranslator


class SpannerPostgresBackend(BaseAlchemyBackend):
    name = "spanner_postgres"
    compiler = SpannerPostgresCompiler
    dialect = pg_dialect()

    def __init__(self):
        self._con_args = ()
        self._con_kwargs = {}
        self.con = None
        self.meta = sa.MetaData()

    def table(self, name, database=None, schema=None):
        schema_name = schema or "public"
        ibis_schema = self.get_schema(name, schema=schema_name)
        ns = ops.Namespace(schema=schema_name, database=database)
        return ops.DatabaseTable(
            name=name, schema=ibis_schema, source=self, namespace=ns
        ).to_expr()

    def _get_sqla_table(self, name, namespace=None, autoload=True):
        schema_name = (namespace.schema if namespace else None) or "public"
        ibis_schema = self.get_schema(name, schema=schema_name)
        cols = [
            sa.Column(col, PostgresType.from_ibis(dtype), nullable=dtype.nullable)
            for col, dtype in ibis_schema.items()
        ]
        return sa.Table(
            name, self.meta, *cols, schema=schema_name, extend_existing=True
        )

    def _get_schema_using_query(self, query: str) -> sch.Schema:
        return schema_from_query(self.database_name, f"SELECT * FROM ({query}) AS t0 LIMIT 0")

    def sql(self, query: str, schema=None, dialect=None):
        ibis_schema = sch.schema(schema) if schema is not None else self._get_schema_using_query(query)
        return ops.SQLQueryResult(query, ibis_schema, self).to_expr()

    def compile(self, expr, limit=None, params=None, **kwargs) -> str:
        sa_expr = self.compiler.to_ast_ensure_limit(expr, limit, params=params).compile()
        return str(sa_expr.compile(dialect=self.dialect, compile_kwargs={"literal_binds": True}))
```

Returning a bound SQL `str` from `compile()` means `util.ibis_table_to_sql()`, `--dry-run`, verbose logging, and `partition_builder.py` all work without adding `"spanner_postgres"` to `clients.IBIS_ALCHEMY_BACKENDS`. Delegate `execute()` to `self.to_pyarrow(expr, ...).to_pandas()` for any remaining `.execute()` caller.

### Annotation-aware datatypes and `PG_NUMERIC` Arrow fetch

- **`datatypes.py`:** Inspect `field.type_annotation` recursively (including `array_element_type`). Map `TypeCode.NUMERIC` with `TypeAnnotationCode.PG_NUMERIC` to unbounded `dt.Decimal()`. `PG_JSONB` already maps via `TypeCode.JSON` -> `dt.json`, and `PG_OID` via `TypeCode.INT64` -> `dt.int64`.
- **`to_pyarrow.py`:** `PG_NUMERIC` cannot use GoogleSQL's fixed `pa.decimal128(38, 9)` (even `avg(bigint)` returns scale-16 `PG_NUMERIC` and raises `pa.ArrowInvalid: Rescaling Decimal128 value would cause data loss`). For `PG_NUMERIC` columns (and `ARRAY<PG_NUMERIC>`), infer the Arrow decimal type per chunk via `pa.array(values)` (falling back to `pa.decimal128(38, 9)` if all-NULL) and unify chunk schemas with `third_party/ibis/ibis_pyarrow/execution.py::_unify_record_batches`. Downstream, `_cast_column_preserving_precision()` already preserves wider precision and scale against `dt.Decimal().to_pyarrow()` for scalar `PG_NUMERIC` columns. It does not for `ARRAY<PG_NUMERIC>`: its decimal checks only match scalar types, so list values are cast to `pa.list_(pa.decimal128(38, 9))` with `safe=False`, which truncates scale beyond 9 and wraps values with more than 29 integer digits. This is left as is because DVT does not support array data types (`README.md`) and the combiner cannot compare list columns (`pc.equal` raises `ArrowNotImplementedError`), so an array value is never compared.

### Client-side hex for `HashBytes` (zero `combiner.py` changes)

`ops.HashBytes` has Ibis dtype `dt.binary` (`pa.binary()`). Other DVT engines emit a 64-character lowercase hex string (`pa.string()`), which `_align_table_preserving_precision()` casts to 64-byte ASCII hex `pa.binary()`. Note that PyArrow `pc.equal(pa.binary(), pa.string())` does not raise—it compares raw bytes to UTF-8 bytes and returns `False`.

Because Spanner PG has no SQL hex function (§3), `SpannerPostgresCompiler` compiles `ops.HashBytes` to `sha256(CAST(arg AS bytea))` (32 raw bytes). In `SpannerPostgresBackend.to_pyarrow_batches()`, find output columns produced by `ops.HashBytes` with a recursive AST walker over `table_expr.op()`:

- Walk each entry of the top-level `ops.Selection.selections`.
- Unwrap `ops.Alias` nodes.
- When hitting an `ops.TableColumn` whose `table` is a child `ops.Selection`, recurse into the matching named entry in that child's `selections` (handling `QueryBuilder`'s outer `SELECT t4.hash__all, t4.id FROM (SELECT t3.*, sha256(...) AS hash__all FROM t3) t4` projection).
- Return `True` only when the originating node is `ops.HashBytes`. Real `bytea` columns in `--comparison-fields` terminate at `ops.DatabaseTable` or `ops.SQLQueryResult` and remain raw `pa.binary()`.

For every detected `HashBytes` column, convert decoded raw `bytes` to lowercase `.hex()` strings (`pa.string()`) in `record_batches_from_result()` so `_align_table_preserving_precision()` casts them to 64-byte ASCII hex `pa.binary()`, matching every other DVT engine byte-for-byte.

### Schemas, identifier case, and schema validation

- **Real PG schemas:** `schema.table` refers to a PG schema (default `'public'`), not a Spanner database ID. `list_databases()` queries `information_schema.schemata` excluding `information_schema`, `pg_catalog`, and `spanner_sys`. `list_tables()`, `dvt_list_tables()`, `get_schema()`, and `list_primary_key_columns()` filter on `table_schema = $1` (default `'public'`) using `$1`/`$2` positional parameters (`params={"p1": ..., "p2": ...}`).
- **Identifier case rule (matches open-source PostgreSQL):** The compiler relies on SQLAlchemy's PostgreSQL dialect quoting (automatically quotes reserved words like `"SELECT"` and mixed-case identifiers; leaves simple lowercase names unquoted). Metadata queries (`get_schema`, `NOT NULL`, `list_primary_key_columns`) match `table_schema` and `table_name` **case-sensitively** (matching `third_party/ibis/ibis_postgres/client.py:138`), rather than `LOWER(table_name)` as GoogleSQL Spanner does.
- **Unbounded `decimal` in schema validation:** `schema_validation.py` only compares precision/scale when both sides include `(...)`, so unbounded `"decimal"` versus `"decimal(38,9)"` or `"decimal(10,2)"` requires `--allow-list`, matching open-source PostgreSQL bare `numeric`. No change to `schema_validation.py` is needed.

### DVT `client.name` plumbing checklist

| File / symbol | Action for `"spanner_postgres"` |
|---|---|
| `data_validation/clients.py::get_ibis_table` | Add `"spanner_postgres"` to the `schema=schema_name` branch (like `"postgres"`). |
| `data_validation/clients.py::get_ibis_table_schema` | Pass `schema_name` to `client.get_schema(table_name, schema_name)`. `SpannerPostgresBackend.get_schema(table_name, schema=None)` takes the schema as its second parameter, so this positional call and the `schema=` keyword calls in the backend skeleton are the same call. |
| `data_validation/clients.py::get_ibis_query_schema` | Non-Alchemy `else` branch calls `client._get_schema_using_query(query_str)`—implemented on `SpannerPostgresBackend`. |
| `data_validation/query_builder/query_builder.py::FilterField._format_date_literal` | For `backend_name == "spanner_postgres"` and `isinstance(v, datetime.datetime)`, attach UTC (`+00:00`) when `v.tzinfo is None` and format as `'{str(v)}'::timestamptz` so tuple `IN` literals do not parse in `America/Los_Angeles`. |
| `data_validation/query_builder/random_row_builder.py` | Add `"spanner_postgres"` to `SUPPORTS_SORT_BY_RANDOM` (uses standard `ORDER BY ibis.random() LIMIT N` with `ops.RandomScalar -> gen_random_uuid()`). |
| `third_party/ibis/ibis_addon/operations.py` | Import `third_party.ibis.ibis_spanner_postgres` so its translator and ops are registered. |
| `SpannerPostgresBackend.dvt_tuple_in_supported()` | Return `True`. |
| `data_validation/clients.py::IBIS_ALCHEMY_BACKENDS` | **Do not add**—`_verify_connection()` would call `con.connect()` on `con = None`. |
| `data_validation/consts.py::MAX_CONCAT_COLUMNS_DEFAULTS` | **Do not add** (`cli_tools.py:1630`)—`array_to_string(ARRAY[...], sep)` handles 400+ columns without Postgres's 100-arg limit. |
| `data_validation/config_manager.py:181` | **Do not add**—that `("oracle", "postgres")` branch calls `con.dispose()`, which fails when `con = None`. |

---

## 3. Verified Spanner PostgreSQL SQL behaviours

Verified on 2026-12-10 via read-only queries against a live Spanner PG database and local Ibis 7.1.0 compilation:

### Timezone evaluation (native gRPC SQL defaults to `America/Los_Angeles`)
Spanner returns `TIMESTAMPTZ` values in UTC over gRPC, but SQL evaluation defaults to `America/Los_Angeles`. `AT TIME ZONE`, `timezone()`, and `SHOW`/`SET TIMEZONE` all return `501 not supported`:
- `to_char(TIMESTAMPTZ '1970-01-01 00:00:01+00:00', 'YYYY-MM-DD HH24:MI:SS')` returns `'1969-12-31 16:00:01'` (and `0001-01-01` wraps to `'0001-12-31 16:07:02'`).
- `CAST(DATE '1970-01-02' AS timestamptz)` returns `1970-01-02 08:00:00+00:00`, shifting `EXTRACT(EPOCH FROM date_trunc('second', DATE '1970-01-02'))` to `115200` instead of `86400`.
- `CAST(TIMESTAMPTZ '1970-01-02 01:00:00+00:00' AS date)` returns `1970-01-01`.
- `TIMESTAMPTZ '2020-01-02 03:04:05'` (no offset) parses as `2020-01-02 11:04:05+00:00` (8 hours off), whereas `TIMESTAMPTZ '2020-01-02 03:04:05+00:00'` parses accurately as UTC.
- Every pure-SQL UTC expression in §4 (`spanner.date(arg, 'UTC')`, `(arg - DATE '1970-01-01') * 86400`, `CAST(CAST(arg AS text) || ' 00:00:00+00:00' AS timestamptz)`, and `EXTRACT(EPOCH FROM ...)` arithmetic) was verified exact from `0001-01-01` to `9999-12-31`.

### Bytea, hex, and SHA-256
- `encode(bytea, text)`, `decode(text, text)`, `to_hex(bigint)` return `501 not supported`; `to_hex(bytea)`, `spanner.to_hex(bytea)`, and `get_byte(bytea, bigint)` do not exist. None of the 49 `spanner.*` functions in `pg_catalog.pg_proc` encode or decode hex.
- `CAST(bytea AS text)` decodes UTF-8 rather than formatting `\x` hex, failing with `400 Invalid cast of bytes to UTF8 string` on arbitrary bytes (`sha256(...)`, `\xdeadbeef`).
- `convert_to(..., 'UTF8')` returns `501`, while `CAST(text AS bytea)` encodes UTF-8 directly. `sha256(CAST('Ünïcödé' AS bytea))` matches Python `hashlib.sha256` byte-for-byte.

### Aggregates and numeric formatting
- All built-in standard deviation and variance functions (`stddev_samp`, `stddev`, `stddev_pop`, `var_samp`, `variance`) return `501 not supported` for `bigint`, `double precision`, and `numeric`. The `PG_NUMERIC` algebraic formula in §4 avoids floating-point cancellation on large constant decimals (e.g. `col_dec_20` -> `0.0`) and returns `NULL` when `count <= 1` (guarding against PostgreSQL's `GREATEST(NULL, 0) -> 0`).
- `count(numeric)` and `count(jsonb)` return `501 not supported` (cast to `text` required). `count(bytea)`, `count(uuid)`, and `count(bool)` work directly.
- `sum(bigint)` and `avg(bigint)` return `TypeCode.NUMERIC` with `PG_NUMERIC` annotation (scale 16 on `avg(bigint)`).
- `min`/`max` do not exist for `uuid`, `bytea`, or `bool` (already handled by DVT's `uuid_string` cast and `byte_length` pre-aggregation step).
- `trim_scale(numeric)` returns `501 not supported`, and `CAST(numeric AS text)` preserves trailing fractional zeros (`123.30` -> `'123.30'`).

### Wide concatenation, sampling, tuple `IN`, window functions, and metadata
- `concat_ws` returns `501`; `concat(...)` caps at 100 arguments; linear 400-term `||` fails with `stack depth limit exceeded (max_stack_depth = 100kB)`. `array_to_string(ARRAY[...], sep)` succeeds on 400 elements with flat parse depth.
- `random()` returns `501`. Both `TABLESAMPLE spanner.reservoir (N)` (no `ROWS` keyword, base tables) and `ORDER BY gen_random_uuid() LIMIT N` (distinct per row, works on tables and subqueries) succeed.
- Tuple `IN` (`(k1, k2) IN ((...), (...))`) is supported up to 50 tuples; larger lists fail with `nested boolean predicates exceeds the maximum allowed limit of 75` (same for `ROW(...) IN (...)` at 75). Splitting into 50-tuple `OR` chunks still hits `Number of functions exceeds the maximum allowed limit of 1000` (fails at 200 tuples on a 3-column PK with a 4-column `--hash '*'`, and at 150 tuples on a 2-column PK with 400-column `dvt_many_cols`). Single-column `IN` works up to 10,000 values for simple literals, though 5,000 typed `TIMESTAMPTZ '...'` literals hit `Too many type casts in the statement` (bare `'...+00:00'` strings work). For composite keys at 5,000–10,000 rows, `INNER JOIN` against position-aligned `UNNEST('{...}'::<type>[]) WITH ORDINALITY` scales cleanly (see §8).
- `ROW_NUMBER() OVER (...)` returns `501 Statements with WINDOW clauses are not supported`, so Spanner PG is target-only for `generate-table-partitions`.
- Custom queries: `WITH` inside subqueries (`SELECT * FROM (WITH ...) AS t0`) and `VALUES` in `FROM` return `501 not supported`.
- Metadata: `information_schema.index_columns` exposes `index_type` directly (no join to `indexes` needed); `information_schema.tables` exposes `table_type` and `spanner_state`. Unquoted DDL identifiers fold to lowercase (`"pso_data_validator"."DVT_CORE_TYPES"` returns `42P01`, while unquoted `pso_data_validator.DVT_CORE_TYPES` resolves).

---

## 4. Compiler and registry deltas

**Registry base:** `third_party/ibis/ibis_spanner_postgres/registry.py` starts from **`ibis.backends.postgres.registry.operation_registry.copy()`** (upstream Ibis), **not** `PostgreSQLExprTranslator._registry` (which `third_party/ibis/ibis_addon/operations.py:403-415` patches in-place with Postgres-only `encode`, `convert_to`, `trim_scale`, and `to_char` overrides). Register DVT custom operations (`RawSQL`, `BinaryLength`, `PaddedCharLength`) explicitly.

Each row below gets a SQL-text unit test in `tests/unit/ibis_addon/test_compiler_matrix.py` or `tests/unit/ibis_spanner_pg/test_compiler.py`, which also serves as the acceptance suite for a future Ibis 9/10 sqlglot port:

| Operation / case | Spanner PG SQL output / behaviour | Reason |
|---|---|---|
| `ops.StringJoin` | `array_to_string(ARRAY[e1, e2, ...], sep)` | `concat_ws` 501; `concat` 100-arg cap; 400-term `||` exceeds stack depth. |
| `ops.HashBytes` (`sha256`) | `sha256(CAST(arg AS bytea))` (+ client-side hex in `to_pyarrow_batches`) | No SQL hex or `convert_to`; `CAST(text AS bytea)` is UTF-8. |
| `ops.Count` (`decimal`, `json`) | `count(CAST(arg AS text))` | `count(numeric)` and `count(jsonb)` return 501. |
| `ops.StandardDev` (`sample`) | `CASE WHEN count(CAST(x AS text)) > 1 THEN sqrt(CAST(GREATEST((sum(x::numeric * x::numeric) - sum(x::numeric)*sum(x::numeric)/count(CAST(x AS text))) / (count(CAST(x AS text)) - 1), 0) AS double precision)) ELSE NULL END` | All `stddev*`/`var*` aggregates return 501; `numeric` intermediates avoid cancellation; `CASE` preserves `NULL` for n<=1. |
| `ops.Cast` (`date -> timestamp`) | `CAST(CAST(arg AS text) || ' 00:00:00+00:00' AS timestamptz)` | Bare `CAST(date AS timestamptz)` uses `America/Los_Angeles`. |
| `ops.Cast` (`timestamp -> date`) | `spanner.date(arg, 'UTC')` | Bare `CAST(timestamptz AS date)` uses `America/Los_Angeles`. |
| `ops.Cast` (`* -> timestamp`) | `CAST(arg AS timestamptz)` (no-op if already `timestamp`; reject non-UTC tz) | Spanner PG has no `timestamp without time zone`. |
| `ops.Cast` (`decimal -> string`) | `CASE WHEN strpos(CAST(x AS text), '.') > 0 THEN rtrim(rtrim(CAST(x AS text), '0'), '.') ELSE CAST(x AS text) END` | `trim_scale` 501; `CAST(numeric AS text)` retains trailing fractional zeros. |
| `ops.Cast` (`binary <-> string`) | Raise `NotImplementedError` naming Spanner PG hex limitation | No SQL hex/decode function; fails early instead of cryptic UTF-8 cast error. |
| `ops.ExtractEpochSeconds` | `date`: `(arg - DATE '1970-01-01') * 86400`; `timestamp`: `CAST(EXTRACT(EPOCH FROM date_trunc('second', arg)) AS bigint)` | `date_trunc('second', date)` shifts by `America/Los_Angeles`; date subtraction is UTC-exact across `0001`–`9999`. |
| `ops.Strftime` (`%Y-%m-%d`) | `date`: `to_char(arg, 'YYYY-MM-DD')`; `timestamp`: `CAST(spanner.date(arg, 'UTC') AS text)` | Avoids `America/Los_Angeles` date rollover on `timestamptz`. |
| `ops.Strftime` (`%Y-%m-%d %H:%M:%S`) | `CAST(spanner.date(arg, 'UTC') AS text) \|\| ' ' \|\| lpad(CAST(CAST(mod(mod(s, 86400) + 86400, 86400) / 3600 AS bigint) AS text), 2, '0') \|\| ':' \|\| lpad(CAST(CAST(mod(mod(mod(s, 86400) + 86400, 86400), 3600) / 60 AS bigint) AS text), 2, '0') \|\| ':' \|\| lpad(CAST(mod(mod(s, 86400) + 86400, 86400) % 60 AS text), 2, '0')` where `s = CAST(floor(EXTRACT(EPOCH FROM arg)) AS bigint)`. Raise `NotImplementedError` for any other format string on `timestamp`. | `to_char(timestamptz, ...)` uses `America/Los_Angeles` and `AT TIME ZONE` returns 501. DVT only emits `%Y-%m-%d` and `%Y-%m-%d %H:%M:%S`. |
| `ops.Literal` (`datetime` / `dt.Timestamp`) | Attach UTC (`+00:00`) when naive and emit `TIMESTAMPTZ 'YYYY-MM-DD HH:MM:SS[.ffffff]+00:00'` | Offset-less timestamp literals parse in `America/Los_Angeles` (+8h shift). |
| `ops.TableColumn` | Omit `AT TIME ZONE` clause on `timestamptz` columns | `timezone(text, timestamptz)` returns 501. |
| `ops.RandomScalar` | `gen_random_uuid()` | `random()` 501; `gen_random_uuid()` works in `ORDER BY ... LIMIT N` on tables and subqueries. |
| `ops.RStrip` | `rtrim(arg, ' \t\n\r\x0b\x0c')` | Consistent whitespace stripping across engines. |
| `RawSQL`, `BinaryLength`, `PaddedCharLength` | `sa.literal_column(f"({sql})")`, `length(arg)`, `char_length(arg)` | Standard DVT addon operations (no padded `CHAR` type in Spanner PG). |

---

## 5. Implementation phases

```mermaid
flowchart LR
  P1["Phase 1: Foundation<br/>ibis_cloud_spanner/native.py helpers<br/>Annotation-aware datatypes<br/>PG_NUMERIC Arrow fetch"]
  P2["Phase 2: Compiler, Backend & Smoke Test<br/>SpannerPostgresCompiler + registry<br/>SpannerPostgresBackend + routing<br/>DVT client.name plumbing<br/>Update test_spanner_pg.py for CI"]
  P3["Phase 3: Test DDL, Schema & Column<br/>tests/resources/spanner_pg_test_tables.sql<br/>Admin DDL apply (dev + CI DBs)<br/>Schema, metadata, custom-query, column tests"]
  P4["Phase 4: Rows, Partitions & Docs<br/>Row validation parity (concat, comp-fields,<br/>hash, random rows, composite PK, UUID, wide)<br/>Target-only partitions<br/>docs/connections.md & limitations.md"]
  P1 --> P2 --> P3 --> P4
```

| # | Phase | Scope | Exit criteria |
|---|---|---|---|
| **1** | Shared native helpers & `PG_NUMERIC` Arrow fetch | Extract standalone helpers into `third_party/ibis/ibis_cloud_spanner/native.py`, reuse `self.database_name` everywhere, and replace Admin API `Table.schema`/`Table.exists` calls with `SELECT * FROM ... LIMIT 0`. Accept optional pre-opened handles in `do_connect()`. Add `TypeAnnotationCode.PG_NUMERIC` support to `datatypes.py` (`dt.Decimal()`, including arrays) and `to_pyarrow.py` (per-chunk decimal inference + `_unify_record_batches`, raising a clear `ValueError` on `NaN` or >76 digits). | `tests/unit/ibis_spanner/*` and `tests/system/data_sources/test_spanner.py` pass with no behaviour change for GoogleSQL. New unit tests in `tests/unit/ibis_spanner_pg/` (the directory for all PostgreSQL dialect unit tests) cover `PG_NUMERIC` (scale >9, precision >38, multi-chunk unification, all-NULL, `ARRAY<PG_NUMERIC>`, `NaN` error), `PG_JSONB`, and `PG_OID`. |
| **2** | Compiler, `SpannerPostgresBackend`, routing & CI smoke tests | Add `third_party/ibis/ibis_spanner_postgres/` with compile-only `SpannerPostgresCompiler`, all §4 registry deltas (based on upstream Ibis PG registry), PG `information_schema` metadata (`list_databases`, `list_tables`, `dvt_list_tables`, `get_schema`, `list_primary_key_columns`, `_get_schema_using_query`), recursive `HashBytes` client-side hex in `to_pyarrow_batches()`, and `dvt_tuple_in_supported() -> True`. Route `spanner_connect()` on `detect_database_dialect()`. Update `clients.py`, `query_builder.py` (`_format_date_literal`), `random_row_builder.py`, and `operations.py`. Rewrite existing `tests/system/data_sources/test_spanner_pg.py` from the two "not supported" tests into live connection + column validation smoke tests against `public.dvt_core_types`. | One SQL-text unit test per delta in §4 (including `test_compiler_matrix.py`), routing unit tests in `test_init.py`, `clients.py` / `FilterField` unit tests, and `HashBytes` AST/hex unit tests pass under `pytest tests/unit`. `nox -s integration_spanner_pg` passes against the live PG database (keeping `cloudbuild.yaml` green). |
| **3** | Test DDL + Schema, Metadata, Custom-Query & Column tests | Author `tests/resources/spanner_pg_test_tables.sql` (following the `tests/resources/<engine>_test_tables.sql` pattern) with full PG DDL/DML under `pso_data_validator` (including `dvt_core_types_vw`). **Maintainer prerequisite (`roles/spanner.databaseAdmin`):** apply DDL/DML to both the dev database and CI's `pso-kokoro-resources` (`span1`/`pso_data_validator_postgres`). Expand `test_spanner_pg.py` targeting `pso_data_validator` only covering `connections add/test`, `query`, `find-tables` (tables + views), schema validation (`NOT NULL`, reserved words, bools, `--allow-list` for `decimal`), custom-query column validation, and column validation (`count`, `sum`, `min`, `max`, `avg`, `std`, `DATE`/`TIMESTAMP`, `UUID`, large decimals, tricky dates, pangrams). | All Phase 3 tests pass via `nox -s integration_spanner_pg` (including cross-engine tests against BigQuery). |
| **4** | Row validation parity, partitions & user docs | Add row validation tests to `test_spanner_pg.py` (primary schema `pso_data_validator`): `--concat`, `--comparison-fields`, `--hash` (Spanner PG and BigQuery), auto-PKs, `--use-random-row`, composite PKs (high-volume composite PK skipped pending §8 follow-on), `UUID`, large decimals, tricky dates/strings, pangrams, `dvt_many_cols` (400 cols), custom-query row, and `--dry-run`. Verify `generate-table-partitions` with Spanner PG as target. Update `docs/connections.md` and `docs/limitations.md`. | `test_spanner_pg.py` matches `test_spanner.py` parity (with documented §6 exceptions). `black`, `flake8`, and `pytest tests/unit` pass. |

---

## 6. Known limitations and failure behaviour

Update `docs/connections.md` (existing `Spanner` connection supports both GoogleSQL and PostgreSQL dialects via auto-detection) and `docs/limitations.md`:

- **`bytea` in `--concat` / `--hash` and binary primary keys:** Spanner PG has no SQL hex function (`encode`, `to_hex`). Row `--hash` over non-binary columns works via client-side hex, and `--comparison-fields` compares `bytea` directly. Attempting a `binary <-> string` cast raises `NotImplementedError` at compile time in `ibis_spanner_postgres/registry.py`.
- **`PG_NUMERIC` Arrow limits:** `NaN` values and decimals exceeding 76 total digits (`pa.decimal256`) cannot be represented as Arrow decimals. `to_pyarrow.py` catches these and raises a clear `ValueError` naming the column and limitation.
- **No `ROW_NUMBER()` window function:** Like GoogleSQL Spanner, Spanner PG cannot be the source table in `generate-table-partitions` (use it as the target instead).
- **Custom-query SQL restrictions:** Spanner PG rejects `WITH` inside subqueries and `VALUES` in `FROM`, so custom queries using top-level CTEs or `VALUES` cannot be wrapped as subqueries by DVT.
- **Composite-key random row sampling (`>50` rows):** Random row sampling (`--use-random-row`) on a composite primary key fails above 50 rows. Spanner PG rejects more than 50 tuples in one `IN` list and caps total functions per query at 1,000. `test_row_validation_vol_composite_pk_to_bigquery` is skipped on this branch and deferred to the cross-engine follow-on work in §8.
- **Timestamp precision:** Matches GoogleSQL Spanner—nanosecond values are compared at microsecond precision.

---

## 7. Decision record (options considered & prototype learnings)

| Option | Verdict | Why |
|---|---|---|
| **Native `google-cloud-spanner` + dialect auto-detection (chosen)** | **Selected** | Zero sidecar (works on Cloud Run/Functions/containers), fixes #1725 on the existing `Spanner` connection, avoids `pg_catalog` / `format_type()` reflection hacks, shares native fetch/metadata with GoogleSQL Spanner, and limits future Ibis 9/10 sqlglot porting to the compiler module alone. |
| **PGAdapter sidecar + `psycopg2` (`spangres-experiment` prototype)** | Dropped | Requires users and CI to run a Java/Docker sidecar, introduces a second `SpannerPostgres` connection type, relies on SQLAlchemy `dialect.py` reflection workarounds that vanish in Ibis 9+, and still hits the same Spanner PG SQL gaps. |
| **`spanner_dbapi` as SQLAlchemy driver** | Rejected | Installed `spanner_dbapi` has no PG dialect awareness and rewrites parameters to GoogleSQL `@a0`. |
| **`sqlalchemy-spanner`** | Rejected | GoogleSQL only. |

**Carried over from `spangres-experiment` (fixed as needed):** `count(numeric)` / `count(jsonb)` text casts, omitting `AT TIME ZONE`, forcing `timestamptz` casts, `dvt_spg_types` test table idea, and `test_spanner_pg.py` structure.
**Dropped from `spangres-experiment`:** PGAdapter, `psycopg2` dialect registration, `dialect.py`, OID map, `StaticPool`/`SET TIMEZONE`, `SpannerPostgres` connection type/CLI/docs, prototype `_string_join` (dropped table aliases and ignored separator), and `numeric(38,9)` hard-coding.

---

## 8. Deferred follow-on: cross-engine composite-key `INNER JOIN` filtering

Deferred from #1725 into a dedicated follow-on issue so this branch closes out with the documented >50-row Spanner PG limitation and avoids wider `QueryBuilder` changes during #1725 review.

### Problem across engines
- **Spanner PG:** Tuple `IN` breaks above 50 tuples (75 nested-boolean limit). Splitting into 50-tuple `OR` chunks still breaks at 200 tuples on `dvt_vol_composite_pk` with a 4-column `--hash '*'` and at 150 tuples on 400-column `dvt_many_cols` (2 PKs), because Spanner PG's 1,000-function limit spans the whole query.
- **SQL Server, Db2, and GoogleSQL Spanner** (see `docs/internal/design_docs/composite_pk_random_row_sampling_plan.md`): SQL Server's `OR`-of-`AND`s caps at `2000 // num_pks` (2,100-parameter limit); Db2 hits `SQL0973N AGENT_STACK_SZ` at 4,000 rows; GoogleSQL Spanner's 5×1,000 tuple `IN` runs slowly (`18.65s` at 5,000 rows via `Cross Apply` over 9.5M unnested rows).

### Verified design direction (opt-in backend hook)
1. **Engine-agnostic seam in `QueryBuilder` / `FilterField`:** Add a table-transforming filter path (`apply(table)`) called in `QueryBuilder.compile()` after `WHERE` filters. In `FilterField.composite_isin(client, columns, rows)`, delegate to an opt-in backend method (for example `client.dvt_composite_key_join(table, columns, rows)`) when present, keeping existing tuple `IN` and `OR`-of-`AND`s paths untouched for all other engines.
2. **Spanner PG implementation (verified live at 5,000–10,000 rows):** Deduplicate `rows` in Python and `INNER JOIN` against position-aligned PostgreSQL array string literals via `backend.sql(..., schema=keys_schema)` (emitted verbatim by `_VerbatimTextClause`):
   ```sql
   SELECT u0.v AS _dvt_k0, u1.v AS _dvt_k1, u2.v AS _dvt_k2
   FROM UNNEST('{...}'::bigint[]) WITH ORDINALITY AS u0(v, o)
   JOIN UNNEST('{...}'::text[]) WITH ORDINALITY AS u1(v, o) ON u0.o = u1.o
   JOIN UNNEST('{...}'::timestamptz[]) WITH ORDINALITY AS u2(v, o) ON u0.o = u2.o
   ```
   - Verified live on `dvt_vol_composite_pk`: `0.10s` at `n = 5` (`Distributed Cross Apply` + `KeyRangeAccumulator` PK lookups), `2.72s` at `n = 5,000` end-to-end through `SpannerPostgresBackend` with user `WHERE` filter and `sha256` client-side hex (`Hash Join` + `BloomFilterBuild`), `1.01s` on a custom-query base table, `0.77s` with full 400-column `sha256` hash on `dvt_many_cols`, and `2.20s` at `n = 10,000`.
   - Use `'{...}'::<type>[]` (1 cast per key column) rather than `ARRAY[...]` (which hits `400 Too many type casts` at 5,000 `TIMESTAMPTZ`/`DATE`/`NUMERIC` elements). Map Ibis dtypes directly to Spanner PG array types (`bigint`, `text`, `numeric`, `date`, `timestamptz`, `uuid`, `bool`, `double precision`, `real`, `bytea`) instead of `_compile_type()` (which emits `TIMESTAMP WITHOUT TIME ZONE` for naive `dt.Timestamp`).
   - Use `.select([table[c] for c in table.columns])` (passing the `Table` directly raises an `AttributeError` in Ibis 7.1 `Projector` on `InnerJoin`). Use `inner_join` rather than `semi_join` (which compiles to non-decorrelated `WHERE EXISTS` taking >50s at `n = 500`). For columns containing `None`, join with `(col == k) | (col.isnull() & k.isnull())`.
   - Once implemented, unskip `test_row_validation_vol_composite_pk_to_bigquery` at `random_row_batch_size=5000` and remove the >50-row bullet from `docs/limitations.md`.
3. **Other candidate engines for the same hook (to verify in the follow-on issue):** SQL Server (`OPENJSON` or `VALUES` chunks of 1,000 with `UNION ALL`), Db2 (multi-row `VALUES`), and optionally GoogleSQL Spanner (`UNNEST([STRUCT(...)])`). Also evaluate avoiding per-literal `TIMESTAMPTZ` casts in large single-column `IN` lists on Spanner PG (5,000 `TIMESTAMPTZ '...'` literals hit `Too many type casts`, whereas bare `'...+00:00'` strings succeeded).
