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
| Spanner parity test suite (`c95fe124`, #1892) & `noxfile.py` | `tests/system/data_sources/test_spanner.py` (1,114 lines) and `third_party/ibis/ibis_cloud_spanner/tests/` define the full parity bar. `nox -s integration_spanner_pg` is already wired to `tests/system/data_sources/test_spanner_pg.py` using `PROJECT_ID`. |
| `connections test` (`7d485df3`, #1895) & decimal PK literals (`4476be35`, #1927) | Dialect detection on connect validates credentials automatically. `FilterField._format_decimal_literal()` emits plain fixed-point decimals for any backend other than `"bigquery"` and `"spanner"`. |

**Test database gap:** The Spanner PG test database (`pso_data_validator_pg`) currently contains 4 tables (`pso_data_validator.dvt_core_types`, `dvt_null_not_null`, `dvt_spg_types`, and `public.dvt_core_types`), versus 24 tables and views in GoogleSQL `pso_data_validator`. Phase 3 adds the remaining PG DDL/DML tables and `dvt_core_types_vw`.

---

## 2. Target architecture

```mermaid
flowchart TD
  CFG["Existing 'Spanner' connection<br/>(project / instance / database)"] --> CONNECT["spanner_connect()"]
  CONNECT --> DETECT{"SPANNER_DIALECT_QUERY<br/>(data-plane snapshot)"}
  DETECT -- GOOGLE_STANDARD_SQL --> GSQL["SpannerBackend<br/>(name='spanner')"]
  DETECT -- POSTGRESQL --> PG["SpannerPostgresBackend<br/>(name='spanner_postgres')"]
  GSQL --> SHARED["Shared native helpers:<br/>client/database reuse, snapshot,<br/>record_batches_from_result, datatypes"]
  PG --> SHARED
  PG --> COMP["SpannerPostgresCompiler (compile-only)<br/>SQLAlchemy PG dialect + registry deltas<br/>(sole SQLAlchemy-aware module)"]
  PG --> META["PG metadata via native SQL:<br/>information_schema.schemata / tables /<br/>columns / index_columns + LIMIT 0 fields"]
  SHARED --> SPANNER[("Cloud Spanner (gRPC)")]
```

### Key design points

- **Single `Spanner` connection type with dialect routing:** `spanner_connect()` opens one `spanner.Client`, `Instance`, and `Database`, runs `SPANNER_DIALECT_QUERY`, and passes those handles to `SpannerBackend` (`name = "spanner"`) or `SpannerPostgresBackend` (`name = "spanner_postgres"`). Reusing `self.database_name` everywhere avoids leaking a session pool and maintenance thread per query.
- **No Admin API metadata calls:** `google.cloud.spanner_v1.table.Table.schema` and `Table.exists()` trigger `database.reload()` (two Admin API RPCs). Both backends should read table schemas directly via `SELECT * FROM ... LIMIT 0` on `self.database_name.snapshot()`, avoiding Admin API quota and extra IAM permissions.
- **Compile-only SQLAlchemy encapsulated in one module:** `SpannerPostgresBackend` builds `sa.Table` objects from native Spanner metadata with `con = None` and compiles expressions using `PostgreSQLCompiler` + `literal_binds=True`.
  - Keep `"spanner_postgres"` **out** of `clients.IBIS_ALCHEMY_BACKENDS` (so `_verify_connection()` does not call `con.connect()`).
  - Return the bound SQL `str` from `SpannerPostgresBackend.compile()`. That makes `util.ibis_table_to_sql()`, `--dry-run`, verbose logging, and `partition_builder.py` work unchanged.
  - Set `_dialect_name = "postgresql"` on the translator so `UnboundTable` compilation in `test_compiler_matrix.py` passes sqlglot without unknown-dialect errors.
  - Delegate `SpannerPostgresBackend.execute()` to `self.to_pyarrow(expr, ...).to_pandas()` so any remaining `.execute()` caller (such as `partition_builder.py`) works.
- **Annotation-aware datatypes and `PG_NUMERIC` Arrow fetch:**
  - `datatypes.py` inspects `field.type_annotation` recursively (including `array_element_type`). `TypeCode.NUMERIC` with `TypeAnnotationCode.PG_NUMERIC` maps to unbounded `dt.Decimal()`. `PG_JSONB` maps via `TypeCode.JSON` to `dt.json`, and `PG_OID` via `TypeCode.INT64` to `dt.int64`.
  - `to_pyarrow.py` cannot map `PG_NUMERIC` to GoogleSQL's fixed `pa.decimal128(38, 9)`—even `avg(bigint)` returns scale-16 `PG_NUMERIC` and raises `pa.ArrowInvalid: Rescaling Decimal128 value would cause data loss`. For `PG_NUMERIC` columns (and `ARRAY<PG_NUMERIC>`), infer the Arrow decimal type per chunk via `pa.array(values)` (falling back to `pa.decimal128(38, 9)` if all-NULL) and unify chunks with `third_party/ibis/ibis_pyarrow/execution.py::_unify_record_batches`. Downstream, `_cast_column_preserving_precision()` already preserves wider precision and scale against `dt.Decimal().to_pyarrow()`.
- **Client-side hex for row hash (zero `combiner.py` changes):**
  - `ops.HashBytes` has Ibis dtype `dt.binary` (`pa.binary()`). Other DVT engines return a 64-character lowercase hex string (`pa.string()`), which `_align_table_preserving_precision()` casts to 64-byte ASCII hex `pa.binary()`.
  - Because Spanner PG has no SQL hex function (§3), `SpannerPostgresCompiler` compiles `ops.HashBytes` to `sha256(CAST(arg AS bytea))` (returning 32 raw bytes). In `SpannerPostgresBackend.to_pyarrow_batches()`, detect output columns produced by `ops.HashBytes` and convert raw decoded bytes to lowercase `.hex()` strings (`pa.string()`) before alignment casts them to `pa.binary()`. Note that PyArrow `pc.equal(pa.binary(), pa.string())` does not raise—it compares raw bytes to UTF-8 bytes and returns `False`—so normalising `HashBytes` columns inside the backend prevents silent row mismatches.
- **Real PostgreSQL schemas and schema validation:**
  - `schema.table` refers to a PG schema (default `'public'`), not a Spanner database ID.
  - `list_databases()` queries `information_schema.schemata` excluding `information_schema`, `pg_catalog`, and `spanner_sys`.
  - `list_tables()`, `dvt_list_tables()`, `get_schema()`, and `list_primary_key_columns()` filter on `table_schema = $1` (default `'public'`) using `$1`/`$2` positional parameters (`params={"p1": ..., "p2": ...}`).
  - In `schema_validation.py`, unbounded `"decimal"` versus fixed-precision targets (`decimal(38,9)`, `decimal(10,2)`) requires `--allow-list`, matching open-source PostgreSQL bare `numeric` behaviour. No change to `schema_validation.py` is needed.
- **DVT `client.name` plumbing checklist:**
  - `data_validation/clients.py::get_ibis_table`: pass `schema=schema_name` for `"spanner_postgres"` (unlike `"spanner"`, which ignores schema).
  - `data_validation/clients.py::get_ibis_table_schema`: pass `schema_name` to `client.get_schema(table_name, schema_name)`.
  - `data_validation/query_builder/random_row_builder.py`: add `"spanner_postgres"` to `SUPPORTS_SORT_BY_RANDOM` (standard `ORDER BY ibis.random() LIMIT N` path, compiling `ops.RandomScalar` to `gen_random_uuid()`).
  - `third_party/ibis/ibis_addon/operations.py`: import and wire `SpannerPostgresExprTranslator` operations.
  - `SpannerPostgresBackend.dvt_tuple_in_supported()`: return `True`.

---

## 3. Verified Spanner PostgreSQL SQL behaviours

Verified on 2026-12-10 via read-only queries against live `pso_data_validator_pg` and local Ibis 7.1.0 compilation:

### Timezone evaluation (native gRPC SQL defaults to `America/Los_Angeles`)
Spanner returns `TIMESTAMPTZ` values in UTC over gRPC, but SQL expressions evaluate in `America/Los_Angeles`. `AT TIME ZONE`, `timezone()`, and `SHOW`/`SET TIMEZONE` all return `501 not supported`:
- `to_char(TIMESTAMPTZ '1970-01-01 00:00:01+00:00', 'YYYY-MM-DD HH24:MI:SS')` returns `'1969-12-31 16:00:01'` (and `0001-01-01` wraps to `'0001-12-31 16:07:02'`).
- `CAST(DATE '1970-01-02' AS timestamptz)` returns `1970-01-02 08:00:00+00:00`, shifting `EXTRACT(EPOCH FROM date_trunc('second', DATE '1970-01-02'))` to `115200` instead of `86400`.
- `CAST(TIMESTAMPTZ '1970-01-02 01:00:00+00:00' AS date)` returns `1970-01-01`.
- Pure-SQL UTC expressions in §4 (`spanner.date(arg, 'UTC')`, `(arg - DATE '1970-01-01') * 86400`, `CAST(CAST(arg AS text) || ' 00:00:00+00:00' AS timestamptz)`, and `EXTRACT(EPOCH FROM ...)` arithmetic) were verified exact across `0001-01-01` to `9999-12-31`.

### Bytea, hex, and SHA-256
- `encode(bytea, text)`, `decode(text, text)`, `to_hex(bigint)` return `501 not supported`; `to_hex(bytea)`, `spanner.to_hex(bytea)`, and `get_byte(bytea, bigint)` do not exist. None of the 49 `spanner.*` functions in `pg_catalog.pg_proc` encode or decode hex.
- `CAST(bytea AS text)` decodes UTF-8 rather than formatting `\x` hex, failing with `400 Invalid cast of bytes to UTF8 string` on arbitrary binary data (`sha256(...)`, `\xdeadbeef`).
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
- Tuple `IN` (`(k1, k2) IN ((...), (...))`) is supported.
- `ROW_NUMBER() OVER (...)` returns `501 Statements with WINDOW clauses are not supported`, so Spanner PG is target-only for `generate-table-partitions`.
- Custom queries: `WITH` inside subqueries (`SELECT * FROM (WITH ...) AS t0`) and `VALUES` in `FROM` return `501 not supported`.
- Metadata: `information_schema.index_columns` exposes `index_type` directly (no join to `indexes` needed); `information_schema.tables` exposes `table_type` and `spanner_state`. Unquoted DDL identifiers fold to lowercase (`"pso_data_validator"."DVT_CORE_TYPES"` returns `42P01`, while unquoted `pso_data_validator.DVT_CORE_TYPES` resolves).

---

## 4. Compiler and registry deltas

Keep all SQLAlchemy logic isolated in `third_party/ibis/ibis_spanner_postgres/compiler.py` and `registry.py`. Each row below gets a SQL-text unit test in `tests/unit/ibis_addon/test_compiler_matrix.py` or `tests/unit/ibis_spanner_postgres/test_compiler.py`, which also serves as the acceptance suite for a future Ibis 9/10 sqlglot port:

| Operation / case | Spanner PG SQL output | Reason |
|---|---|---|
| `ops.StringJoin` | `array_to_string(ARRAY[e1, e2, ...], sep)` | `concat_ws` 501; `concat` 100-arg cap; 400-term `||` exceeds stack depth. |
| `ops.HashBytes` (`sha256`) | `sha256(CAST(arg AS bytea))` (+ client-side hex in `to_pyarrow_batches`) | No SQL hex or `convert_to`; `CAST(text AS bytea)` is UTF-8. |
| `ops.Count` (`decimal`, `json`) | `count(CAST(arg AS text))` | `count(numeric)` and `count(jsonb)` return 501. |
| `ops.StandardDev` (`sample`) | `CASE WHEN count(CAST(x AS text)) > 1 THEN sqrt(CAST(GREATEST((sum(x::numeric * x::numeric) - sum(x::numeric)*sum(x::numeric)/count(CAST(x AS text))) / (count(CAST(x AS text)) - 1), 0) AS double precision)) ELSE NULL END` | All `stddev*`/`var*` aggregates return 501; `numeric` intermediates avoid cancellation; `CASE` preserves `NULL` for n<=1. |
| `ops.Cast` (`date -> timestamp`) | `CAST(CAST(arg AS text) || ' 00:00:00+00:00' AS timestamptz)` | Bare `CAST(date AS timestamptz)` uses `America/Los_Angeles`. |
| `ops.Cast` (`timestamp -> date`) | `spanner.date(arg, 'UTC')` | Bare `CAST(timestamptz AS date)` uses `America/Los_Angeles`. |
| `ops.Cast` (`* -> timestamp`) | `CAST(arg AS timestamptz)` (no-op if already `timestamp`; reject non-UTC tz) | Spanner PG has no `timestamp without time zone`. |
| `ops.Cast` (`decimal -> string`) | `CASE WHEN strpos(CAST(x AS text), '.') > 0 THEN rtrim(rtrim(CAST(x AS text), '0'), '.') ELSE CAST(x AS text) END` | `trim_scale` 501; `CAST(numeric AS text)` retains trailing fractional zeros. |
| `ops.ExtractEpochSeconds` | `date`: `(arg - DATE '1970-01-01') * 86400`; `timestamp`: `CAST(EXTRACT(EPOCH FROM date_trunc('second', arg)) AS bigint)` | `date_trunc('second', date)` shifts by `America/Los_Angeles`; date subtraction is UTC-exact across `0001`–`9999`. |
| `ops.Strftime` | `date` (`%Y-%m-%d`): `to_char(arg, 'YYYY-MM-DD')`; `timestamp` (`%Y-%m-%d %H:%M:%S`): `CAST(spanner.date(arg, 'UTC') AS text)` + UTC `HH:MM:SS` from `EXTRACT(EPOCH FROM arg)` | `to_char(timestamptz, ...)` uses `America/Los_Angeles` and `AT TIME ZONE` returns 501. |
| `ops.TableColumn` | Omit `AT TIME ZONE` clause on `timestamptz` columns | `timezone(text, timestamptz)` returns 501. |
| `ops.RandomScalar` | `gen_random_uuid()` | `random()` 501; `gen_random_uuid()` works in `ORDER BY ... LIMIT N` on tables and subqueries. |
| `ops.RStrip` | `rtrim(arg, ' \t\n\r\x0b\x0c')` | Consistent whitespace stripping across engines. |
| `RawSQL`, `BinaryLength`, `PaddedCharLength` | `sa.literal_column(f"({sql})")`, `length(arg)`, `char_length(arg)` | Standard DVT addon operations (no padded `CHAR` type in Spanner PG). |

---

## 5. Implementation phases

```mermaid
flowchart LR
  P1["Phase 1: Foundation<br/>Shared native Spanner helpers<br/>Annotation-aware datatypes<br/>PG_NUMERIC Arrow fetch"]
  P2["Phase 2: Compiler & Backend<br/>SpannerPostgresCompiler + registry<br/>SQL-text unit tests<br/>SpannerPostgresBackend + routing<br/>DVT client.name plumbing"]
  P3["Phase 3: Schema, Metadata & Column<br/>PG test DDL/DML in test DB<br/>test_spanner_pg.py: connections, query,<br/>find-tables, schema, custom-query, column"]
  P4["Phase 4: Rows, Partitions & Docs<br/>Row validation parity (concat, comp-fields,<br/>hash, random rows, composite PK, UUID, wide)<br/>Target-only partitions<br/>docs/connections.md & limitations.md"]
  P1 --> P2 --> P3 --> P4
```

| # | Phase | Scope | Exit criteria |
|---|---|---|---|
| **1** | Shared native helpers & `PG_NUMERIC` Arrow fetch | Extract shared native Spanner client/snapshot/metadata/`to_pyarrow` helpers from `ibis_cloud_spanner`, reuse `self.database_name` everywhere, and replace Admin API `Table.schema` calls with `SELECT * FROM ... LIMIT 0`. Add `TypeAnnotationCode.PG_NUMERIC` support to `datatypes.py` (`dt.Decimal()`, including arrays) and `to_pyarrow.py` (per-chunk decimal inference + `_unify_record_batches`). | `tests/unit/ibis_spanner/*` and `tests/system/data_sources/test_spanner.py` pass with no behaviour change for GoogleSQL. New unit tests cover `PG_NUMERIC` (scale >9, precision >38, multi-chunk unification, all-NULL, `ARRAY<PG_NUMERIC>`), `PG_JSONB`, and `PG_OID`. |
| **2** | Compiler, `SpannerPostgresBackend` & dialect routing | Add `third_party/ibis/ibis_spanner_postgres/` with compile-only `SpannerPostgresCompiler` (returning bound SQL strings), all §4 registry deltas, PG `information_schema` metadata (`list_databases`, `list_tables`, `dvt_list_tables`, `get_schema`, `list_primary_key_columns`), client-side `HashBytes` hex in `to_pyarrow_batches()`, and `dvt_tuple_in_supported() -> True`. Route `spanner_connect()` on `SPANNER_DIALECT_QUERY`. Update `clients.py`, `random_row_builder.py`, and `operations.py`. | One SQL-text unit test per delta in §4 (including `test_compiler_matrix.py`), routing unit tests in `test_init.py` (replacing the old `POSTGRESQL -> error` test), `clients.py` unit tests, and `HashBytes` client-side hex unit tests all pass under `pytest tests/unit`. |
| **3** | Test DB DDL/DML + Schema, Metadata, Custom-Query & Column tests | Add PG DDL/DML mirroring `ibis_cloud_spanner/tests/` (plus `dvt_core_types_vw` and `dvt_spg_types`) to `pso_data_validator_pg`. Create `tests/system/data_sources/test_spanner_pg.py` covering `connections add/test`, `query`, `find-tables` (tables + views, named schemas), schema validation (`NOT NULL`, reserved words, bools, `--allow-list` for `decimal`), custom-query column validation, and column validation (`count`, `sum`, `min`, `max`, `avg`, `std`, `DATE`/`TIMESTAMP`, `UUID`, large decimals, tricky dates, pangrams). | All Phase 3 tests pass via `nox -s integration_spanner_pg` against `pso_data_validator_pg` (including cross-engine tests against BigQuery). |
| **4** | Row validation parity, partitions & user docs | Add row validation tests to `test_spanner_pg.py`: `--concat`, `--comparison-fields`, `--hash` (Spanner PG and BigQuery), auto-PKs, `--use-random-row`, composite and high-volume composite PKs, `UUID`, large decimals, tricky dates/strings, pangrams, `dvt_many_cols` (400 cols), custom-query row, and `--dry-run`. Verify `generate-table-partitions` with Spanner PG as target. Update `docs/connections.md` and `docs/limitations.md`. | `test_spanner_pg.py` matches `test_spanner.py` parity (with documented §6 exceptions). `black`, `flake8`, and `pytest tests/unit` pass. |

---

## 6. Known limitations to document

Update `docs/connections.md` (existing `Spanner` connection supports both GoogleSQL and PostgreSQL dialects via auto-detection) and `docs/limitations.md`:

- **`bytea` in `--concat` / `--hash` and binary primary keys:** Spanner PG has no SQL hex encoding function (`encode`, `to_hex`). Row `--hash` over non-binary columns works via client-side hex, and `--comparison-fields` compares `bytea` directly, but `bytea` columns inside `--concat`/`--hash` and binary PKs in random-row sampling are unsupported.
- **`PG_NUMERIC` Arrow limits:** `NaN` values and decimals exceeding 76 total digits (`pa.decimal256`) cannot be represented as Arrow decimals.
- **No `ROW_NUMBER()` window function:** Like GoogleSQL Spanner, Spanner PG cannot be the source table in `generate-table-partitions` (use it as the target instead).
- **Custom-query SQL restrictions:** Spanner PG rejects `WITH` inside subqueries and `VALUES` in `FROM`, so custom queries using top-level CTEs or `VALUES` cannot be wrapped as subqueries by DVT.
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
