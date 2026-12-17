-- Copyright 2026 Google LLC
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Integration test tables for Spanner databases using the PostgreSQL dialect.
--
-- Tables and data mirror the GoogleSQL Spanner test database so test_spanner_pg.py can
-- run the same validations as test_spanner.py. Timestamp literals carry an explicit
-- +00:00 offset because Spanner PostgreSQL parses offset-less literals in
-- America/Los_Angeles.
--
-- Each table's CREATE statement is followed by its INSERT statement. Spanner runs DDL
-- and DML through different APIs, so apply the file in two passes: the CREATE
-- statements as a DDL batch, then the INSERT statements as DML.
-- Spanner does not support COMMENT ON, so table descriptions are SQL comments.

CREATE SCHEMA pso_data_validator;

CREATE TABLE pso_data_validator.array_table (
  id          bigint NOT NULL
, string_col  varchar[]
, int_col     bigint[]
, PRIMARY KEY (id)
);
INSERT INTO pso_data_validator.array_table (string_col, int_col, id) VALUES
(ARRAY['Peter', 'David'], ARRAY[11, 12], 1),
(ARRAY['Raj', 'Dev', 'Neil'], ARRAY[1, 2, 3], 2);

CREATE TABLE pso_data_validator.dvt_binary (
  binary_id   bytea NOT NULL
, int_id      bigint NOT NULL
, other_data  varchar(100)
, PRIMARY KEY (binary_id)
);
INSERT INTO pso_data_validator.dvt_binary (binary_id, int_id, other_data) VALUES
('\x4456542d6b65792d31'::bytea, 1, 'Row 1'),
('\x4456542d6b65792d32'::bytea, 2, 'Row 2'),
('\x4456542d6b65792d33'::bytea, 3, 'Row 3'),
('\x4456542d6b65792d34'::bytea, 4, 'Row 4'),
('\x4456542d6b65792d35'::bytea, 5, 'Row 5');

CREATE TABLE pso_data_validator.dvt_bool (
  id            bigint NOT NULL
, col_bool_dec  boolean
, col_bool_int  boolean
, col_bool_ch1  boolean
, col_bool_chy  boolean
, PRIMARY KEY (id)
);
INSERT INTO pso_data_validator.dvt_bool (id, col_bool_dec, col_bool_int, col_bool_ch1, col_bool_chy) VALUES
(1, true, true, true, true),
(2, false, false, false, false);

CREATE TABLE pso_data_validator.dvt_composite_pk (
  key1  bigint NOT NULL
, key2  varchar(10) NOT NULL
, key3  varchar(2) NOT NULL
, val   varchar(50)
, PRIMARY KEY (key1, key2, key3)
);
INSERT INTO pso_data_validator.dvt_composite_pk (key1, key2, key3, val) VALUES
(1, 'A', 'X', 'val1'),
(1, 'A', 'Y', 'val2'),
(1, 'B', 'X', 'val3'),
(2, 'A', 'X', 'val4'),
(2, 'B', 'Y', 'val5'),
(2, 'B', 'Z', 'val6'),
(3, 'C', 'X', 'val7'),
(3, 'C', 'Y', 'val8'),
(4, 'D', 'W', 'val9'),
(4, 'D', 'Z', 'val10');

CREATE TABLE pso_data_validator.dvt_core_types (
  id              bigint NOT NULL
, col_int8        bigint
, col_int16       bigint
, col_int32       bigint
, col_int64       bigint
, col_dec_20      numeric
, col_dec_38      numeric
, col_dec_10_2    numeric
, col_float32     real
, col_float64     double precision
, col_varchar_30  varchar(30)
, col_char_2      varchar(2)
, col_string      varchar
, col_date        date
, col_datetime    timestamptz
, col_tstz        timestamptz
, PRIMARY KEY (id)
);
INSERT INTO pso_data_validator.dvt_core_types (id, col_int8, col_int16, col_int32, col_int64, col_dec_20, col_dec_38, col_dec_10_2, col_float32, col_float64, col_varchar_30, col_char_2, col_string, col_date, col_datetime, col_tstz) VALUES
(1, 1, 1, 1, 1, 12345678901234567890, 1234567890123456789012345, 123.11, 123456.1, 12345678.1, 'Hello DVT', 'A ', 'Hello DVT', DATE '1970-01-01', TIMESTAMPTZ '1970-01-01 08:00:01+00:00', TIMESTAMPTZ '1970-01-01 01:00:01+00:00'),
(2, 2, 2, 2, 2, 12345678901234567890, 1234567890123456789012345, 123.22, 123456.2, 12345678.2, 'Hello DVT', 'B ', 'Hello DVT', DATE '1970-01-02', TIMESTAMPTZ '1970-01-02 08:00:02+00:00', TIMESTAMPTZ '1970-01-02 02:00:02+00:00'),
(3, 3, 3, 3, 3, 12345678901234567890, 1234567890123456789012345, 123.3, 123456.3, 12345678.3, 'Hello DVT', 'C ', 'Hello DVT', DATE '1970-01-03', TIMESTAMPTZ '1970-01-03 08:00:03+00:00', TIMESTAMPTZ '1970-01-03 03:00:03+00:00');

CREATE VIEW pso_data_validator.dvt_core_types_vw SQL SECURITY INVOKER AS
SELECT t.id, t.col_int8, t.col_int16, t.col_int32, t.col_int64
,      t.col_dec_20, t.col_dec_38, t.col_dec_10_2, t.col_float32
,      t.col_float64, t.col_varchar_30, t.col_char_2, t.col_string
,      t.col_date, t.col_datetime, t.col_tstz
FROM pso_data_validator.dvt_core_types AS t;

CREATE TABLE pso_data_validator.dvt_datetime_id (
  id          timestamptz NOT NULL
, other_data  varchar
, PRIMARY KEY (id)
);
INSERT INTO pso_data_validator.dvt_datetime_id (id, other_data) VALUES
(TIMESTAMPTZ '2020-01-01 12:00:00+00:00', 'Row 1'),
(TIMESTAMPTZ '2020-02-01 12:00:00+00:00', 'Row 2'),
(TIMESTAMPTZ '2020-03-01 12:00:00+00:00', 'Row 3'),
(TIMESTAMPTZ '2020-04-01 12:00:00+00:00', 'Row 4'),
(TIMESTAMPTZ '2020-05-01 12:00:00+00:00', 'Row 5');

CREATE TABLE pso_data_validator.dvt_decimals (
  id            bigint NOT NULL
, col_dec_16_8  numeric
, PRIMARY KEY (id)
);
INSERT INTO pso_data_validator.dvt_decimals (id, col_dec_16_8) VALUES
(1, NULL),
(2, 0),
(3, 1),
(4, -1),
(5, 0.1),
(6, -0.1),
(7, 0.01),
(8, -0.01),
(9, 0.00000001),
(10, -0.00000001),
(11, 0.00010001),
(12, -0.00010001),
(13, 123.01),
(14, -123.01),
(15, 12345678.12345678),
(16, -12345678.12345678),
(17, 99999999.99999999),
(18, -99999999.99999999);

-- Spanner does not allow numeric primary key columns, tests join on col_data.
CREATE TABLE pso_data_validator.dvt_large_decimals (
  id                 numeric NOT NULL
, col_data           varchar(10) NOT NULL
, col_dec_18         numeric
, col_dec_38_9       numeric
, col_dec_18_fail    numeric
, col_dec_18_1_fail  numeric
, PRIMARY KEY (col_data)
);
INSERT INTO pso_data_validator.dvt_large_decimals (id, col_data, col_dec_18, col_dec_38_9, col_dec_18_fail, col_dec_18_1_fail) VALUES
(12345678901234567890123456789, 'Row 1', 987654321012345678, 12345678901234567890123456789.123456789, 987654321012345678, 12345678901234567.1),
(22345678901234567890123456789, 'Row 2', 987654321012345678, 12345678901234567890123456789.123456789, 987654321012345678, 12345678901234567.1),
(32345678901234567890123456789, 'Row 3', 987654321012345678, 12345678901234567890123456789.123456789, 987654321012345678, 12345678901234567.1),
(42345678901234567890123456789, 'Row 4', 987654321012345678, 12345678901234567890123456789.123456789, 987654321012345678, 12345678901234567.1),
(52345678901234567890123456789, 'Row 5', 987654321012345678, 12345678901234567890123456789.123456789, 987654321012345678, 12345678901234567.1);

CREATE TABLE pso_data_validator.dvt_many_cols (
  id bigint NOT NULL
, col_001 varchar(10)
, col_002 varchar(10)
, col_003 varchar(10)
, col_004 varchar(10)
, col_005 varchar(10)
, col_006 varchar(10)
, col_007 varchar(10)
, col_008 varchar(10)
, col_009 varchar(10)
, col_010 varchar(10)
, col_011 bigint
, col_012 bigint
, col_013 bigint
, col_014 bigint
, col_015 bigint
, col_016 bigint
, col_017 bigint
, col_018 bigint
, col_019 bigint
, col_020 bigint
, col_021 varchar(10)
, col_022 varchar(10)
, col_023 varchar(10)
, col_024 varchar(10)
, col_025 varchar(10)
, col_026 varchar(10)
, col_027 varchar(10)
, col_028 varchar(10)
, col_029 varchar(10)
, col_030 varchar(10)
, col_031 bigint
, col_032 bigint
, col_033 bigint
, col_034 bigint
, col_035 bigint
, col_036 bigint
, col_037 bigint
, col_038 bigint
, col_039 bigint
, col_040 bigint
, col_041 varchar(10)
, col_042 varchar(10)
, col_043 varchar(10)
, col_044 varchar(10)
, col_045 varchar(10)
, col_046 varchar(10)
, col_047 varchar(10)
, col_048 varchar(10)
, col_049 varchar(10)
, col_050 varchar(10)
, col_051 bigint
, col_052 bigint
, col_053 bigint
, col_054 bigint
, col_055 bigint
, col_056 bigint
, col_057 bigint
, col_058 bigint
, col_059 bigint
, col_060 bigint
, col_061 varchar(10)
, col_062 varchar(10)
, col_063 varchar(10)
, col_064 varchar(10)
, col_065 varchar(10)
, col_066 varchar(10)
, col_067 varchar(10)
, col_068 varchar(10)
, col_069 varchar(10)
, col_070 varchar(10)
, col_071 bigint
, col_072 bigint
, col_073 bigint
, col_074 bigint
, col_075 bigint
, col_076 bigint
, col_077 bigint
, col_078 bigint
, col_079 bigint
, col_080 bigint
, col_081 varchar(10)
, col_082 varchar(10)
, col_083 varchar(10)
, col_084 varchar(10)
, col_085 varchar(10)
, col_086 varchar(10)
, col_087 varchar(10)
, col_088 varchar(10)
, col_089 varchar(10)
, col_090 varchar(10)
, col_091 bigint
, col_092 bigint
, col_093 bigint
, col_094 bigint
, col_095 bigint
, col_096 bigint
, col_097 bigint
, col_098 bigint
, col_099 bigint
, col_100 bigint
, col_101 varchar(10)
, col_102 varchar(10)
, col_103 varchar(10)
, col_104 varchar(10)
, col_105 varchar(10)
, col_106 varchar(10)
, col_107 varchar(10)
, col_108 varchar(10)
, col_109 varchar(10)
, col_110 varchar(10)
, col_111 bigint
, col_112 bigint
, col_113 bigint
, col_114 bigint
, col_115 bigint
, col_116 bigint
, col_117 bigint
, col_118 bigint
, col_119 bigint
, col_120 bigint
, col_121 varchar(10)
, col_122 varchar(10)
, col_123 varchar(10)
, col_124 varchar(10)
, col_125 varchar(10)
, col_126 varchar(10)
, col_127 varchar(10)
, col_128 varchar(10)
, col_129 varchar(10)
, col_130 varchar(10)
, col_131 bigint
, col_132 bigint
, col_133 bigint
, col_134 bigint
, col_135 bigint
, col_136 bigint
, col_137 bigint
, col_138 bigint
, col_139 bigint
, col_140 bigint
, col_141 varchar(10)
, col_142 varchar(10)
, col_143 varchar(10)
, col_144 varchar(10)
, col_145 varchar(10)
, col_146 varchar(10)
, col_147 varchar(10)
, col_148 varchar(10)
, col_149 varchar(10)
, col_150 varchar(10)
, col_151 bigint
, col_152 bigint
, col_153 bigint
, col_154 bigint
, col_155 bigint
, col_156 bigint
, col_157 bigint
, col_158 bigint
, col_159 bigint
, col_160 bigint
, col_161 varchar(10)
, col_162 varchar(10)
, col_163 varchar(10)
, col_164 varchar(10)
, col_165 varchar(10)
, col_166 varchar(10)
, col_167 varchar(10)
, col_168 varchar(10)
, col_169 varchar(10)
, col_170 varchar(10)
, col_171 bigint
, col_172 bigint
, col_173 bigint
, col_174 bigint
, col_175 bigint
, col_176 bigint
, col_177 bigint
, col_178 bigint
, col_179 bigint
, col_180 bigint
, col_181 varchar(10)
, col_182 varchar(10)
, col_183 varchar(10)
, col_184 varchar(10)
, col_185 varchar(10)
, col_186 varchar(10)
, col_187 varchar(10)
, col_188 varchar(10)
, col_189 varchar(10)
, col_190 varchar(10)
, col_191 bigint
, col_192 bigint
, col_193 bigint
, col_194 bigint
, col_195 bigint
, col_196 bigint
, col_197 bigint
, col_198 bigint
, col_199 bigint
, col_200 bigint
, col_201 varchar(10)
, col_202 varchar(10)
, col_203 varchar(10)
, col_204 varchar(10)
, col_205 varchar(10)
, col_206 varchar(10)
, col_207 varchar(10)
, col_208 varchar(10)
, col_209 varchar(10)
, col_210 varchar(10)
, col_211 bigint
, col_212 bigint
, col_213 bigint
, col_214 bigint
, col_215 bigint
, col_216 bigint
, col_217 bigint
, col_218 bigint
, col_219 bigint
, col_220 bigint
, col_221 varchar(10)
, col_222 varchar(10)
, col_223 varchar(10)
, col_224 varchar(10)
, col_225 varchar(10)
, col_226 varchar(10)
, col_227 varchar(10)
, col_228 varchar(10)
, col_229 varchar(10)
, col_230 varchar(10)
, col_231 bigint
, col_232 bigint
, col_233 bigint
, col_234 bigint
, col_235 bigint
, col_236 bigint
, col_237 bigint
, col_238 bigint
, col_239 bigint
, col_240 bigint
, col_241 varchar(10)
, col_242 varchar(10)
, col_243 varchar(10)
, col_244 varchar(10)
, col_245 varchar(10)
, col_246 varchar(10)
, col_247 varchar(10)
, col_248 varchar(10)
, col_249 varchar(10)
, col_250 varchar(10)
, col_251 bigint
, col_252 bigint
, col_253 bigint
, col_254 bigint
, col_255 bigint
, col_256 bigint
, col_257 bigint
, col_258 bigint
, col_259 bigint
, col_260 bigint
, col_261 varchar(10)
, col_262 varchar(10)
, col_263 varchar(10)
, col_264 varchar(10)
, col_265 varchar(10)
, col_266 varchar(10)
, col_267 varchar(10)
, col_268 varchar(10)
, col_269 varchar(10)
, col_270 varchar(10)
, col_271 bigint
, col_272 bigint
, col_273 bigint
, col_274 bigint
, col_275 bigint
, col_276 bigint
, col_277 bigint
, col_278 bigint
, col_279 bigint
, col_280 bigint
, col_281 varchar(10)
, col_282 varchar(10)
, col_283 varchar(10)
, col_284 varchar(10)
, col_285 varchar(10)
, col_286 varchar(10)
, col_287 varchar(10)
, col_288 varchar(10)
, col_289 varchar(10)
, col_290 varchar(10)
, col_291 bigint
, col_292 bigint
, col_293 bigint
, col_294 bigint
, col_295 bigint
, col_296 bigint
, col_297 bigint
, col_298 bigint
, col_299 bigint
, col_300 bigint
, col_301 varchar(10)
, col_302 varchar(10)
, col_303 varchar(10)
, col_304 varchar(10)
, col_305 varchar(10)
, col_306 varchar(10)
, col_307 varchar(10)
, col_308 varchar(10)
, col_309 varchar(10)
, col_310 varchar(10)
, col_311 bigint
, col_312 bigint
, col_313 bigint
, col_314 bigint
, col_315 bigint
, col_316 bigint
, col_317 bigint
, col_318 bigint
, col_319 bigint
, col_320 bigint
, col_321 varchar(10)
, col_322 varchar(10)
, col_323 varchar(10)
, col_324 varchar(10)
, col_325 varchar(10)
, col_326 varchar(10)
, col_327 varchar(10)
, col_328 varchar(10)
, col_329 varchar(10)
, col_330 varchar(10)
, col_331 bigint
, col_332 bigint
, col_333 bigint
, col_334 bigint
, col_335 bigint
, col_336 bigint
, col_337 bigint
, col_338 bigint
, col_339 bigint
, col_340 bigint
, col_341 varchar(10)
, col_342 varchar(10)
, col_343 varchar(10)
, col_344 varchar(10)
, col_345 varchar(10)
, col_346 varchar(10)
, col_347 varchar(10)
, col_348 varchar(10)
, col_349 varchar(10)
, col_350 varchar(10)
, col_351 bigint
, col_352 bigint
, col_353 bigint
, col_354 bigint
, col_355 bigint
, col_356 bigint
, col_357 bigint
, col_358 bigint
, col_359 bigint
, col_360 bigint
, col_361 varchar(10)
, col_362 varchar(10)
, col_363 varchar(10)
, col_364 varchar(10)
, col_365 varchar(10)
, col_366 varchar(10)
, col_367 varchar(10)
, col_368 varchar(10)
, col_369 varchar(10)
, col_370 varchar(10)
, col_371 bigint
, col_372 bigint
, col_373 bigint
, col_374 bigint
, col_375 bigint
, col_376 bigint
, col_377 bigint
, col_378 bigint
, col_379 bigint
, col_380 bigint
, col_381 varchar(10)
, col_382 varchar(10)
, col_383 varchar(10)
, col_384 varchar(10)
, col_385 varchar(10)
, col_386 varchar(10)
, col_387 varchar(10)
, col_388 varchar(10)
, col_389 varchar(10)
, col_390 varchar(10)
, col_391 bigint
, col_392 bigint
, col_393 bigint
, col_394 bigint
, col_395 bigint
, col_396 bigint
, col_397 bigint
, col_398 bigint
, col_399 bigint
, PRIMARY KEY (id)
);
INSERT INTO pso_data_validator.dvt_many_cols (id) VALUES (1);

-- Spanner requires a primary key, col_nn is used because it is already NOT NULL.
CREATE TABLE pso_data_validator.dvt_null_not_null (
  col_nn            timestamptz NOT NULL
, col_nullable      timestamptz
, col_src_nn_trg_n  timestamptz NOT NULL
, col_src_n_trg_nn  timestamptz
, PRIMARY KEY (col_nn)
);

CREATE TABLE pso_data_validator.dvt_pangrams (
  id        bigint NOT NULL
, lang      varchar(100)
, words     varchar(1000)
, words_en  varchar(1000)
, PRIMARY KEY (id)
);
INSERT INTO pso_data_validator.dvt_pangrams (id, lang, words, words_en) VALUES
(1, 'Hebrew', 'שפן אכל קצת גזר בטעם חסה, ודי', 'A bunny ate some lettuce-flavored carrots, and he had enough'),
(2, 'Polish', 'Pchnąć w tę łódź jeża lub ośm skrzyń fig', 'Push a hedgehog or eight crates of figs in this boat'),
(3, 'Russian', 'Съешь ещё этих мягких французских булок, да выпей же чаю', 'Eat more of these soft French loaves and drink a tea'),
(4, 'Swedish', 'Schweiz för lyxfjäder på qvist bakom ugn', 'Switzerland brings luxury feather on branch behind oven'),
(5, 'Turkish', 'Pijamalı hasta yağız şoföre çabucak güvendi', 'The sick person in pyjamas quickly trusted the swarthy driver');

CREATE TABLE pso_data_validator.dvt_reserved_word_columns (
  id        bigint NOT NULL
-- SQL tokens
, "select"  varchar
, "column"  varchar
, "from"    varchar
, "where"   varchar
-- Data types
, "date"    varchar
, "number"  varchar
, "string"  varchar
, PRIMARY KEY (id)
);
INSERT INTO pso_data_validator.dvt_reserved_word_columns (id) VALUES (1);

CREATE TABLE pso_data_validator.dvt_tricky_dates (
  id            bigint NOT NULL
, col_dt_low    date
, col_dt_epoch  date
, col_dt_high   date
, col_dt_4712   date
, col_ts_low    timestamptz
, col_ts_epoch  timestamptz
, col_ts_high   timestamptz
, col_ts_4712   timestamptz
, PRIMARY KEY (id)
);
INSERT INTO pso_data_validator.dvt_tricky_dates (id, col_dt_low, col_dt_epoch, col_dt_high, col_dt_4712, col_ts_low, col_ts_epoch, col_ts_high, col_ts_4712) VALUES
(1, DATE '1000-01-01', DATE '1970-01-01', DATE '9999-12-31', DATE '4712-12-31', TIMESTAMPTZ '1000-01-01 00:00:00+00:00', TIMESTAMPTZ '1970-01-01 00:00:00+00:00', TIMESTAMPTZ '9999-12-31 23:59:59+00:00', TIMESTAMPTZ '4712-12-31 23:23:59+00:00'),
(2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);

CREATE TABLE pso_data_validator.dvt_tricky_strings (
  id           bigint NOT NULL
, col_string   varchar(20)
, col_comment  varchar(40)
, PRIMARY KEY (id)
);
INSERT INTO pso_data_validator.dvt_tricky_strings (id, col_string, col_comment) VALUES
(1, E'str\nstr', 'Contains: new line'),
(2, E'str\n', 'Trailing: new line'),
(3, E'str\rstr', 'Contains: carriage return'),
(4, E'str\r', 'Trailing: carriage return'),
(5, E'str\tstr', 'Contains: tab'),
(6, E'str\t', 'Trailing: tab');

CREATE TABLE pso_data_validator.dvt_uuid_id (
  id        uuid NOT NULL
, col_uuid  uuid
, col_data  varchar(10)
, PRIMARY KEY (id)
);
INSERT INTO pso_data_validator.dvt_uuid_id (id, col_uuid, col_data) VALUES
('387bdc3b-2184-43b2-8ec2-3ac791c5b0f1'::uuid, '387bdc3b-2184-43b2-8ec2-3ac791c5b0f1'::uuid, 'A'),
('397bdc3b-2184-43b2-8ec2-3ac791c5b0f1'::uuid, '397bdc3b-2184-43b2-8ec2-3ac791c5b0f1'::uuid, 'B');

CREATE TABLE pso_data_validator.dvt_varchar_id (
  id          varchar(15) NOT NULL
, other_data  varchar(100)
, PRIMARY KEY (id)
);
INSERT INTO pso_data_validator.dvt_varchar_id (id, other_data) VALUES
('DVT-key-1', 'Row 1'),
('DVT-key-2', 'Row 2'),
('DVT-key-3', 'Row 3'),
('DVT-key-4 ', 'Row 4'),
('DVT-key-5', 'Row 5');

CREATE TABLE pso_data_validator.dvt_vol_composite_pk (
  key1  bigint NOT NULL
, key2  bigint NOT NULL
, key3  bigint NOT NULL
, val   bigint
, PRIMARY KEY (key1, key2, key3)
);
-- 10,000 rows: key1 = mod(x - 1, 10) + 1, key2 = mod((x - 1) / 10, 10) + 1, key3 = x.
-- Built from three series so no integer division is needed.
INSERT INTO pso_data_validator.dvt_vol_composite_pk (key1, key2, key3, val)
SELECT k1 + 1, k2 + 1, b * 100 + k2 * 10 + k1 + 1, (b * 100 + k2 * 10 + k1 + 1) * 10
FROM generate_series(0, 9) AS t1(k1)
CROSS JOIN generate_series(0, 9) AS t2(k2)
CROSS JOIN generate_series(0, 99) AS t3(b);

CREATE TABLE pso_data_validator.test_generate_partitions_v2 (
  course_id          varchar(24) NOT NULL
, quarter_id         bigint NOT NULL
, recd_timestamp     timestamptz NOT NULL
, registration_date  date NOT NULL
, approved           boolean NOT NULL
, grade              numeric
, PRIMARY KEY (course_id, quarter_id, recd_timestamp, registration_date, approved)
);
INSERT INTO pso_data_validator.test_generate_partitions_v2 (course_id, quarter_id, recd_timestamp, registration_date, approved, grade) VALUES
('ALG001', 1234, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '1969-07-20', false, 2.8),
('ALG001', 1234, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '1969-07-20', true, 3.5),
('ALG001', 5678, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '2023-08-23', false, 3.5),
('ALG001', 5678, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '2023-08-23', true, 2.1),
('ALG002', 1234, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '1969-07-20', false, 2.8),
('ALG002', 1234, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '1969-07-20', true, 3.5),
('ALG002', 5678, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '2023-08-23', false, 3.5),
('ALG002  t0.', 5678, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '2023-08-23', true, 2.1),
('ALG003', 1234, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '1969-07-20', false, 2.8),
('ALG003', 1234, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '1969-07-20', true, 3.5),
('ALG003', 5678, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '2023-08-23', false, 3.5),
('ALG003', 5678, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '2023-08-23', true, 2.1),
('ALG004', 1234, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '1969-07-20', false, 2.8),
('ALG004', 1234, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '1969-07-20', true, 3.5),
('ALG004', 5678, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '2023-08-23', false, 3.5),
('ALG004', 5678, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '2023-08-23', true, 2.1),
('St. Edward''''s', 1234, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '1969-07-20', false, 2.8),
('St. Edward''''s', 1234, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '1969-07-20', true, 3.5),
('St. Edward''''s', 5678, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '2023-08-23', false, 3.5),
('St. Edward''''s', 5678, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '2023-08-23', true, 2.1),
('St. John''''s', 1234, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '1969-07-20', false, 2.8),
('St. John''''s', 1234, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '1969-07-20', true, 3.5),
('St. John''''s', 5678, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '2023-08-23', false, 3.5),
('St. John''''s', 5678, TIMESTAMPTZ '2023-08-26 16:00:00+00:00', DATE '2023-08-23', true, 2.1),
('St. Jude''''s', 1234, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '1969-07-20', false, 2.8),
('St. Jude''''s', 1234, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '1969-07-20', true, 3.5),
('St. Jude''''s', 5678, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '2023-08-23', false, 3.5),
('St. Jude''''s', 5678, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '2023-08-23', true, 2.1),
('St. Paul''''s', 1234, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '1969-07-20', false, 2.8),
('St. Paul''''s', 1234, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '1969-07-20', true, 3.5),
('St. Paul''''s', 5678, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '2023-08-23', false, 3.5),
('St. Paul''''s', 5678, TIMESTAMPTZ '2023-08-27 15:00:00+00:00', DATE '2023-08-23', true, 2.1);
