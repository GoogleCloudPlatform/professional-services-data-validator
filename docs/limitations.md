# Data Validation Tool Restrictions and Limitations

## General


- When comparing aggregates (sum, min, max), if the user does not specify a percentage threshold and the comparison can be exact (e.g. int vs int or decimal), we assume the user means exact comparison. So, if one engine returns DECIMAL 9000000700 and another engine returns INT 9000000699, the values are not the same, the valiation is marked FAIL. If one of the engines returns a float value and the percentage differences is less than the threshold [0.000006](../data_validation/consts.py#L185) (e.g. DECIMAL 9000000700 and FLOAT 9000000699.0), the validation is marked SUCCESS.
- The aggregate standard deviation is a special case as there are different ways to calculate this aggregate. If the standard deviations are less than [0.0001](../data_validation/consts.py#L188) different, they will be considered the same and the validation will be successful.
- Floating-point data types, e.g. Float and Double, are inexact by nature. Validations that involve conversion of floating-point data to string, e.g. `--hash` and `--concat`, can be problematic.
- Row validations using `--comparison-fields` require at least one comparison column that is not a primary key. When all table columns are used as primary keys, you must use `--concat` or `--hash` to validate the rows.
- Random row sampling uses IN lists to ensure the same data is pulled from the source and target systems. Higher random sample batch sizes increase the overhead on the query parser/planner for these systems. It is recommended to keep sample sizes below 10,000 rows.
- Random row sampling on composite primary keys adds additional challenges. For systems that DO NOT support tuple in lists (for example `(key, key2) IN ((val1, val2), (val3, val4))`) DVT falls back to an ORs-of-ANDs strategy which has higher resource requirements on query parsers/planners. It is recommended to keep sample sizes below 1,000 rows.
- Custom calculated fields only support a defined list of Ibis expressions; see [Custom Calculated Fields](../README.md#custom-calculated-fields). Not every supported expression is available on every SQL engine; for example, `TimeValue.truncate` works on BigQuery but not on PostgreSQL.

## BigQuery

- BigQuery does not have a 32 bit floating-point data type. Validations of systems containing 32 bit floats (e.g. Oracle BINARY_FLOAT) will likely be problematic when compared to FLOAT64.

## Db2 LUW

- Db2 LUW BLOB datatype is excluded from row validation due to incompatibility with concatenation/hashing functions.
- Db2 LUW XML data type is not compatible with the LENGTH function and is excluded from any column validations other than `--count`.
- Db2 LUW custom query validations require the creation of temporary views in the database to resolve additional data type information.
  This requires CREATE VIEW privileges for the connected user. Without it some data types will not be resolved correctly, for
  example CHARACTER will be interpreted as VARCHAR.

## Db2 z/OS

- Db2 z/OS XML data type is not compatible with aggregation functions or LENGTH function and is excluded from all column validations.
- Db2 z/OS custom query validations require the creation of temporary views in the database to resolve additional data type information.
  This requires CREATE VIEW privileges for the connected user. Without it some data types will not be resolved correctly, for
  example CHARACTER will be interpreted as VARCHAR.
- Db2 Z/OS ROWID data type is not supported.

## Oracle

- Requires the `oracledb` package to be installed as an extra dependency.
- Tables with lower case/mixed case identifiers are not currently supported. See [issue-1773](https://github.com/GoogleCloudPlatform/professional-services-data-validator/issues/1773) for details.
- Random row validation does not work with GUID/UUID primary keys. See [issue-1366](https://github.com/GoogleCloudPlatform/professional-services-data-validator/issues/1366) for details.
- Oracle LONG and LONG RAW data types are not supported.
- Oracle BLOB, CLOB, and NCLOB data types are not supported for row validation (except when used as part of a custom query).

## Snowflake

- Requires the `snowflake-sqlalchemy` package to be installed as an extra dependency.

## Spanner

- Spanner does not support the `ROW_NUMBER()` window function. At the current time this prevents Spanner from being the source table in a `generate-table-partitions` command. A simple workaround is to flip the source and target connections. See [issue-1059](https://github.com/GoogleCloudPlatform/professional-services-data-validator/issues/1059) for details.
- Spanner `TIMESTAMP` values have nanosecond precision but DVT compares them with microsecond precision, digits below a microsecond are ignored.

### Spanner PostgreSQL dialect

- Spanner PostgreSQL has no SQL function to convert binary values to or from hex. Binary (`bytea`) primary keys and binary columns in `--hash` or `--concat` are not supported. Binary columns can be compared with `--comparison-fields`.
- `NUMERIC` values that are `NaN`, or need more than 76 digits, cannot be represented and fail with an error naming the column.
- `NUMERIC` columns have no precision or scale, so schema validation against a `decimal(p,s)` column needs an `--allow-list` entry, for example `--allow-list=decimal:decimal(38,9)`.
- Random row sampling (`--use-random-row`) on a composite primary key fails above 50 rows, which includes the default batch size. Use `--random-row-batch-size=50` to avoid this. Spanner PostgreSQL rejects more than 50 key tuples in one IN list, and more than 1000 functions in one query.
- `--bit_xor` is not supported because Spanner PostgreSQL has no `bit_xor` function.
- Timestamps without a UTC offset in `--filters` and custom queries are interpreted by Spanner PostgreSQL as America/Los_Angeles time. Include an offset, for example `created_at >= '2024-01-01 00:00:00+00'`.
- Custom queries are wrapped in a subquery, and Spanner PostgreSQL rejects `WITH` and `VALUES` inside a subquery. Custom queries using a `WITH` clause or `VALUES` list are not supported.

## SQL Server

- Requires the `pyodbc` package to be installed as an extra dependency plus an OS level ODBC driver manager and client.
- SQL Server does not have a function to "right trim" all whitespace, only spaces, therefore any validations relying on removal of trailing white space may encounter issues.
- The `text` and `ntext` data types are incompatible with the `len()` therefore the `datalength()` function ius used in it's place which will give different results for multibyte characters.
- The `image` data type is not currently supported, these columns are skipped when validated. See [issue-1578](https://github.com/GoogleCloudPlatform/professional-services-data-validator/issues/1578) for details.
- SQL Server's `AVG()` function can overflow and return an arithmetic overflow error when calculating the average of a max-precision decimal column (e.g. `decimal(38)`). If you encounter this, exclude the column(s) from the list of columns passed to the `--avg` option.
- SQL Server has a limit of 2,100 query parameters, which affects `--use-random-row` validation. When SQL Server is used as either the source or target, the tool automatically caps `--random-row-batch-size` (to `2000 // number_of_primary_keys`, with a minimum of 1) to ensure the total number of bound parameters stays within the limit. The effective batch size is logged, used during query execution, and reflected in the validation results.

## Sybase ASE

- Requires the `sqlalchemy_sybase` package to be installed as an extra dependency plus an OS level ODBC driver manager and client. Due to [Issue 1914](https://github.com/GoogleCloudPlatform/professional-services-data-validator/issues/1914), you may have to use a pyodbc version less than 5.4
- Sybase ASE does not have a SHA-256 hash function, therefore row validations much use `--comparison-fields` or `--concat` only.
- Sybase ASE does not have a function to "right trim" all whitespace, only spaces, therefore any validations relying on removal of trailing white space may encounter issues.
- The `text` data type is not currently supported because many Sybase ASE SQL functions do not support the data type.
- Sybase ASE does not include window functions. At the current time this prevents Sybase ASE from being the source table in a `generate-table-partitions` command. A simple workaround is to flip the source and target connections.
- We have only tested against Sybase ASE. DVT Sybase support does not include other Sybase flavours.

## Teradata

- Requires the `teradatasql` package to be installed as an extra dependency.
- Teradata does not have a native SHA-256 hash function but a third party UDF can be [installed](https://github.com/GoogleCloudPlatform/professional-services-data-validator/blob/develop/docs/installation.md#teradata).
