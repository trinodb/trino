# Data type mapping

The JDBC type code and name are what driver 3.5.0 reports (`DatabricksTypeUtil` in its source).
All rows are covered by `TestDatabricksClient`. No row has been verified with real data.

| Databricks | JDBC code, name | Trino | Predicate pushdown | Note |
| --- | --- | --- | --- | --- |
| `BOOLEAN` | `BOOLEAN` | `boolean` | Yes | |
| `TINYINT` | `TINYINT` | `tinyint` | Yes | |
| `SMALLINT` | `SMALLINT` | `smallint` | Yes | |
| `INT` | `INTEGER` | `integer` | Yes | |
| `BIGINT` | `BIGINT` | `bigint` | Yes | |
| `FLOAT` | `FLOAT` | `real` | Yes | 4 bytes in Databricks |
| `DOUBLE` | `DOUBLE` | `double` | Yes | |
| `DECIMAL(p,s)` | `DECIMAL` | `decimal(p,s)` | Yes | Maximum precision is 38 on both sides |
| `STRING`, `VARCHAR(n)` | `VARCHAR`, `STRING` | `varchar` | Yes | Unbounded: the size the driver reports is not a limit |
| `BINARY` | `BINARY` | `varbinary` | No | Base JDBC does not push down binary filters |
| `DATE` | `DATE` | `date` | Yes | |
| `TIMESTAMP` | `TIMESTAMP`, `TIMESTAMP` | `timestamp(6) with time zone` | Yes | A point in time; returned in UTC |
| `TIMESTAMP_NTZ` | `TIMESTAMP`, `TIMESTAMP_NTZ` | `timestamp(6)` | Yes | Wall-clock time |
| `ARRAY` | `ARRAY` | `varchar` | No | Text as returned by the warehouse |
| `MAP` | `VARCHAR`, `MAP` | `varchar` | No | Text as returned by the warehouse |
| `STRUCT` | `STRUCT` | `varchar` | No | Text as returned by the warehouse |
| `VARIANT` | `OTHER`, `VARIANT` | `varchar` | No | Text as returned by the warehouse |
| `INTERVAL` | `VARCHAR`, `INTERVAL` | `varchar` | No | |
| `CHAR(n)` | `CHAR` | `varchar` | No | Padded value as returned |
| `GEOGRAPHY`, `GEOMETRY`, `VOID`, `TIME` | `OTHER`, `TIME` | Hidden | | Shown as text with `unsupported-type-handling=CONVERT_TO_VARCHAR` |

## Rules

- No value is truncated: strings are unbounded, and decimals keep their precision and scale.
- A type without a mapping never fails a query: its column is hidden, or shown as text.
- Nullability is not reported per column by Trino JDBC connectors; all columns are nullable.
- Time zones: `TIMESTAMP` values are read as offset date-times and compared as points in time, so neither the JVM zone nor the warehouse session zone matters. This rests on the driver's `getObject(..., OffsetDateTime.class)` and needs live confirmation.
- Filter values for `DATE`, `TIMESTAMP` and `TIMESTAMP_NTZ` are sent as text with a cast, for the same reason.
