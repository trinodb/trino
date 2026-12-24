# Pushdown support

Status column: **Stand-in** means verified by `TestDatabricksPushdown`, which runs the connector on an H2 database and
checks both the plan (the operation left Trino) and the result (equal to what Trino computes itself).
**Live** means verified on a SQL warehouse. Nothing is Live yet: no token was available.

| Operation | Implemented | Stand-in | Live |
| --- | --- | --- | --- |
| Projection (only the selected columns are requested) | Yes, base JDBC | Yes | No |
| Predicate: `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, `IS NULL` on numbers, strings, dates, timestamps | Yes | Yes | No |
| Expression: column-to-column comparisons, `AND`, `OR`, `NOT`, `IN`, `nullif`, `IS NOT DISTINCT FROM` | Yes | Yes | No |
| `LIMIT` | Yes | Yes | No |
| Top-N (`ORDER BY ... LIMIT`), with explicit null ordering | Yes | Yes | No |
| Aggregation: `count`, `count(DISTINCT)`, `min`, `max`, `sum`, `avg` | Yes | Yes | No |
| Aggregation: `stddev`, `variance`, `covar`, `corr` families | Yes | Yes | No |
| Join of two tables of the same catalog (inner, outer) | Yes, off by default | Yes | No |
| Row count statistics | Yes | No (H2 has no such command) | No |

## Stays in Trino

| Operation | Reason |
| --- | --- |
| `LIKE` | Databricks treats backslash as an escape character by default, Trino does not |
| Arithmetic, casts, `coalesce` and other functions in predicates | Integer division and overflow rules differ; not worth the risk without live checks |
| Computed projections | Not implemented |
| `regr_slope`, `regr_intercept` | Left out until verified live |
| Anything on `ARRAY`, `MAP`, `STRUCT`, `VARIANT`, `INTERVAL`, `CHAR` columns | Trino sees them as text, Databricks does not, so results would differ (tested) |
| Joins across catalogs | Different connections; Trino joins them |
| Joins, by default | `join-pushdown.enabled=false` is the base JDBC default, because a join that multiplies rows is cheaper to transfer unjoined. When enabled, every eligible join is pushed |

## Correctness notes

- Strings: pushed down on the assumption of the default `UTF8_BINARY` collation. Columns with another collation can give different results for comparisons, sorting and grouping.
- `ANSI_MODE=true` is set per connection so that overflow fails instead of wrapping.
- `NaN` in `FLOAT` and `DOUBLE`: Databricks treats `NaN` as equal to itself and larger than any number; Trino does not. Range filters on such columns can differ for `NaN` rows. This is the same in other JDBC connectors.

## How to verify live

1. `EXPLAIN SELECT ...` in the workbench: a pushed down operation is absent from the plan and the table scan shows the remote query.
2. Databricks **Query History** shows the SQL the warehouse received.
3. `./mvnw -pl plugin/trino-databricks test -Dtest=TestDatabricksConnectorTest` with `DATABRICKS_JDBC_URL` and `DATABRICKS_TOKEN` set.
4. `make validate CATALOG=databricks TABLE=<schema>.<table>` in `docker/cdata`.
