# Architecture

## What was reused

| Need | Reused from the repository | New code |
| --- | --- | --- |
| Plugin and connector life cycle | `JdbcPlugin`, `JdbcModule` of `trino-base-jdbc` | `DatabricksPlugin` (one constructor) |
| Connections, credentials, secrets | `DriverConnectionFactory`, `CredentialProvider`, `${ENV:...}` | Connection properties in `DatabricksClientModule` |
| Metadata listing | `BaseJdbcClient` on the driver's `DatabaseMetaData` | Only `getTableTypes` |
| Query generation, prepared statements, cancellation | `DefaultQueryBuilder`, `JdbcRecordCursor` | None |
| Pushdown | Expression and aggregate rewrite rules of base JDBC | The rule list, and the guard for columns read as text |
| Metadata cache, connection reuse per query, retries of opening a connection | Base JDBC modules | None |
| Read-only enforcement | `ReadOnlyAccessControl` of the plugin toolkit, as the CData connector does | One binding |
| SQL workbench | Unchanged: it lists catalogs, schemas, tables and columns with standard statements | None |

The module has four classes: `DatabricksPlugin`, `DatabricksClientModule`, `DatabricksConfig`, `DatabricksClient`.
A connection factory class and a query builder class were proposed but are not needed: the base classes do the job.

## Flow of a query

```mermaid
flowchart LR
    W[SQL workbench or client] --> C[Trino coordinator]
    C -->|plan, pushdown| D[DatabricksClient]
    D -->|JDBC| J[Databricks JDBC driver 3.5.0]
    J -->|HTTPS 443| S[SQL warehouse]
    S --> U[Unity Catalog tables]
    S -->|Arrow, Cloud Fetch links| J
    J -->|large results| O[Cloud storage, presigned URLs]
```

1. The planner asks the connector which filters, limits, sorts, aggregations and joins it accepts.
2. The connector builds one Databricks SQL statement with `?` parameters and backtick-quoted identifiers.
3. The driver runs it on the SQL warehouse. Unity Catalog checks the permissions of the configured identity.
4. Rows come back as Arrow batches; large results are downloaded by the driver from cloud storage (Cloud Fetch).
5. Whatever was not pushed down runs in Trino.

## Namespace mapping

| Unity Catalog | Trino |
| --- | --- |
| Catalog | One Trino catalog (`databricks.catalog`, default: the warehouse's default catalog) |
| Schema | Schema |
| Table, view, materialized view, streaming table | Table |

A Trino connector instance has exactly one level of schemas, so one Trino catalog cannot show several Unity Catalog catalogs.
Several catalog files with different `databricks.catalog` values cover them, and Trino joins across them.

## Decisions

- **Driver:** `com.databricks:databricks-jdbc` 3.5.0, the "uber" JAR. It shades its dependencies, so nothing else is added to the plugin class path. The thin artifact would bring about 60 transitive dependencies to reconcile with Trino's.
- **No `query` table function:** it would run any statement, including writes, and bypass the read-only rule.
- **Temporal values are bound as text with a cast** (`CAST(? AS TIMESTAMP)`): the driver has no setters for `java.time` values and renders `java.sql` values in the JVM's time zone.
- **`ANSI_MODE=true` is set on every connection**, so that pushed down sums and casts fail on overflow as they do in Trino, whatever the warehouse default is.
- **No connection is opened at start-up**, so an unreachable or stopped warehouse does not stop Trino from starting.
