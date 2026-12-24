# Feasibility

**Verdict: feasible, and implemented on the standard base JDBC framework without changes to Trino core.**
What remains is the live run: no Databricks token was available, so nothing has been executed on a SQL warehouse.

## Driver review

Driver: `com.databricks:databricks-jdbc` 3.5.0, the latest release on Maven Central when checked (2026-12-23).
Findings come from reading the driver's source JAR, not from running it against a warehouse.

| Topic | Finding |
| --- | --- |
| Licence | Apache 2.0 |
| Packaging | One JAR of 43 MB with its dependencies shaded, so no conflict with Trino's libraries; the build's duplicate-class check confirms it (see README) |
| Java | Runs on the JDK 25 the repository uses, with two JVM options for its Arrow code (see configuration.md) |
| Legacy drivers | Not used: no Simba driver, no CData |
| Authentication | Token (`AuthMech=3`), OAuth machine-to-machine (`AuthMech=11;Auth_Flow=1`), and others the connector does not configure |
| Metadata | `DatabaseMetaData` calls are answered with `SHOW` commands on the warehouse, per Unity Catalog catalog |
| Prepared statements | Parameters are sent to the server separately from the SQL text |
| Result transfer | Arrow batches; Cloud Fetch is on by default and downloads large results from cloud storage with 16 threads |
| Fetch size | Ignored by the driver: it always reads in chunks, so Trino streams rows without holding a full result |
| Timeouts | `socketTimeout` (default 900 s) in the URL; statement timeout through `Statement.setQueryTimeout` |
| Cancellation | `Statement.cancel` cancels the statement on the warehouse; Trino calls it when a query is cancelled |
| Read-only flag | `Connection.setReadOnly` is accepted and does nothing, so read-only must be enforced in the connector. It is |
| Thread safety | Base JDBC uses one connection per query step and does not share statements across threads. Driver internals were not audited |
| Connection life cycle | Opening a connection creates a warehouse session. Base JDBC reuses a connection within a query; there is no pool across queries |

## Risks that only a live run can settle

1. Type names and sizes the driver reports for real tables, especially `VARCHAR(n)`, `DECIMAL` and nested types.
2. Reading `TIMESTAMP` as `OffsetDateTime` and `TIMESTAMP_NTZ` as `LocalDateTime` through `ResultSet.getObject`.
3. Binding temporal filter values as text with a cast.
4. The text format of `ARRAY`, `MAP`, `STRUCT` and `VARIANT` values.
5. Whether every pushed down statement is accepted by the warehouse as generated.
6. Latency of metadata calls and of opening a session, which decides the metadata cache settings.
7. The `Statistics` row format of `DESCRIBE TABLE EXTENDED`.

## Not feasible, or left out on purpose

| Item | Reason |
| --- | --- |
| All Unity Catalog catalogs in one Trino catalog | Trino has two levels below a catalog; one catalog file per Unity Catalog catalog instead |
| Writes | Out of scope: read-only was asked for |
| Mapping Trino users to Databricks users | The driver authenticates one identity per connection configuration |
| Native `ARRAY`, `MAP`, `ROW` types | The driver returns nested values as text unless a non-default mode is enabled; that mode was not evaluated |
