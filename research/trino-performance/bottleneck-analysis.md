# Bottleneck analysis

Each entry: component and source file, root cause, impact, evidence, what was done, numbers
before and after, and the regression check.

## B1. CData `count(*)` read every row

- **Component:** `plugin/trino-cdata/src/main/java/io/trino/plugin/cdata/CDataClient.java`
- **Root cause:** the client implemented no aggregation pushdown, so `count(*)` became
  `SELECT <one column> FROM table` and Trino counted the rows. For Zendesk tickets the driver
  then pages through the whole table.
- **Severity:** high for this query shape. Row counts are what the workbench and dashboards ask first.
- **Evidence:** a JDBC probe on the driver, outside Trino:
  `SELECT COUNT(*) FROM [Tickets]` 396 ms; `SELECT [Id] FROM [Tickets]` 5,561 ms. The driver
  answers the count from the Zendesk count endpoint. With a filter it can translate
  (`WHERE [Status] = 'open'`) the count also took 400 ms.
- **Fix:** `implementAggregation` with `ImplementCountAll` only, and `supportsAggregationPushdown`
  that refuses any grouping. Reused from `trino-base-jdbc`; no new class.
- **Why only this:** measured on the driver, `COUNT(DISTINCT ...)` 5,590 ms, `MAX` 7,752 ms and
  `GROUP BY` 5,563 ms are computed by the driver from all rows. Pushing them saves nothing, and
  whether the driver groups strings like Trino is not documented.
- **Before / after (warm P50, 5 runs):** 5.96 s → 0.43 s; rows read 1,040 → 1; P95 6.22 s → 0.45 s.
  `count(*)` on users (179 rows): 0.9 s → 0.4 to 0.5 s.
- **Correctness:** the engine offers the aggregation to the connector only when no filter is left
  for Trino. `count(*) ... WHERE status = 'open'` still reads the rows (text equality is checked
  again by Trino) and returns the same 464. Test: `TestCDataConnector.testAggregationOrderByAndJoinRunInTrino`.
- **Switch:** the existing `aggregation-pushdown.enabled` catalog property turns it off.

## B2. The Zendesk driver reads a full page before the first row

- **Component:** CData Zendesk JDBC driver (not in this repository), setting `Pagesize`.
- **Root cause:** with the default page size the first API request takes about 4.7 s, and the
  driver returns no row before it completes. `LIMIT` is sent (`... LIMIT 10`) but does not shorten that request.
- **Severity:** high for previews (`SELECT * ... LIMIT 100` is the default action of the workbench).
- **Evidence (JDBC probe):**

  | Statement | Default | `Pagesize=100` |
  | --- | --- | --- |
  | `SELECT [Id] FROM [Tickets] LIMIT 10` | 5,885 ms | 1,742 ms |
  | `SELECT [Id] FROM [Tickets]` (1,040 rows) | 5,561 ms | 9,912 ms |

  `SELECT TOP 10` (7,047 ms) and `MaxRows=10` (4,789 ms) do not help.
- **Done:** nothing in code. A page size is a connection property and applies to every statement
  of the catalog, so a smaller value makes previews faster and full scans slower.
- **Recommendation:** for a catalog used mainly for previews, add `Pagesize=100` to
  `cdata.connection-properties`; for one used for full scans, keep the default. A second catalog
  on the same source with the other value gives both.

## B3. Other aggregates and top-N on CData stay in Trino

- **Component:** `CDataClient.java` (no `topNFunction`, only `count(*)` after B1).
- **Evidence:** `zd_group` 6.76 s and `zd_topn` 5.30 s read 1,040 rows; the driver needs 5.6 s
  and 5.7 s for the same statements with `GROUP BY` and `ORDER BY ... LIMIT`.
- **Done:** nothing, on purpose. The time is the driver's paging, which pushdown does not remove.

## B4. Databricks floor per statement

- **Component:** `plugin/trino-databricks`, `plugin/trino-base-jdbc` (`JdbcPageSource`).
- **Evidence:** `dbx_count` returns one row: first row at the client after 506 ms, query finished
  on the server after 822 ms. The same 0.3 s gap shows for `dbx_limit`, `dbx_group`, `dbx_topn`.
  With 4 concurrent clients the P50 is 605 ms.
  Of the 822 ms, 255 ms are reading rows and 20 ms are CPU. About 550 ms are neither.
- **Root cause:** not confirmed. Time that is neither CPU nor reading rows, partly after the rows
  are delivered, fits opening and closing the session on the warehouse, since a query opens and
  closes its own connection. No profile was taken that proves it.
- **Done:** nothing. A connection pool across queries would be a change to `trino-base-jdbc`
  that upstream does not have; see the recommendations.

## B5. A filtered table has no size estimate

- **Component:** engine (`PushPredicateIntoTableScan`), setting `optimizer.default-filter-factor-enabled`.
- **Evidence (this run):** `x_selective` reads 207,122 rows in 3.49 s; with the session property
  `default_filter_factor_enabled=true` it reads 244 rows in 1.83 s. `x_full` gets slower with it:
  4.19 s → 8.30 s in this run.
- **Done:** nothing; it is documented in `research/query-performance` as B2 and is a decision for
  the operator of the cluster because it helps one query shape and hurts another.

## B6. Concurrency on cross-catalog joins

- **Evidence:** with 4 clients, `x_selective` P50 6.78 s and P95 16.13 s; `x_full` 6.30 s and 15.02 s.
  Single-source queries barely change (Salesforce 0.16 to 0.42 s, `zd_count` 0.47 s).
- **Root cause:** each of the 4 queries transfers 207,122 or 293,695 rows from the same warehouse
  at once. It follows from B5; with the filter factor the earlier report measured 1.50 s P50.

## B7. Workbench work on the main thread

See [frontend-performance-review.md](frontend-performance-review.md): F1 to F6, five fixed.

## Ranked by measured time

| | Seconds per query | Fixed here |
| --- | --- | --- |
| B1 CData `count(*)` | 5.5 | yes |
| B2 Zendesk first page | 3 to 4 on previews | no, driver setting |
| B5 filtered join side | 1.7 on `x_selective` | no, engine setting |
| B4 Databricks tail | 0.3 on every statement | no |
| B7 workbench | 0.01 per page, 1.3 per filter session on 100,000 rows | yes |
