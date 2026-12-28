# Optimization recommendations

In order of expected effect. "Evidence" says what was measured; where nothing could be
measured, that is stated, and the item should be measured before it is merged.

## Done in this audit

| | Change | Evidence |
| --- | --- | --- |
| | CData: push `count(*)` without grouping | 5.96 s → 0.43 s |
| | Workbench: F1 to F5 | parse 13.2 → 3.9 ms; filter 1,383 → 60 ms |

## Configuration, no code

| | Recommendation | Evidence | Trade-off |
| --- | --- | --- | --- |
| K1 | CData Zendesk catalogs used for previews: add `Pagesize=100` to `cdata.connection-properties` | `LIMIT 10`: 5.9 s → 1.7 s on the driver | a full read of 1,040 tickets: 5.6 s → 9.9 s |
| K2 | Decide on `optimizer.default-filter-factor-enabled` | `x_selective` 3.49 → 1.83 s | `x_full` 4.19 → 8.30 s |
| K3 | Keep `metadata.cache-ttl` and `metadata.cache-missing=true` on JDBC catalogs | planning 4 to 36 ms warm against 1.5 s cold | metadata can be up to the TTL old |

## Code, specified, not implemented

| | Recommendation | Where | Evidence | Why not here |
| --- | --- | --- | --- | --- |
| R1 | Salesforce Bulk: poll with backoff from about 250 ms up to `salesforce.bulk.poll-interval` | `SalesforcePageSource.java:149` | code only: a job not ready at once waits 2 s | no live object above the Bulk threshold |
| R2 | Salesforce Bulk: stream results with `HttpClient.executeStreaming` and emit pages of a few thousand rows, or raise `salesforce.bulk.results-page-size` | `SalesforceClient.java:332` | earlier simulation: 103 requests for 1,000,000 rows | needs the simulated server benchmark |
| R3 | Salesforce: when a filter has more than 100 values on an exact column, push `domain.simplify(100)` and keep the full filter in Trino | `SalesforceQueryBuilder.java:200` | earlier simulation: 104 requests instead of 2 | same |
| R4 | Salesforce: delete the Bulk job even if the abort fails; add jitter to retries | `SalesforcePageSource.java:236`, `SalesforceClient.java:461` | code only | correctness of clean-up, not speed |
| R5 | CData: default `domain-compaction-threshold` 100, to match the limit the query builder already states | `CDataClientModule.java` | code only | effect depends on the source API |
| R6 | JDBC connectors: bulk column listing (`getAllTableColumns`) | `CDataClient`, `DatabricksClient`, `SnowflakeClient` | code only: 2t+1 metadata calls | must be checked per driver that one call is one request |
| R7 | Document `metadata.cache-missing=true` for statistics of views and tables without a row count | `docs/src/main/sphinx/connector/databricks.md`, `snowflake.md` | code only | documentation |
| R8 | Timeout on the statistics statements | `DatabricksClient.java:462`, `SnowflakeClient.java:410` | code only | planning can wait on a slow source |
| R9 | Salesforce `AUTO` mode: cache the count for a minute | `SalesforcePageSourceProvider.java:112` | one request, about 130 ms here | only pays off for repeated scans |
| R10 | Find the 0.55 s around a Databricks statement with a flight recording that includes socket and wait events per thread, then decide on reusing connections | `trino-base-jdbc` | measured gap, cause open | a pool in the JDBC base is a design change that upstream should see first |
| R11 | Workbench F6 to F12 | see the frontend review | code only | low severity each |

## Not recommended

- Changing JVM settings: the heap is 1% used and GC took 0.28 s in total.
- Pushing `GROUP BY`, `MIN`/`MAX`, `COUNT(DISTINCT)` or top-N to CData: measured on the driver, they are as slow as reading the rows.
- Several splits per Salesforce or JDBC scan: no stable way to divide a result, and more concurrent requests against a shared API allocation.
- Changing `trino-main`: no stage of the engine is a measured bottleneck here.
