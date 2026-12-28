# Architecture analysis

## Stack that was measured

One Trino node (484-1342, coordinator that also runs tasks) in Docker on a laptop: 8 CPUs, 21 GB
for the container, heap limit 16.8 GB (`MaxRAMPercentage=80`), G1 with 32 MB regions. Catalogs:

| Catalog | Connector | Transport | Data used |
| --- | --- | --- | --- |
| `salesforce` | `plugin/trino-salesforce` (native) | REST and Bulk API 2.0 over HTTPS, SOQL | Account 205, Contact 230, Opportunity 155 |
| `databricks` | `plugin/trino-databricks` on `trino-base-jdbc` | Databricks JDBC 3.5.0 to a SQL warehouse | device 86,814, issue 206,882 |
| `snowflake` | `plugin/trino-snowflake` on `trino-base-jdbc` | Snowflake JDBC | device 86,814 |
| `zendesk` | `plugin/trino-cdata` on `trino-base-jdbc` | CData Zendesk JDBC driver, which calls the Zendesk REST API | tickets 1,040, users 179 |

## Diagram with measured times

Warm P50 from [performance-baseline.md](performance-baseline.md). "Source wait" is the time the
scan operator was blocked on the connector.

```
 SQL workbench (browser)
   │  POST /ui/api/statement, then GET nextUri (server long poll, no client timer)
   │  parse page: 13 ms per 10,000 rows before, 4 ms after            [F2]
   ▼
 Coordinator
   ├─ queued                       0 to 1 ms
   ├─ parse + analyse + plan       4 to 36 ms warm (metadata from cache, 10 min)
   │                               1.5 s cold for Databricks (first metadata and statistics)
   ├─ optimizer                    join side from table statistics; unknown after a filter   [B5]
   ▼
 Task on the same node (no network exchange between nodes in this stack)
   ├─ scan operator, 1 split per JDBC table or Salesforce object
   │    Salesforce REST            130 to 300 ms per query (1 to 2 requests)
   │    Databricks                 500 ms to first row + 300 ms after the last row           [B4]
   │    Snowflake                  0.5 to 1.2 s
   │    CData Zendesk tickets      4.4 to 6.8 s, whatever the LIMIT                          [B1][B2]
   ├─ join, aggregation, sort      CPU 2 to 480 ms per query, never the largest share
   ▼
 Result to client                  87,000 rows: first row 1.5 s, last row 2.0 s
```

## Where the time is

CPU in Trino is 0.3% to 8% of the elapsed time in all 26 queries. Planning is under 40 ms once
metadata is cached. Memory peaks at 45 MB (a join that transfers 207,122 rows).

The time reading rows from the source (`physicalInputReadTime`) differs by connector:

| Connector | Reading rows, share of elapsed | Rest |
| --- | --- | --- |
| CData Zendesk | 80% to 99% | |
| Salesforce | 40% to 86% | |
| Databricks | 13% to 35% | neither CPU nor reading rows: see [B4](bottleneck-analysis.md#b4-databricks-floor-per-statement) |
| Snowflake | 19% to 30% | same pattern, not analysed further |

So on this stack a query is slow because of what is asked from the source and how the source
answers, or because of the time around a statement on a warehouse, not because of processing in Trino. The work therefore went into what is sent to the
sources ([pushdown-analysis.md](pushdown-analysis.md)) and into the browser, where the result is handled.

## Components reviewed

| Component | Source | Result |
| --- | --- | --- |
| Statement protocol, dispatch, planning | `core/trino-main` (read, not changed) | No bottleneck measured |
| JDBC base: caching, connections, page source | `plugin/trino-base-jdbc` | One connection per query and catalog, no pool across queries; metadata cached only when `metadata.cache-ttl` is set |
| CData | `plugin/trino-cdata` | B1 fixed; B2 is in the driver |
| Databricks | `plugin/trino-databricks` | B4 measured, not changed |
| Snowflake | `plugin/trino-snowflake` | No new finding beyond the earlier report |
| Salesforce | `plugin/trino-salesforce` | Eight smaller findings, none high |
| SQL workbench | `core/trino-web-ui/.../workbench` | Five changes |
