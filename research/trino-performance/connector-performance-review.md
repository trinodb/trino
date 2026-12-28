# Connector performance review

Code review of the main sources of each connector, read in full. Items that earlier reviews
already fixed are not repeated (`research/code-quality` J1 to J6, `research/query-performance`
B1 to B7, `research/salesforce/testing/plugin-code-review.md`).

## CData (`plugin/trino-cdata`)

| | Finding | Severity | Status |
| --- | --- | --- | --- |
| C1 | No aggregation pushdown: `count(*)` transfers every row (`CDataClient.java`) | high for that shape | **fixed**, [B1](bottleneck-analysis.md#b1-cdata-count-read-every-row) |
| C2 | A user `IN` list or dynamic filter can carry 256 values, each possibly one API request, while the class limits expanded ranges to 100 (`CDataQueryBuilder.java:39-56`, `domain-compaction-threshold`) | low | recommendation R5 |
| C3 | `information_schema.columns` for all tables: one `getTables` and one `getColumns` per table, sequential (`DefaultJdbcMetadata.java:1138`) | medium, first listing only; cached for `metadata.cache-ttl` | recommendation R6; whether the driver answers a bulk `getColumns` in one request must be checked per driver |
| C4 | Fetch size is set only when `cdata.fetch-size` is configured (`CDataClient.java:208`) | none measured | left: the driver pages by `Pagesize`, see B2 |

Checked and fine: the driver class is loaded once; opening a connection copies a `Properties`
object and reads the cached OAuth token; every connection, statement and result set is in
try-with-resources; no regular expression is compiled per row; no quadratic loop.

## Databricks (`plugin/trino-databricks`)

| | Finding | Severity | Status |
| --- | --- | --- | --- |
| D1 | About 0.55 s of an 0.82 s statement is neither CPU nor reading rows | medium, every statement | measured, cause not confirmed, [B4](bottleneck-analysis.md#b4-databricks-floor-per-statement) |
| D2 | Empty statistics (views, tables never analysed) are asked again on every planning unless `metadata.cache-missing=true` (`CachingJdbcClient.java:498`) | medium where it applies | the local catalog sets it; the connector documentation does not mention it: R7 |
| D3 | The statistics statement has no timeout (`DatabricksClient.java:462`) | low | R8 |
| D4 | `isReadAsText` builds a column mapping to answer yes or no | none measurable (tens of nanoseconds) | left |

Cloud Fetch: the driver decides on it by result size; 86,814 rows (7.5 MB) arrive in 0.55 s
after the first row. No setting was changed and none is recommended from this data.

## Snowflake (`plugin/trino-snowflake`)

| | Finding | Severity | Status |
| --- | --- | --- | --- |
| S1 | The statistics statement added earlier has no timeout (`SnowflakeClient.java:410`) | low | R8 |
| S2 | `join-pushdown.enabled=true` cannot push any join: no `convertPredicate` and no `isSupportedJoinCondition` | low to medium | upstream behaviour, not changed |

## Salesforce (`plugin/trino-salesforce`)

No high-severity defect. Planning a warm query sends no request; a cold one sends three (API
versions, global describe, object describe) plus a token.

| | Finding | Severity | Status |
| --- | --- | --- | --- |
| L1 | Bulk status is polled at a fixed interval (2 s by default) without backoff (`SalesforcePageSource.java:149`): a job that is not ready at once costs at least 2 s | medium | R1; not measurable on the live organization (Bulk starts above 100,000 records) |
| L2 | Bulk results: one request per 10,000 rows, one after another (`SalesforceClient.java:332`) | medium for large scans | R2 |
| L3 | A filter with more than 100 values is not pushed at all (`SalesforceQueryBuilder.java:200`) | medium | R3 |
| L4 | If aborting a Bulk job fails, the job is not deleted (`SalesforcePageSource.java:236`) | low, leak on the Salesforce side | R4 |
| L5 | Retries sleep on the calling thread, without jitter, ignoring `Retry-After` (`SalesforceClient.java:461`) | low | R4 |
| L6 | REST records are parsed into a tree; numbers go text → `BigDecimal` → text → number | low: CPU is 1% to 6% of these queries | left |
| L7 | A timestamp formatter with optional parts and a `BigDecimal` per integer, per cell (`SalesforceTypeMapping.java:47`) | low | left |
| L8 | In `AUTO` mode a count request is sent before every scan and not cached (`SalesforcePageSourceProvider.java:112`) | low: one request, about 130 ms on this organization | R9 |

Checked and fine: both metadata caches are bounded with a time to live and share one load per
key; the token is renewed once for any number of concurrent 401 responses; responses are parsed
as they arrive; every stream is closed; one split per scan (a deliberate decision of the earlier report).

## Why the Salesforce items were not implemented here

Each of L1 to L3 changes the Bulk or the large-filter path. The live organization cannot
exercise them (at most 230 records), and the instruction for this audit is to claim nothing
without a measurement. They are specified in the recommendations so that they can be done
against the simulated server of `research/salesforce/testing`, which is where the earlier numbers come from.
