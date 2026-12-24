# Performance benchmark

**No benchmark has been run.** It needs a token for the SQL warehouse, and none was available.
This file records the method, so that the numbers can be filled in with one session of work.

## Method

Run each query three times after one warm-up, with the warehouse already started, and record the median.

| Measure | Where to read it |
| --- | --- |
| Native time | Databricks Query History, duration of the statement run in the SQL editor |
| Trino time | Workbench statistics panel, or `trino --execute` wall time |
| Time inside Databricks for the Trino query | Query History, the statement with user agent `Trino` |
| Rows and bytes transferred | Workbench statistics panel (input rows, input bytes) |

Overhead of Trino = Trino time minus the time inside Databricks for the same query.

## Queries

Use one large table (millions of rows) with a numeric, a string and a date column.

| # | Query shape | What it shows |
| --- | --- | --- |
| 1 | `SELECT * FROM t LIMIT 100` | Fixed cost: session, metadata, first rows |
| 2 | `SELECT count(*) FROM t` | Aggregation pushdown: one row transferred |
| 3 | `SELECT k, sum(v) FROM t WHERE d >= DATE '...' GROUP BY k` | Filter and aggregation pushdown |
| 4 | `SELECT * FROM t ORDER BY v DESC LIMIT 100` | Top-N pushdown |
| 5 | `SELECT * FROM t WHERE s LIKE '%x%'` | Not pushed down: full transfer, Cloud Fetch throughput |
| 6 | Join of two Databricks tables, with and without `join-pushdown.enabled` | Join pushdown |
| 7 | Join of `t` with `tpch.tiny.nation` | Federated join |

## Results

| # | Native | Trino | Inside Databricks | Rows transferred | Pushed down |
| --- | --- | --- | --- | --- | --- |
| 1 to 7 | Not run | Not run | Not run | Not run | Not run |

## Settings that matter

- `metadata.cache-ttl`: every uncached listing is a round trip to the warehouse.
- Cloud Fetch (`EnableQueryResultDownload`, on by default): workers must reach the cloud storage of the workspace.
- Warehouse auto-stop: the first query after a stop waits for the warehouse to start.
- One Trino split per table scan: a non-pushed-down scan is read by one worker thread.
