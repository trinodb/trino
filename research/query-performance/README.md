# Federated query performance: Snowflake, Databricks, CData

How queries across the catalogs of the local stack (`docker/cdata`) are planned and executed,
where their time goes, what was changed, and what the changes measured. Everything here was
measured against the live sources of that stack; nothing is estimated.

## Summary

| | Before | After | Evidence |
| --- | --- | --- | --- |
| Join of a filtered Snowflake table with a Databricks table (`x_selective`), warm P50 | 4.21 s | 1.88 s | [Results](#results) |
| The same with 4 concurrent clients, P50 / P95 | 6.75 s / 16.59 s | 1.50 s / 3.46 s | [Concurrency](#four-concurrent-clients) |
| Rows transferred for that query | 207,122 | 244 | |
| Peak memory of that query | 49.6 MB | 1.2 MB | |
| Warm planning time of a query with a pushed filter or aggregation | 210 to 310 ms | 5 to 20 ms | [B3](#b3-planning-opened-a-connection-to-ask-whether-it-was-closed) |
| Workbench header for a JDBC query | `0B scanned` | `scan size not reported`, details in the Profile tab | [B4](#b4-0b-scanned) |
| Results of all 19 comparable queries | | identical checksums in every run | [Method](#method) |

Three changes produce this:

1. **Snowflake reports table row counts** (`plugin/trino-snowflake`). The planner knew the size
   of Databricks tables but not of Snowflake tables, so it always built the join hash table on
   the Databricks side, however large.
2. **A lazy JDBC connection is no longer opened to ask whether it is closed**
   (`plugin/trino-base-jdbc`, one method). Planning any query with pushdown opened a
   connection to the source.
3. **A Profile tab in the SQL workbench** that shows the plan as a graph with measured rows,
   CPU, memory and time in the source per operator, what was pushed down, findings with their
   evidence, and a comparison with earlier runs.

The first change only pays off together with one existing engine setting,
`optimizer.default-filter-factor-enabled=true` (session: `default_filter_factor_enabled`).
It is **not** set by this work: it is a global optimizer setting and the decision belongs to
the operator of the cluster. [B2](#b2-a-row-count-is-lost-as-soon-as-the-table-has-a-filter)
has the measurements for both choices, including one query that gets slower without it.

No change was made to `trino-main`, to an optimizer rule or to the SPI.

## Method

- **Stack**: one Trino node (coordinator that also runs tasks) in Docker on a laptop, catalogs
  `snowflake`, `databricks` (SQL warehouse) and `zendesk` (CData driver). The sources are
  remote, so every number includes the network and the load of the sources at that moment.
- **Data**: Snowflake `device` 86,814 rows and `warranty` 62,449; Databricks `device` 86,814,
  `warranty` 62,449, `issue` 206,882 (17,166 distinct `d_id`), `sample_trips` 21,932;
  Zendesk `users` 179. These are the "dataset sizes" of the benchmark: 10², 10⁴, 10⁵ rows.
- **Tool**: [`bench.py`](bench.py), standard library only, read-only queries from
  [`queries.json`](queries.json). Per query: one cold run, then 5 warm runs (3 per client when
  concurrent). It records P50 and P95 latency, planning time, CPU, peak memory, rows and
  bytes read from the sources, bytes sent between stages, the number of remote queries
  (splits of table scans) and an order-insensitive SHA-256 of the result.
- **Regression check**: `bench.py compare` prints "Same result" from the checksums. All
  queries that ran in both runs have the same checksum in all six result files.
- **Runs** ([`results/`](results)):

  | File | Server | Session |
  | --- | --- | --- |
  | `before.json`, `before-c4.json` | stack image from before the changes | |
  | `after.json` | + Snowflake row counts | |
  | `after-filter-factor.json`, `after-filter-factor-c4.json` | + Snowflake row counts | `default_filter_factor_enabled=true` |
  | `after-connection-fix.json` | + lazy connection fix | `default_filter_factor_enabled=true` |

- **What the numbers can and cannot show**
  - Warm latencies of the same query vary by about ±10% between runs. A difference of that
    size is noise. Rows, bytes and plans do not vary.
  - "Cold" is a single run after a restart and includes class loading and the first
    connection to each source. It is reported once ([B6](#b6-cold-start)) and not compared.
  - The "after" image was built from the stack image as it was at that time, which also
    contained changes to the Databricks connector made in parallel by other work on this
    branch (among them the top-N fix of [B7](#b7-databricks-top-n-failed)). Differences in
    queries that touch only Databricks are therefore not attributed to this work. The join
    results are attributed by their plans, which are shown below.

```
python3 bench.py --url http://localhost:8080 --label before --runs 5 --out results/before.json
python3 bench.py --url http://localhost:8080 --label c4 --runs 3 --concurrency 4 --only x_ --out results/c4.json
python3 bench.py compare results/before.json results/after-filter-factor.json
```

## Architecture

```
 SQL ──► analysis ──► planning ─────────────────────────────► execution
                      │                                         │
                      │ per table, through CachingJdbcClient    │ one split per JDBC table
                      │  getTableHandle, getColumns   (cached)  │ JdbcPageSource: one remote
                      │  getTableStatistics           (cached)  │   statement, rows streamed
                      │                                         │
                      │ pushdown, connector decides per rule    │ join, aggregation, sort that
                      │  applyFilter, applyProjection,          │   were not pushed down run
                      │  applyAggregation, applyTopN,           │   in Trino
                      │  applyLimit, applyJoin (same catalog)   │
                      │                                         │ dynamic filter: keys of the
                      │ cost based: join order, join            │   build side become an IN
                      │  distribution, from table statistics    │   list or range on the probe
                      │                                         │   scan, in the remote SQL
```

What matters for a query over two catalogs:

- **A join across catalogs always runs in Trino.** `applyJoin` is offered only when both
  sides belong to the same catalog. The one thing the engine can do across catalogs is make
  the smaller side the build side and send its keys to the other source as a **dynamic
  filter**. That turns "transfer the large table" into "transfer the matching rows".
- **Which side is the build side is decided from table statistics.** With statistics for
  only one side, `DetermineJoinDistributionType.getSizeBasedJoin` makes the side with the
  known size the build side when it is under `join_max_broadcast_table_size`. That is a
  reasonable guess and the cause of the largest problem found here.
- **Statistics of a filtered scan are derived by the engine**, not asked from the connector
  (`PushPredicateIntoTableScan.deriveTableStatisticsForPushdown`). Without column
  statistics the filter estimate is unknown, and an unknown estimate propagates upwards.
- **An aggregation above a join stays in Trino.** Only a single-step aggregation directly
  on a table scan is offered to the connector.
- **JDBC connections** are opened per query through
  `ReusableConnectionFactory` → `LazyConnectionFactory` → `RetryingConnectionFactory` →
  driver. A query keeps one connection per catalog and node for its duration. There is no
  pool across queries.

### Pushdown as measured

Read from the plans of the benchmark queries (`EXPLAIN`, and the Profile tab shows the same):

| | Snowflake | Databricks | CData (Zendesk) |
| --- | --- | --- | --- |
| Projection (only needed columns) | yes | yes | yes |
| Filter, comparison with a constant | yes, re-checked in Trino for text | yes | not measured |
| `LIMIT` | yes, 100 rows read | yes, 100 rows read | not measured |
| `count(*)` | yes, 1 row read | yes, 1 row read | **no**, 179 rows read |
| `GROUP BY` a text column | **no**, 86,814 rows read for 959 groups | yes, 959 rows read | not measured |
| Top-N on a text column | **no**, 86,814 rows read for 100 | yes, 100 rows read ([B7](#b7-databricks-top-n-failed)) | not measured |
| Join inside the catalog | off (`join-pushdown.enabled` default) | off, 157,202 rows read for 14 | |
| Dynamic filter from another catalog | yes | yes, 4 rows read instead of 206,882 | not measured |

## Bottlenecks

### B1. Snowflake gave the planner no table size

`SnowflakeClient` did not implement `getTableStatistics`. For

```sql
SELECT d.manufacturer, count(*), count(DISTINCT i.code)
FROM snowflake.public.device d JOIN databricks.telemetry.issue i ON i.d_id = d.d_id
WHERE d.country_name = 'Germany' GROUP BY d.manufacturer
```

`EXPLAIN ANALYZE VERBOSE` showed: Snowflake scan without estimate, Databricks `issue`
(206,882 rows, 19 MB) chosen as the replicated build side because it was the only side
with a known size. The whole table was transferred to build a hash table that 3 rows
probed. The dynamic filter went the wrong way: 17,166 key ranges towards Snowflake,
compacted because they exceed `domain-compaction-threshold`, collected after 4.4 s, for
a scan that returned 240 rows anyway. Writing the join in the other order changes nothing
(`x_selective_flipped`): the engine reorders.

**Change.** `SnowflakeClient.getTableStatistics` returns the row count that Snowflake
keeps in its metadata, read with
`SHOW TABLES IN SCHEMA "db"."schema" STARTS WITH 'name'`. That statement is answered from
metadata, needs no running warehouse and took 150 to 300 ms; the same lookup in
`INFORMATION_SCHEMA.TABLES` took 1 to 2.6 s. `STARTS WITH` matches literally (a `LIKE`
would treat `_` in a table name as a wildcard), and the row is then matched by exact name.
Views, queries that were pushed down and tables without a count have no statistics. The
result is cached like for every JDBC connector (`metadata.cache-ttl`,
`statistics.enabled=false` turns it off). Documented in
`docs/src/main/sphinx/connector/snowflake.md`.

Column statistics are not available from Snowflake metadata, so none are reported. That
leads to B2.

### B2. A row count is lost as soon as the table has a filter

With a row count but no column statistics, the engine's estimate for
`country_name = 'Germany'` is unknown, and so is the join. Measured on both connectors:
any filter, pushed down or not, turns a known row count into `?`. After B1 alone, the plan
of `x_selective` did not change.

The engine has a setting for exactly this, off by default:
`optimizer.default-filter-factor-enabled` assumes that a filter without statistics keeps
90% of its input. With it, the Snowflake scan is estimated at 70,319 rows (measured 240:
far off, and still enough to compare two tables), the join is reordered, and the 240 keys
are pushed into the Databricks scan as a dynamic filter:

| `x_selective`, warm | Before | Row counts | Row counts + filter factor |
| --- | --- | --- | --- |
| Build side | Databricks `issue`, 206,882 rows | unchanged | Snowflake `device`, 240 rows |
| Rows read from Databricks | 206,882 | 206,882 | 4 |
| P50 | 4.21 s | 4.28 s | 1.88 s |
| Peak memory | 49.6 MB | 48.4 MB | 1.2 MB |
| Data sent between stages | 18.9 MB | 18.9 MB | 18.8 kB |

Row counts without the filter factor are not neutral. One side with a known size and one
without is the situation of B1 with the roles exchanged:

| Query | Before | Row counts | Row counts + filter factor |
| --- | --- | --- | --- |
| `x_empty_dim` (filter on Databricks matches nothing) P50 | 848 ms | **2.13 s** | 896 ms |
| rows read from Snowflake | 0 | 62,449 | 0 |
| `x_small_dim` (filter keeps 5,745 rows) P50 | 2.84 s | 2.30 s | 2.35 s |

In `x_empty_dim` Snowflake `warranty` became the build side because only its size was
known, and was read in full before the empty probe side was seen.

**Recommendation, not applied**: set `optimizer.default-filter-factor-enabled=true` in the
coordinator configuration of clusters that federate JDBC sources without column
statistics, or per session. It is a global optimizer setting that also changes plans for
other catalogs, which is why it is left to the operator. In the 20 queries here it caused
no regression beyond noise and no result difference.

### B3. Planning opened a connection to ask whether it was closed

Warm planning took 210 to 310 ms for every query with a pushed filter or aggregation, and
5 ms for a query without, on Snowflake and on Databricks alike. Thread dumps of the
coordinator during planning showed the cause:

```
DriverConnectionFactory.openConnection
LazyConnectionFactory$LazyConnection.delegate
ForwardingConnection.isClosed
ReusableConnectionFactory$CachedConnection.close
BaseJdbcClient.prepareQuery                      (also BaseJdbcClient.toColumnMappings)
DefaultJdbcMetadata.applyAggregation             (also applyFilter)
```

`prepareQuery` and `toColumnMappings` take a connection in a try-with-resources block and
usually never use it. `LazyConnectionFactory` exists so that such a connection is never
opened. But returning it to the per-query cache calls `isClosed()`, and a lazy connection
answered that by opening the real connection: TLS, authentication and session setup with
the source, to learn that the connection it just opened is open.

**Change.** `LazyConnection.isClosed()` answers from its own state:
closed if it was closed, otherwise the state of the real connection if there is one,
otherwise open. Tests: `TestLazyConnectionFactory.testIsClosedDoesNotCreateConnection`,
`testNoConnectionIsCreatedWhenReturnedForReuse` (the exact sequence of planning),
`testIsClosedFollowsOpenedConnection`.

| Warm planning, P50 | Before | After |
| --- | --- | --- |
| `sf_count` | 238 ms | 6 ms |
| `dbx_group` | 256 ms | 10 ms |
| `x_selective` | 252 ms | 20 ms |
| queries without pushdown (`sf_limit`, `dbx_join`) | 6 to 11 ms | unchanged |

**What this does not show.** End-to-end latency on this stack did not change beyond noise
(`after-filter-factor.json` against `after-connection-fix.json`). The stack has one node,
so the scan of the same query reused the connection that planning had opened; now the
scan opens it. The saving is real where planning and scanning are not the same process or
no scan follows: `EXPLAIN`, queries that fail or are cancelled after planning, and
clusters with workers, where the coordinator opened one connection per query and catalog
that no scan could use. That last case follows from the code and was not measured: it
needs a cluster with workers.

### B4. "0B scanned"

`JdbcPageSource.getCompletedBytes()` returns 0: a JDBC driver hands over decoded values
and not the bytes it received, so a JDBC connector has no physical input size. This is
the case for every JDBC connector in Trino and was not changed: any number put there
would be invented. The row count (`physicalInputPositions`) is correct.

The workbench showed that zero as `0B scanned` next to a query that read 207,122 rows.
It now shows `scan size not reported` when rows were read and no bytes were reported,
and the Profile tab shows the rows and their size in Trino (`processedInputDataSize`).
The "processed bytes" of the client protocol are no substitute, which a first version of
this fix got wrong: `ProtocolUtil` computes them as physical input plus the bytes
exchanged between stages, so for a JDBC query they are the size of the exchanges.

### B5. The reported read time is not the time spent in the source

`physicalInputReadTime` of the Databricks scan of 206,882 rows was 243 ms. The scan held
a thread for 2.03 s and used 200 ms of CPU: 1.8 s inside the driver waiting for rows.
The Profile tab therefore shows "time in the source" as thread time without CPU, and at
least the reported read time. The query-level number is still shown, labelled as reported.

### B6. Cold start

First query after a restart, from `before.json`:

| Query | Cold | Warm P50 | Cold planning | Warm planning |
| --- | --- | --- | --- | --- |
| `sf_limit` (first Snowflake query) | 4.06 s | 921 ms | 3.09 s | 11 ms |
| `dbx_limit` (first Databricks query) | 2.89 s | 943 ms | 1.94 s | 6 ms |
| `cdata_count` (first Zendesk query) | 3.45 s | 1.06 s | 2.21 s | 6 ms |
| `x_selective` | 5.99 s | 4.21 s | 2.33 s | 252 ms |

Cold planning is the first connection plus table and column metadata, which
`metadata.cache-ttl=10m` of the stack then serves from memory. Each number is one run.
Every query pays about 200 to 300 ms per catalog for a new connection, since connections
are not kept between queries; `sf_count` is 620 ms warm for one row. Not changed, see
[limitations](#limitations).

### B7. Databricks top-N failed

`dbx_topn` (`ORDER BY ... LIMIT 100`) failed in the baseline with a syntax error from
Databricks: the pushed query used `OFFSET 0 ROWS FETCH NEXT n ROWS ONLY`. The benchmark
found it; the fix (render `LIMIT n`) was made in parallel by other work on this branch
(`DatabricksClient`, `TestDatabricksClient.testTopNIsRenderedWithLimit`) and is not
repeated here. With it the query reads 100 rows in 810 ms.

### B8. Where the remaining time goes

- `x_full` (join of two whole tables, 293,695 rows read, 4.5 s): no filter, so nothing to
  push. Writing the aggregation below the join (`x_full_preaggregated`) lets Databricks
  aggregate: 103,980 rows read, 3.1 to 3.5 s. That is a rewrite of the query and correct
  only when the join key determines the groups; the Profile tab suggests it when it sees
  an aggregation above a join whose largest scan is where the time went.
- `sf_group`, `sf_topn`: Snowflake transfers 86,814 rows because grouping and sorting by
  text are not pushed down ([limitations](#limitations)).
- `dbx_join` (3.6 s, 157,202 rows for 14 result rows): a join inside one catalog that is
  not pushed down because `join-pushdown.enabled` is off by default. The setting exists;
  it was not measured here.

## Complexity

`n_b`, `n_p`: rows of the build and the probe side after their own filters. `m`: rows of
the probe side that match a build key. `k`: distinct keys of the build side.

| | Before (large side built) | After (small side built) |
| --- | --- | --- |
| Rows transferred from the sources | `n_b + n_p` = 206,882 + 240 | `n_b + m` = 240 + 4 |
| Memory of the join | O(`n_b`) = 28.5 MB hash table | O(`n_b`) = 165 kB |
| Dynamic filter sent to the source | `k` = 17,166 ranges, compacted to a range, no effect | `k` = 240 values as `IN` list |
| Work in the remote source | full scan of `issue` | scan of `issue` filtered by 240 keys |

The reordering is the engine's own cost-based choice once it has a size for both sides.
The dynamic filter is only precise while `k` is under `domain-compaction-threshold`
(256 for these connectors); above it the filter degrades to a min/max range.

Planning: remote round trips per query on a warm cache went from one connection per
catalog with pushdown (B3) to none. The statistics lookup is one `SHOW TABLES` per table
and cache period, returning as many rows as tables share the name as a prefix.

Profile view: building the profile is O(operators + plan nodes); the findings walk the
plan once per join and aggregation, O(nodes²) in the worst case for plans of some tens
of nodes.

## Results

Warm runs, single client. Before against after with row counts and the filter factor:

| Query | P50 before | P50 after | P95 before | P95 after | Source rows | Peak memory | Same result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| sf_limit | 921 ms | 731 ms | 2.22 s | 1.15 s | 100 → 100 | 2.6 kB → 2.5 kB | yes |
| sf_count | 621 ms | 579 ms | 643 ms | 595 ms | 1 → 1 | 96 B → 96 B | yes |
| sf_group | 1.26 s | 1.26 s | 1.30 s | 1.61 s | 86,814 → 86,814 | 42.7 kB → 108.8 kB | yes |
| sf_topn | 2.15 s | 2.26 s | 2.84 s | 2.59 s | 86,814 → 86,814 | 214.5 kB → 1.3 MB | yes |
| sf_scan_87k | 1.33 s | 1.19 s | 1.68 s | 1.36 s | 86,814 → 86,814 | 320.2 kB → 320.9 kB | yes |
| dbx_limit | 943 ms | 863 ms | 1.04 s | 923 ms | 100 → 100 | 2.6 kB → 2.6 kB | yes |
| dbx_count | 914 ms | 821 ms | 952 ms | 843 ms | 1 → 1 | 96 B → 168 B | yes |
| dbx_group | 859 ms | 844 ms | 887 ms | 922 ms | 959 → 959 | 288 B → 288 B | yes |
| dbx_topn | failed (B7) | 839 ms | | 862 ms | → 100 | → 288 B | |
| dbx_scan_22k | 1.07 s | 1.03 s | 1.08 s | 1.06 s | 21,932 → 21,932 | 1.0 MB → 1.0 MB | yes |
| dbx_scan_87k | 1.43 s | 1.19 s | 1.78 s | 1.32 s | 86,814 → 86,814 | 2.2 MB → 1.0 MB | yes |
| dbx_scan_207k | 1.81 s | 1.78 s | 2.15 s | 1.87 s | 206,882 → 206,882 | 192.4 kB → 192.4 kB | yes |
| dbx_join | 3.53 s | 3.63 s | 3.69 s | 4.69 s | 157,202 → 157,202 | 18.9 MB → 18.9 MB | yes |
| cdata_count | 1.06 s | 825 ms | 1.54 s | 1.35 s | 179 → 179 | 96 B → 96 B | yes |
| **x_selective** | **4.21 s** | **1.88 s** | 5.22 s | 2.22 s | 207,122 → 244 | 49.6 MB → 1.2 MB | yes |
| **x_selective_flipped** | **4.43 s** | **1.79 s** | 5.23 s | 2.83 s | 207,122 → 244 | 49.6 MB → 320.9 kB | yes |
| x_full | 4.72 s | 4.56 s | 5.26 s | 5.24 s | 293,696 → 293,695 | 35.9 MB → 25.0 MB | yes |
| x_full_preaggregated | 3.46 s | 3.32 s | 3.54 s | 4.48 s | 103,981 → 103,980 | 6.0 MB → 25.1 MB | yes |
| x_empty_dim | 848 ms | 896 ms | 859 ms | 927 ms | 0 → 0 | 1.0 MB → 128.0 kB | yes |
| x_small_dim | 2.84 s | 2.35 s | 3.21 s | 2.69 s | 68,194 → 68,194 | 2.4 MB → 2.2 MB | yes |

Every table scan that ran made one remote query (1 per query, 2 for the joins; 1 for
`x_empty_dim` in the baseline, where the second scan was skipped).
Physical bytes are 0 everywhere (B4). CPU is in the result files; it is under 0.5 s for
every query, the time is spent waiting for the sources.

Notes on rows that are not noise:

- `x_full`, `x_full_preaggregated`: one row less is read because the join is the other
  way around and its dynamic filter removes one row without a match in the source.
- `x_full_preaggregated` peak memory 6 MB → 25 MB: the pre-aggregated side is a pushed
  down query without statistics, so the Snowflake table with its known size is now built
  (86,814 rows) instead of the 17,166 groups. Same cause as `x_empty_dim` in B2; here the
  filter factor does not help because there is no filter. Latency is within noise for one
  client and worse for four (below).

### Four concurrent clients

Four clients running the same query, 3 warm runs each:

| Query | P50 before | P50 after | P95 before | P95 after | Source rows | Peak memory | Same result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| x_selective | 6.75 s | 1.50 s | 16.59 s | 3.46 s | 207,122 → 244 | 49.6 MB → 1.2 MB | yes |
| x_selective_flipped | 5.76 s | 1.36 s | 16.85 s | 1.55 s | 207,122 → 244 | 49.6 MB → 320.9 kB | yes |
| x_full | 6.20 s | 6.07 s | 12.43 s | 12.62 s | 293,696 → 293,695 | 37.1 MB → 25.1 MB | yes |
| x_full_preaggregated | 2.62 s | 3.39 s | 3.93 s | 5.55 s | 103,981 → 103,980 | 5.3 MB → 25.1 MB | yes |
| x_empty_dim | 698 ms | 631 ms | 1.63 s | 659 ms | 0 → 0 | 1.0 MB → 128.0 kB | yes |
| x_small_dim | 3.26 s | 1.95 s | 4.44 s | 3.31 s | 68,194 → 68,194 | 2.4 MB → 788.1 kB | yes |

The tail of the baseline (P95 16.6 s) is four clients each pulling 206,882 rows through
the warehouse at once. `x_full_preaggregated` is 29% slower at P50 in this run, with the
plan change described above; three runs per client do not separate that from noise, and
it is listed as a possible regression.

## SQL workbench: Profile tab

New tab next to "Execution plan" in the results panel. It reads the query information
and the plan of the last query of the tab from the coordinator
(`/ui/api/query/{id}` and `/ui/api/query/{id}/plan`), once the query has finished.

- **Graph**: the operators of all stages as one graph (`@xyflow/react` and dagre, already
  dependencies). Each node shows estimated → measured rows, CPU, time in the source,
  peak memory and what was pushed down. The left border is coloured by cost. Edges show
  the rows; edges between stages are dashed and show the bytes sent. The view opens on
  the most expensive operator. Clicking a node shows all its measurements, the operators
  that ran for it, and the statement sent to the source when the connector shows it.
- **Pushdown indicators**, read from the table handle in the plan: filter in the source,
  filter also in Trino, filter only in Trino, limit, top-N, aggregation, join, dynamic
  filter, number of columns.
- **Timeline**: queued, planning and execution, and one bar per stage from the start of
  its first driver to the end of its last.
- **Operators**: a table of every operator with estimated and actual rows, CPU, time on
  a thread, blocked time, peak memory, rows read from the source, time in the source.
- **Findings**, each quoting the numbers it rests on, and nothing without a measurement:
  most time in a source, most CPU, planning longer than execution, filter evaluated only
  in Trino, scan without row estimate, join built on the larger side, aggregation that
  could run below the join, estimate off by a factor of 10 or more (reported where the
  error starts), physical bytes not reported.
- **Compare**: the run next to an earlier run from the history, by default the previous
  run of the same statement. Every finished run now keeps its measurements in the
  history, so a comparison survives the coordinator forgetting the query. Both sides use
  what the client protocol reported with the result, so they mean the same.

The findings were corrected against live runs. On the reordered plan the first version
reported the join as built on the larger side (the probe side was small *because* the
dynamic filter worked), a wrong estimate for the scan that the dynamic filter had
reduced, and a pre-aggregation of a 240 row table. Those three cases are now tests, on a
second recorded run.

Files, all under `core/trino-web-ui/src/main/resources/webapp/src/workbench/`:

| File | |
| --- | --- |
| `profile.ts` | model, pushdown detection, findings, comparison. No React |
| `ProfileView.tsx` | the tab |
| `profile.test.ts`, `profileView.test.tsx` | 36 tests |
| `profile.before.fixture.json`, `profile.after.fixture.json` | query information and plan of `x_selective` before and after, as the API returned them, reduced to the fields that are read, with query ids and the join key values of the dynamic filter replaced |
| `ResultsPanel.tsx` | the tab, and the scanned bytes label (B4) |
| `store.ts`, `statementClient.ts` | measurements on history entries; four statistics fields the server already sent |

## Verification

| Check | Result |
| --- | --- |
| Result checksums, 19 queries, 6 result files | identical |
| `SHOW STATS FOR snowflake.public.device` / `warranty` on the changed plugin | 86,814 / 62,449, equal to `count(*)` |
| Web UI: `tsc -b`, `eslint --max-warnings 0`, `prettier --check`, `bun test` (67 tests), `vite build` | pass |
| Profile tab in a browser against the changed server: graph, findings, timeline, operators, compare, no console errors | checked by hand |
| `airstyle:check`, `sortpom:verify` for `trino-base-jdbc` and `trino-snowflake` | pass |
| `TestLazyConnectionFactory` (5, three of them new), `TestReusableConnectionFactory` (9), `TestSnowflakeClient` (2), `TestSnowflakeConfig` (2), `TestSnowflakePlugin` (1) | pass |
| `TestSnowflakeConnectorTest.testRowCountStatistics`, `testRowCountStatisticsOfView` (new) | **not run** |

## Limitations

- **The new Snowflake connector tests were not run.** They create tables, and running
  them means writing to the Snowflake account of the stack, which was not done without
  asking. The statistics code was verified read-only against the live account instead.
- **Only the unit tests named under [Verification](#verification) were run for the Java
  changes**, not the connector test suites of the JDBC connectors (they need containers
  or live accounts). The change in `trino-base-jdbc` is used by every JDBC connector.
- **The connection fix was not measured on a cluster with workers** (B3).
- **`optimizer.default-filter-factor-enabled` is not set anywhere.** Without it the row
  counts of B1 help only joins of unfiltered tables, and can make a plan worse (B2).
- **Partial statistics remain a weakness.** Row counts for one side and nothing for the
  other still make the known side the build side: pushed down queries
  (`x_full_preaggregated`) have no statistics in any JDBC connector. Fixing that means
  statistics for pushed down queries or a change in the engine's rule, both outside
  "connector-level and safe".
- **No column statistics** for Snowflake or Databricks. Databricks has them after
  `ANALYZE TABLE ... COMPUTE STATISTICS FOR COLUMNS`; reading them is one more remote
  statement per table and was not built without a table that has them to test against.
- **Snowflake does not push down `GROUP BY` and top-N on text columns**, because the
  base class cannot know whether the remote comparison is case sensitive
  ("Remote database can be case insensitive"). Snowflake compares case sensitively by
  default but supports collations per column, so enabling it needs a check of the column
  collation and a test with a collated table, which again writes to the account.
- **The join key is cast**: Snowflake `varchar(16777216)` against Databricks unbounded
  `varchar` puts `CAST(d_id AS varchar)` on the Snowflake side. Dynamic filters still
  work through the cast in the measured plans. Mapping Snowflake's maximum length to
  unbounded `varchar` would remove it and is a change of the reported column types,
  therefore breaking.
- **No connection pool across queries**: about 200 to 300 ms per catalog and query (B6).
  A pool has to respect per-user credentials and session state; not attempted.
- **CData `count(*)` is not pushed down** (179 rows read). Small here, linear in the
  table for larger ones. Not investigated further.
- **Source-side pre-aggregation is not automatic.** Partial aggregations cannot be
  pushed into connectors by the engine; the manual rewrite is measured (B8) and
  suggested by the Profile tab.
- **Fetch size, streaming, cancellation**: looked at and not changed. Scans stream (peak
  memory of a 206,882 row scan is 192 kB), and cancellation of a running remote
  statement is handled by the base JDBC page source. No measurement pointed at them.
- **The Snowflake driver probes the EC2 metadata service at startup** (log lines of
  thread `snowflake-jdbc-ec2-imds-probe`, about 1 s timeouts outside AWS). Seen in the
  log, not measured, not changed.
- **Remote query count** in the benchmark is the number of scan splits. It does not see
  metadata and statistics statements during planning; those were found with thread dumps
  and the connector's debug log.
- **One machine, live sources, 5 warm runs.** P95 of 5 runs is the slowest run.
