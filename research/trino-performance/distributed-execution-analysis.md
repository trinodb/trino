# Distributed execution analysis

## Limits of this stack

One node is coordinator and worker. There is no network exchange between nodes, no skew between
workers and no worker utilisation to compare. Those parts of the request could not be measured
and nothing is claimed about them. `docker/cdata` contains a worker configuration; running it
was out of scope for this run.

What can be read from one node: join distribution, dynamic filters, splits, memory, concurrency.

## Splits and task concurrency

Every scan in the benchmark is one split: JDBC tables and Salesforce objects are not divided.
A query therefore never reads one table with more than one connection, and adding workers
would not make a single scan faster. Parallelism exists only between the scans of a join.

## Joins

| Query | Distribution | Build side | Rows transferred | Peak memory | P50 |
| --- | --- | --- | --- | --- | --- |
| `sfdc_join` (Contact ⋈ Account) | partitioned | Account, 205 rows, dynamic filter on Contact | 435 | 1.0 MB | 0.31 s |
| `dbx_join` (device ⋈ battery, one catalog) | in Trino, join pushdown off | | 157,202 | 17.9 MB | 3.80 s |
| `x_selective` (Snowflake filtered ⋈ Databricks) | default | Databricks side, whole table | 207,122 | 45.3 MB | 3.63 s |
| `x_selective` with `default_filter_factor_enabled=true` | | Snowflake side, then dynamic filter | 244 | 1.2 MB | 1.83 s |
| `x_full` | | | 293,695 | 23.7 MB | 5.45 s |
| `x_full` with the filter factor | | | 293,695 | 23.2 MB | 8.30 s |
| `x_sfdc_zd` (join on `lower(email)`) | partitioned | no dynamic filter: the keys are expressions | 409 | 1.0 MB | 0.78 s |

`dbx_join` is the one query where a same-catalog join pushdown would remove the transfer
(14 result rows from 157,202). It is a session property (`join_pushdown_enabled`) and was not
turned on: the earlier report records that it is off on purpose.

## Concurrency, 4 clients, after the change

| Query | P50 | P95 | Runs |
| --- | --- | --- | --- |
| sfdc_limit | 238 ms | 398 ms | 12 |
| sfdc_count | 161 ms | 211 ms | 12 |
| sfdc_filter | 290 ms | 451 ms | 12 |
| sfdc_nonselective | 300 ms | 499 ms | 12 |
| sfdc_group | 297 ms | 1350 ms | 12 |
| sfdc_topn | 301 ms | 809 ms | 12 |
| sfdc_join | 418 ms | 1570 ms | 12 |
| zd_count | 466 ms | 1310 ms | 12 |
| zd_filter | 1460 ms | 2280 ms | 12 |
| dbx_count | 605 ms | 1020 ms | 12 |
| dbx_group | 601 ms | 680 ms | 12 |
| x_selective | 6780 ms | 16130 ms | 12 |
| x_full | 6300 ms | 15020 ms | 12 |
| x_sfdc_zd | 855 ms | 1570 ms | 12 |
| x_sfdc_dbx | 1240 ms | 1410 ms | 12 |

Single-source queries keep their latency under 4 clients. The cross-catalog joins double at
the median and reach 15 to 16 s at P95, because four transfers of 200,000 to 290,000 rows run
against the same warehouse at once ([B6](bottleneck-analysis.md#b6-concurrency-on-cross-catalog-joins)).
No baseline with 4 clients was taken before the change for this query set; only `zd_count`
changed path, and it went from 5.96 s alone to 0.47 s with 4 clients.

## What limits a query here

| Limit | Evidence |
| --- | --- |
| Remote source latency | 13% to 99% of elapsed time is reading rows; for warehouses most of the rest is around the statement |
| Trino processing | CPU 0.3% to 8% of elapsed time |
| Network bandwidth | 7.5 MB in 0.55 s for the largest result: not a limit |
| Memory | 45 MB peak of 11.8 GB |
| Queueing | 0 to 1 ms |

## Configuration

One setting is supported by evidence: `optimizer.default-filter-factor-enabled=true` halves
`x_selective` and doubles `x_full` in this run. It stays a decision for the operator.
No other configuration change is recommended.
