# Trino performance audit: Salesforce, Databricks, Snowflake, CData, SQL workbench

End-to-end audit of where queries spend their time on the local stack of `docker/cdata`, what was
changed, and what the changes measured. Every number here was measured on 2026-12-28 against the
live sources of that stack, unless a line says it comes from an earlier report or from reading code.

It continues two earlier reports and does not repeat them:
[`research/query-performance`](../query-performance/README.md) (join order, lazy connections, Profile tab)
and [`research/salesforce/testing`](../salesforce/testing/README.md) (simulated scans up to 1,000,000 records).

## Result

| | Before | After | Where |
| --- | --- | --- | --- |
| `SELECT count(*)` on a CData table (Zendesk tickets, 1,040 rows), warm P50 | 5.96 s | 0.43 s | [B1](bottleneck-analysis.md#b1-cdata-count-read-every-row) |
| Rows read from the source for that query | 1,040 | 1 | |
| Workbench: parsing one result page (10,000 rows × 10 columns, 573 kB) | 13.2 ms | 3.9 ms | [F2](frontend-performance-review.md) |
| Workbench: five filter keystrokes on a sorted grid of 100,000 rows | 1,383 ms | 60 ms | [F3](frontend-performance-review.md) |
| Results of all 26 benchmark queries | | identical checksums | [Regression report](regression-test-report.md) |

Other queries did not get faster, and the reports say so. The largest remaining costs are outside
Trino: the CData Zendesk driver needs about 5 s for the first page of tickets whatever the `LIMIT`
([B2](bottleneck-analysis.md#b2-the-zendesk-driver-reads-a-full-page-before-the-first-row)), and a
Databricks statement has a floor of about 0.5 s plus 0.3 s after the last row
([B4](bottleneck-analysis.md#b4-databricks-floor-per-statement)).

## What was changed

1. `plugin/trino-cdata`: `count(*)` without grouping is pushed down to the driver.
2. SQL workbench (`core/trino-web-ui/.../workbench`): result pages are parsed without a reviver
   unless they can contain a large integer; sorting is kept apart from filtering; grid rows are
   memoized; the editor options and the result columns keep their identity between pages; the
   plan graph is laid out once per profile, not once per selection.
3. `research/query-performance/bench.py`: `--queries`, time to first row, queued and blocked time, P99.

Nothing was changed in `trino-main`, the SPI, the optimizer, or the Salesforce, Databricks and
Snowflake connectors. Their findings are in [optimization-recommendations.md](optimization-recommendations.md)
with the reason each one was not implemented here.

## What was not measured

- **Several workers.** The stack is one node that is coordinator and worker. Skew, exchange
  between nodes and worker utilisation could not be measured ([distributed-execution-analysis.md](distributed-execution-analysis.md)).
- **Large Salesforce data.** The live organization has 155 to 230 records per object. Large scans
  were measured earlier against a simulated server only.
- **Rendering in a browser.** The workbench changes were measured as functions under `bun`, not as frames in a browser.
- **The branch `cdata-workbench`** no longer exists; its commits are in `dataos-main`. The audit ran on the branch `salesforce`, which contains them.

## Files

| File | Content |
| --- | --- |
| [architecture-analysis.md](architecture-analysis.md) | Components and the diagram with measured times |
| [query-execution-lifecycle.md](query-execution-lifecycle.md) | Each stage of one query, with its measured share |
| [bottleneck-analysis.md](bottleneck-analysis.md) | B1 to B7: cause, evidence, fix, before and after |
| [connector-performance-review.md](connector-performance-review.md) | Code review per connector |
| [pushdown-analysis.md](pushdown-analysis.md) | What each connector pushes down, from plans and code |
| [time-space-complexity-review.md](time-space-complexity-review.md) | Complexity of the hot paths |
| [jvm-memory-analysis.md](jvm-memory-analysis.md) | Heap, garbage collection, flight recording |
| [distributed-execution-analysis.md](distributed-execution-analysis.md) | Join distribution, dynamic filters, concurrency |
| [frontend-performance-review.md](frontend-performance-review.md) | SQL workbench |
| [performance-baseline.md](performance-baseline.md) | Numbers before |
| [performance-after-optimization.md](performance-after-optimization.md) | Numbers after, and the noise between runs |
| [optimization-recommendations.md](optimization-recommendations.md) | What to do next, in order |
| [regression-test-report.md](regression-test-report.md) | Tests and checks that were run |
| [queries.json](queries.json), [results/](results) | Benchmark queries and raw results |

## Reproduce

```
python3 ../query-performance/bench.py --queries queries.json --label baseline --runs 5 --out results/baseline.json
python3 ../query-performance/bench.py compare results/baseline.json results/after.json
```

The queries are read-only. They use the tables of this stack; other data needs other queries.
