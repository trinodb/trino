# Regression test report

## Result correctness

`bench.py` computes an order-insensitive SHA-256 of every result. All 26 queries have the same
checksum in `baseline.json` and `after.json`, and each query returned the same checksum in all
of its warm runs ("Same result: yes" in the comparison). The four cross-catalog queries also
have the same checksum with `default_filter_factor_enabled=true`.

## Unit and connector tests

| Module | Command | Result |
| --- | --- | --- |
| `plugin/trino-cdata` | `./mvnw -f plugin/trino-cdata/pom.xml clean install -Dair.check.skip-all=true` in `eclipse-temurin:25-jdk` | 40 run, 0 failures, 4 skipped (they need a live account) |
| SQL workbench | `bun test src/workbench` | 68 pass, 0 fail |
| SQL workbench | `bun x eslint --max-warnings 0 src/workbench`, `bun x prettier --check`, `bun x tsc -b` | clean |

New or changed tests:

- `TestCDataConnector.testAggregationOrderByAndJoinRunInTrino`: `count(*)` is pushed, alone and
  with a filter the driver applies exactly; it is not pushed with a text filter that Trino checks
  again; `count(column)` and `max` are not pushed; `GROUP BY` is not pushed. Each case checks the
  result and the statement sent to the driver.
- `workbench.test.ts`: a page without a large integer parses to the same values on the fast path.

`airstyle:format` was run on `plugin/trino-cdata`.

## Pushdown correctness on the live source

| Query | Before | After |
| --- | --- | --- |
| `count(*)` tickets | 1,040 | 1,040, plan shows `Query[SELECT count(*) ...]` |
| `count(*)` users | 179 | 179 |
| `count(*) WHERE status = 'open'` | 464 | 464, still counted by Trino |
| `status, count(*) GROUP BY status` | 4 groups | same checksum, still in Trino |

## Concurrency, cancellation, failure

- 4 clients × 3 runs on 15 queries: all completed, all results stable (`after-c4.json`).
- The existing `TestCDataConnector` cases for an expired OAuth token, HTTP 429 and cancelling a
  slow statement use `count(*)`; they now run through the pushed statement and pass.
- Cancellation in the workbench was not changed and not tested again in a browser.

## Memory

Heap in use 191 MB of 16.8 GB during the run; peak query memory unchanged (45 MB at most).

## Not run

- Tests of `trino-salesforce`, `trino-databricks`, `trino-snowflake`, `trino-base-jdbc`: no file of theirs was changed.
- The live CData tests (`TestCDataLiveDriver`, `TestCDataZendeskIntegration`): they need credentials in the build container.
- A browser session of the workbench with the changes: the running image still serves the previous web UI. Only the CData plugin jar was replaced in the container.
- Several workers; the full CI of the repository.

## State of the running stack

The container `cdata-trino-1` runs the rebuilt CData plugin (copied in, then restarted). The
image is unchanged; `make image` in `docker/cdata` makes it permanent.
