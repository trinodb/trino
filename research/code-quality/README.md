# Code quality review: CData connector, Databricks connector, SQL workbench

Scope: `plugin/trino-cdata`, `plugin/trino-databricks`, and the SQL workbench in
`core/trino-web-ui/src/main/resources/webapp/src/workbench`. Reviewed on the branch
`cdata-universal-connector`.

## Audit

Written before any code was changed. Severity is the impact on a user or operator, not the size
of the fix. "Fixed" is filled in by the [Changes](#changes) section.

### Connectors

The two connectors are thin layers on `trino-base-jdbc`, which already provides connection
handling, cancellation, retries of opening a connection, metadata caching and query generation.
No defect of high or medium severity was found in them.

| # | File | Issue | Severity | Existing cost | Proposed cost | Recommendation |
| --- | --- | --- | --- | --- | --- | --- |
| J1 | `DatabricksClient.getTableStatistics` | Opens a connection and runs `DESCRIBE TABLE EXTENDED` for every table of every query that is planned, unless the metadata cache is on. Measured: 0.55 to 0.6 s per table | Medium | One warehouse round trip per table per query | One per table per `metadata.cache-ttl` | No code change. Base JDBC caches statistics when `metadata.cache-ttl` is set, as the local catalogs do. Say so in the connector documentation |
| J2 | `DatabricksClient.baseTypeName` | `String.replaceAll` compiles a regular expression on every call. Called per column for every pushdown decision and every column listing | Low | O(columns), 85 ns each | O(columns), 54 ns each | Precompiled `Pattern` |
| J3 | `CDataOAuthTokenProvider.getToken` | `synchronized` across the HTTP request. While the token endpoint is down, each waiting query makes its own request in turn, each up to 30 s | Low | N waiting queries wait up to N × 30 s | N × 30 s, or 30 s with a short failure cache | Not changed. A failure cache adds state for a case that the 30 s timeout already bounds per query. Listed under remaining risks |
| J4 | `CDataConnectionFactory.redact` | Every value of `cdata.connection-properties` is treated as a secret. A short value such as `true` is also replaced in driver messages | Low | Cosmetic | | Not changed. Redacting too much is the safe side |
| J5 | `DatabricksClient.getTableStatistics` | The statement has no timeout, so planning waits for a warehouse that is starting | Low | Unbounded wait in planning | | Not changed. The query itself would wait for the same warehouse |
| J6 | `DatabricksClient.topNFunction` | Found while verifying the changes, not by reading. `ORDER BY ... LIMIT` was pushed down as `OFFSET 0 ROWS FETCH NEXT n ROWS ONLY`, which Databricks SQL rejects, so every such query on a Databricks table failed with a syntax error. The H2 stand-in of the pushdown tests accepts that clause, so the tests passed | High | Query fails | Query runs, sort and limit in Databricks | Render `ORDER BY ... LIMIT n` |

Checked and found correct: identifier quoting and its rejection of `]` in the CData dialect,
bounded expansion of ranges into `IN` lists (at most 100 values), read-only access control on
both connectors, redaction of secrets in connection failures, driver class loading restricted to
the `cdata.jdbc` namespace, closing of statements when setting the fetch size fails, and the
decision not to open a connection at start-up.

### SQL workbench

| # | File | Issue | Severity | Existing cost | Proposed cost | Recommendation |
| --- | --- | --- | --- | --- | --- | --- |
| W1 | `metadataCache.ts` | A table whose access check fails for a passing reason (warehouse suspended, token expired, rate limit) is recorded as not queryable, hidden, and now saved without expiry | High | Wrong until the user refreshes | Wrong for at most 5 minutes | Do not save refusals, and expire them after 5 minutes whatever the cache lifetime is |
| W2 | `store.ts`, `Workbench.tsx` | After logout, the next user of the same browser sees the previous user's result rows, tabs, history, saved queries and cached metadata | High | | | Record the owner of the stored state, and reset all of it when another user opens the workbench |
| W3 | `sql.ts` `quoteIdentifier` | Reserved words are not quoted. A table named `order` fails its access check with a syntax error and is hidden; preview, describe and generated queries fail | Medium | | | Quote reserved words |
| W4 | `ResultGrid.tsx` `compare` | Sorting orders decimal values wrongly (`1.5` before `1.25`, `-10` after `-5`), and builds a collator for every comparison. Measured: 4.0 s for 100,000 rows | Medium | O(R log R) × a collator each | O(R log R) × a number comparison | Compare numeric text as numbers, and share one collator |
| W5 | `QueryArea.tsx` | Preview data cancels a query that is running in the open tab | Medium | | | Open the preview in a new tab while the tab is running |
| W6 | `metadataCache.ts` `save` | The whole cache is serialised and written on every answer. Measured for one schema of 500 tables: 501 writes, 5.9 MB | Medium | O(N × E) for N answers and E entries | O(E) per burst | Coalesce writes, and write on page hide |
| W7 | `metadataCache.ts` `load` | Eviction is first-in first-out, so the catalog and schema lists go first and are fetched again on every reload once 2,000 entries exist | Medium | | | Least recently used |
| W8 | `store.ts` `closeTab` | A tab closed while its query runs gets its run, with all rows, written back to the store, where it stays until the page is closed | Medium | Up to the row limit leaked per closed tab | None | Forget the controller when the tab closes |
| W9 | `store.ts` | A statement with a leading comment (`-- note` then `CREATE TABLE`) does not clear the metadata cache, which is now permanent. `GRANT` and `REVOKE` do not clear it either | Medium | | | Skip leading comments, and include privilege statements |
| W10 | `statementClient.ts` | One network error while fetching results fails the query and cancels it on the server. Only HTTP 502, 503 and 504 are retried | Medium | | | Retry a failed `GET` the same bounded number of times |
| W11 | `metadataCache.ts`, `store.ts` | The cache lifetime is applied when an entry is loaded, so a later change of the setting is ignored. A lifetime of exactly 5 minutes is rewritten to 0 on every page load | Low | | | Record when an entry was loaded and apply the lifetime when it is read. Migrate the old default once |
| W12 | `sql.ts` `isDestructive` | `EXPLAIN ANALYZE INSERT ...` runs the statement without the confirmation prompt | Low | | | Look past `EXPLAIN ANALYZE` |
| W13 | `QueryArea.tsx` `append` | When the tab ends in a line comment, the `;` added before a preview lands inside the comment. On a model with Windows line ends the error marker is one line off | Low | | | Put the `;` on its own line in that case, and derive the position from line numbers |
| W14 | `ResultGrid.tsx` | The grid is rendered again whenever anything in the store changes, for example each saved keystroke | Low | (visible rows + 24) × columns cells per store change | None unless its own data changes | `memo` |
| W15 | `Explorer.tsx` | Turning on the access check hides all tables of schemas that are already open, until they are refreshed | Low | | | Not changed. Listed under remaining risks |
| W16 | `ResultGrid.tsx`, `xlsx.ts` | JSON export keeps one of several columns with the same name. A very large Excel export fails without a message | Low | About five copies of the result in memory | | Not changed. Listed under remaining risks |
| W17 | `sql.ts` `toCsv` | Cells that start with `=`, `+`, `-` or `@` are written as they are, which a spreadsheet program reads as a formula | Low | | | Not changed: prefixing changes the exported data. Listed under remaining risks |
| W18 | `metadataCache.ts` | Two browser tabs write the same storage key, and the last one wins | Low | | | Not changed. Listed under remaining risks |
| W19 | `completion.ts` | Typing `name.` for a name that is not a catalog or schema sends lookups that cannot succeed | Low | Up to 2 statements per `.` | None | Not changed. Listed under remaining risks |

Checked and found correct: the result polling loop (no busy polling, the abort signal reaches
every request, the submitting `POST` is never repeated, a query is cancelled on the server when
reading stops early), result rows are appended to one array without copying, the row limit is
enforced with at most one page of overshoot, the result grid and the explorer tree render only
the visible rows, server text is never rendered as HTML, no credential is stored in the browser,
and statement splitting handles strings, quoted identifiers and comments.

## Changes

Each change is small and independent. Fourteen of the nineteen workbench findings and two of the
six connector findings were fixed; the rest are under [Remaining risks](#remaining-risks) with
the reason.

| # | Change | Files |
| --- | --- | --- |
| J1 | Documented the cost and the cache setting | `docs/src/main/sphinx/connector/databricks.md` |
| J2 | Precompiled the type name pattern | `DatabricksClient.java` |
| J6 | `ORDER BY ... LIMIT` is sent as `ORDER BY ... LIMIT n` | `DatabricksClient.java` |
| W1 | A refusal is not saved, and is checked again after 5 minutes | `metadataCache.ts` |
| W2 | The stored state records its owner. Another user gets empty tabs, history, saved queries, favorites, recent tables, results and metadata. The workbench is not shown until that is done | `store.ts`, `Workbench.tsx` |
| W3 | Reserved keywords are quoted | `sql.ts` |
| W4 | Numeric text is compared as numbers, with one shared collator for the rest | `sql.ts`, `ResultGrid.tsx` |
| W5 | Preview opens a new tab while the open tab runs a query | `QueryArea.tsx`, `Workbench.tsx`, `Explorer.tsx` |
| W6 | Answers are written together, 250 ms after the first of a burst, and when the page is hidden | `metadataCache.ts`, `Workbench.tsx` |
| W7 | Eviction drops the entry least recently used | `metadataCache.ts` |
| W8 | Closing a tab forgets its request, so the cancelled run is not written back | `store.ts` |
| W9 | Leading comments are skipped, and `GRANT`, `REVOKE` and `DENY` clear the cache too | `store.ts`, `sql.ts` |
| W10 | A result request that gets no response is repeated up to 4 times with the existing backoff. The submitting request is still never repeated | `statementClient.ts` |
| W11 | An entry records when it was loaded, and the lifetime is applied when it is read. The old default is migrated once, by the version of the stored state | `metadataCache.ts`, `store.ts` |
| W12 | `EXPLAIN ANALYZE` of a writing statement asks for confirmation | `sql.ts` |
| W13 | The separator goes on its own line after a line comment, and the position is counted in lines | `QueryArea.tsx` |
| W14 | The result grid is memoized | `ResultGrid.tsx` |

No dependency was added, and no configuration property or stored format that a user relies on
was removed. Metadata that an earlier build saved is read by the new one.

## Measurements

Measured on an Apple Silicon laptop. The scripts are not part of the repository; each is a loop
around the function named.

| What | Before | After |
| --- | --- | --- |
| W6: writes to browser storage when one schema of 500 tables is expanded with access checks | 501 writes, 5.87 MB | 1 write, 0.03 MB |
| W4: sorting 100,000 decimal values in the result grid | 3,644 to 3,978 ms, wrong order (`-0.06` first) | 95 ms, correct order (`-999.98` first) |
| W4: sorting 100,000 text values | 3,382 to 3,429 ms | 130 ms |
| J2: `baseTypeName`, per call (2 million calls, last of 6 rounds, JDK 25) | 84 to 86 ns | 53 to 55 ns |
| J6: `SELECT ... GROUP BY 1 ORDER BY 1 LIMIT 2` and `ORDER BY a DESC NULLS LAST, b LIMIT 3` on a Databricks table | Fail: `PARSE_SYNTAX_ERROR at or near 'ROWS'` | Return rows, fully pushed down |
| J1: planning a query on a Databricks table, statistics read from the warehouse | 562 and 606 ms (two tables) | 1 to 2 ms once cached by `metadata.cache-ttl` |

J2 saves about 30 ns per column per planning step. It is correct to do, but no query gets
measurably faster from it. J1 is not a code change: the second number is what the existing cache
gives, and what the local catalog files already configure.

The workbench storage numbers come from a counting stand-in for `localStorage`. A real browser
adds the cost of each write, which the stand-in does not have, so the real gain is larger.

## Test coverage

Workbench, `bun test`: 31 tests pass, 6 of them new, and 3 existing ones extended.

| New or extended test | Covers |
| --- | --- |
| `orders result values` | W4: decimals, negative numbers, integers beyond 2^53, nulls, natural order of text |
| `detects destructive statements` (extended) | W12 |
| `quotes identifiers and escapes CSV` (extended) | W3 |
| `saves answers and restores them without asking again` (extended) | W6: nothing is written before the flush, one write holds all answers |
| `applies the lifetime when an entry is read, and drops the least recently used entry` | W7, W11 |
| `does not keep a refusal for long, and does not save it` | W1 |
| `repeats a result request that got no response, but not the submission` | W10 |
| `keeps no result for a tab that is closed while its query runs` | W8 |
| `gives another user a clean state` | W2 |

Lint, formatting and the TypeScript build pass.

Connectors: `TestDatabricksClient`, `TestDatabricksConfig`, `TestDatabricksPlugin` and
`TestDatabricksPushdown` pass (23 tests), and `airstyle:format` leaves the changed files as they
are. `TestDatabricksClient.testTopNIsRenderedWithLimit` is new and covers J6. `TestDatabricksClient.testTypeMapping` and `testTypesReadAsText` already cover the type
names that J2 parses, so no test was added for it.

Not covered by a test:

- W5, W13 and W14 are in React components that hold a Monaco editor. W5 and W13 were checked by
  hand in the running workbench: a preview while the tab ran a query opened a new tab and left
  the query running, and a preview after a line comment put the separator on its own line. W14
  has no check beyond the build.
- Leaving the workbench page cancelled its running query (`USER_CANCELED` in
  `system.runtime.queries`), and state saved by the earlier build was migrated and kept.
- The new tests were written after the fixes. They were not run against the code before the
  fixes, so they are known to pass now, not known to have failed before. The exception is the
  storage test, which failed during development on a real defect: an entry saved as never
  expiring was restored as expired.
- The CData connector was not changed, and its tests were not run in this review.
- `TestDatabricksConnectorTest` needs a SQL warehouse and was not run.

## Remaining risks

Workbench:

- **W2 is not a security boundary.** The state is reset when another user opens the workbench.
  Until then it stays in the browser's storage, where anyone with access to the browser profile
  can read it. State saved before this change has no owner and is adopted by the first user who
  opens the workbench.
- **W15.** Turning on "only show tables I can query" hides the tables of schemas that are already
  open until those schemas are refreshed.
- **W16.** JSON export keeps one of several columns with the same name. An Excel export holds
  about five copies of the result in memory, and a very large one fails without a message.
- **W17.** CSV export writes cells that start with `=`, `+`, `-` or `@` unchanged. Opened in a
  spreadsheet program, such a cell from untrusted data is read as a formula.
- **W18.** Two browser tabs share the saved metadata, and the tab that writes last wins. A table
  dropped in one tab can reappear in the explorer after a reload.
- **W19.** Autocomplete after `name.` sends lookups for names that are not catalogs or schemas.
- **Statement splitting** cuts the body of an SQL routine (`BEGIN ... END`) at its semicolons, so
  such a statement cannot be run from the cursor. Select it and run the selection.
- **The memory limit of a result** counts the bytes of the response text. The parsed rows take
  several times that, and each open tab keeps its last result.

Connectors:

- **J3.** While an OAuth token endpoint is down, queries on a CData catalog wait for the token one
  after another, each up to 30 seconds.
- **J5.** Planning a Databricks query waits for a warehouse that is starting.
- **One identity per catalog.** Both connectors run every query as the configured identity. Trino
  access control must restrict who may use the catalog.
- **The Databricks driver** is a shaded JAR that was not scanned for known vulnerabilities, and its
  usage telemetry was not reviewed.
- **Databricks pushdown** was verified against a real warehouse only for filters, limits, sort
  with limit, a grouped count, and a join with Snowflake. The pushdown tests run on an H2
  stand-in, which is how J6 went unnoticed. Other SQL the connector generates, such as joins and
  the less common aggregate functions, can hide the same kind of defect until it runs on a
  warehouse.
