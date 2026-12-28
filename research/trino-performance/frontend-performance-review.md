# SQL workbench performance review

Sources: `core/trino-web-ui/src/main/resources/webapp/src/workbench/`. Items fixed by the
earlier review (W1 to W19) are not repeated.

## Flow

`POST /ui/api/statement` → follow `nextUri` (the server holds the request, there is no client
timer) → `parseResults` → rows appended to one array in the run store → `ResultGrid` renders the
rows in view. Cancelling sends `DELETE nextUri`. Results are never written to local storage.

## Findings

| | Finding | File | Severity | Status |
| --- | --- | --- | --- | --- |
| F1 | Rows are windowed but every cell of every visible row is rendered again on each scroll event, click and filter keystroke | `ResultGrid.tsx` | medium, high for wide tables | **fixed**: memoized `Row` |
| F2 | Every page is parsed with a JSON reviver that is called for every value | `statementClient.ts` | medium at large row limits | **fixed**: reviver only when the page contains 16 digits in a row |
| F3 | With a sort active, each filter keystroke filtered and sorted again | `ResultGrid.tsx` | medium at 100,000 rows | **fixed**: sort order kept, filter applied to it |
| F4 | Every result page made the editor apply its options again, and gave the grid a new `columns` array | `QueryArea.tsx`, `store.ts` | low | **fixed** |
| F5 | Selecting a node in the Profile graph ran the layout of the whole plan again | `ProfileView.tsx` | low to medium by plan size | **fixed** |
| F6 | The cluster status poll (5 s) renders the whole workbench again, also while the tab is hidden | `Workbench.tsx:66` | low | open |
| F7 | The Profile tab downloads the full query information twice (running and finished) and the server builds it for `/plan` again | `ProfileView.tsx:69`, `UiQueryResource.java:134` | low to medium, size not measured | open |
| F8 | Every store change writes all tabs and 200 history entries to local storage | `store.ts:283` | low | open |
| F9 | One render and one tree flatten per access-check answer: 500 per schema of 500 tables | `Explorer.tsx:132` | low | open |
| F10 | A finished DDL statement drops the metadata cache of every catalog | `store.ts:487` | low to medium | open |
| F11 | A failed metadata lookup is not cached, so autocomplete repeats it on every word | `metadataCache.ts:128` | low | open |
| F12 | While rows arrive with a sort active, every page sorts everything again | `ResultGrid.tsx` | low at the default limit of 10,000 rows | open |

## Measurements

Functions run under `bun` on the same machine, median of 7 runs (3 for the filter):

| | Before | After |
| --- | --- | --- |
| Parse one page, 10,000 rows × 10 columns, 573 kB, no large integer | 13.15 ms | 3.87 ms |
| Five filter keystrokes on a grid of 100,000 rows sorted by a text column | 1,383 ms | 60 ms |

A page that does contain a 16-digit number takes the old path, so values such as large `bigint`
stay exact (test "keeps large integers exact"; a new test covers the fast path).

F1, F4 and F5 remove renders. They were not timed: that needs a browser profile, which was not
taken. Their effect is by construction (a memoized component does not render when its props are equal).

## Backend time against frontend time

Both are already recorded per run and kept in local storage under `trino-workbench`:
`HistoryEntry.elapsedMillis` is the client's wall time, `HistoryEntry.metrics.elapsedMillis`
the server's. Their difference is network, parsing and store updates. In the benchmark the
client total is 4 to 9 ms above the server total for small results. The header shows only the
server's number; showing both in the Statistics tab is a one-line change (not made).

## Checked and fine

No polling timer; rows appended in O(n); row and byte caps enforced; a re-run aborts the
previous request; closed tabs release rows and controllers; the explorer loads one level per
expand and shares concurrent lookups; autocomplete waits 150 ms and is served from the cache;
one editor instance with one model per tab, disposed on close.
