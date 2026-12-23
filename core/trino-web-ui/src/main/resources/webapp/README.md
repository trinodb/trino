# Web UI

This directory contains the default Trino Web UI. The legacy Web UI is served
from `webapp-legacy` and remains available at `/ui/legacy`.

## Building the Web UI

1. Run the `WebUiQueryRunner` class. This starts a minimal development server
   configured with the Web UI.

2. Install dependencies:

```
$ cd core/trino-web-ui/src/main/resources/webapp
$ bun install
```

3. Run the frontend in development mode. This enables Hot Module Replacement,
   providing instant updates without reloading the page or losing application
   state.

```
$ bun run dev

VITE v7.1.7  ready in 100 ms

➜  Local:   http://localhost:5173/ui
➜  Network: use --host to expose
➜  press h + enter to show help
```

## SQL workbench

The SQL workbench is served at `/ui/workbench` by the same application and the
same bundle. `App.tsx` renders it instead of the monitoring layout when the
page path ends in `/workbench`, and loads its code lazily. In development mode
it is available at `http://localhost:5173/ui/workbench`.

The code is in `src/workbench`:

| File | Responsibility |
| --- | --- |
| `statementClient.ts` | Trino client protocol: submit, follow `nextUri`, cancel, retries, session headers |
| `metadataCache.ts` | Bounded, expiring cache of metadata lookups (catalogs, schemas, tables with types, columns, table access) that shares in-flight requests |
| `store.ts` | Tabs, saved queries, favorites, history, layout and settings persisted in local storage; query execution and limits |
| `sql.ts` | Statement splitting, destructive statement detection, identifier quoting, CSV |
| `completion.ts` | Monaco completion provider backed by the metadata cache |
| `Workbench.tsx` | Top bar with cluster status and theme, collapsible and resizable sidebar, settings |
| `QueryLists.tsx` | Searchable saved queries and query history |
| `Explorer.tsx`, `explorerTree.ts` | Virtualized catalog, schema, table and column tree with context menus, favorites and recent tables; hides tables that cannot be queried |
| `QueryArea.tsx`, `Splitter.tsx` | Query tabs, editor, toolbar, keyboard shortcuts, and the resizable, collapsible results |
| `ResultsPanel.tsx`, `ResultGrid.tsx` | Result tabs, result states, and the virtualized result grid with column resizing and exports |
| `PlanView.tsx`, `plan.ts` | Stages and operators of `EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON)` |
| `xlsx.ts` | Excel export without a spreadsheet dependency |

### How statements run

The browser holds only the Web UI session cookie, which the client protocol
endpoint `POST /v1/statement` does not accept. The workbench therefore submits
statements to `POST /ui/api/statement` (`UiStatementResource`), which
authenticates the request like every other Web UI resource and hands it to the
same `QueuedStatementResource` every client uses. The response is a regular
client protocol response. The workbench then follows `nextUri` to
`/v1/statement/queued/...` and `/v1/statement/executing/...`, and cancels with
`DELETE` on the current `nextUri`, exactly as other clients do.

No query runs with more privileges than the logged-in user has, and no
credentials reach the frontend code or local storage. The submission endpoint
requires the `X-Trino-Workbench` header, which a browser cannot add to a
cross-site request, as protection against cross-site request forgery.

### Tests

`bun test` runs the unit tests in `src/workbench/workbench.test.ts` and the
component tests in `src/workbench/components.test.tsx`. Component tests render
to markup and assert what each state shows, so they need no browser. The server
side of the lifecycle (discovery, execution, paging, cancellation, errors,
access control, plans) is covered by `TestUiStatementResource` and `TestWebUi`
in `trino-main`. There is no browser-driven end-to-end suite.
