# Integration

## Federation, live

Accounts were joined with a table of each other catalog on a row number, which gives a known number of rows.

| Other table | Its rows | Joined rows | Expected | Left join | Seconds | Result |
|---|---|---|---|---|---|---|
| `databricks.telemetry.customer` | 50 | 50 | 50 | [205, 50] | 1.88 | PASS |
| `snowflake.public.device` | 86814 | 205 | 205 | [205, 205] | 1.46 | PASS |
| `zendesk.zendesk.brands` | 1 | 1 | 1 | [205, 1] | 1.08 | PASS |

One statement over all four sources returned `[205, 50, 205, 1]`, as expected. The Zendesk catalog uses the CData connector.

PostgreSQL, MySQL, Iceberg and Delta Lake: **SKIPPED**, no such catalog is configured. A join with `tpch` is part of the unit tests (`testFederation`).

## Plugin lifecycle

| Check | Result |
|---|---|
| Plugin is found and the catalog starts (`testCreateConnector`) | PASS |
| Packaged plugin loads in the server image | PASS |
| Restart with the new build; all five catalogs present | PASS |
| Wrong credentials do not prevent the start; queries fail with a clear message | PASS |
| Servers with separate worker nodes | **SKIPPED** live; one node was used |

## SQL workbench

| Step at `/ui/workbench` | Result |
|---|---|
| Catalog `salesforce` and schema `default` can be opened | PASS |
| Search finds `opportunity` and related tables after the schema is opened | PASS |
| Columns with types | PASS |
| Query with `NOT isclosed AND amount > 50000`, 10 rows (row limit of the page) | PASS |
| Explain shows `Opportunity WHERE IsClosed = false GROUP BY []` | PASS |
| Unknown column gives `COLUMN_NOT_FOUND` | PASS |
| Suggestions for table names | PASS |
| Export and cancel buttons | **SKIPPED**; cancellation was tested through the API |
