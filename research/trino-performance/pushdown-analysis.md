# Pushdown analysis

Read from `EXPLAIN` of the benchmark queries on the running stack, and from the code where a
plan cannot show it. "Rows read" is `physicalInputPositions` of the query.

## Matrix

| | Salesforce | Databricks | Snowflake | CData (Zendesk) |
| --- | --- | --- | --- | --- |
| Projection (only needed columns) | yes | yes | yes | yes |
| Filter, numbers and booleans | yes | yes | yes | yes; small ranges become `IN`, at most 100 values |
| Filter, text equality and `IN` | yes, checked again by Trino | yes | yes, checked again by Trino | yes, checked again by Trino |
| Filter, text range, `LIKE` | no | range yes | no | no |
| Filter, date and timestamp | yes | yes | yes | no (the driver renders times in the machine's zone) |
| Filter, real and double | yes | yes | yes | no (NaN and infinity handling of the driver is not documented) |
| `LIMIT` | yes | yes, guaranteed | yes, guaranteed | yes, Trino keeps its own |
| `count(*)` without grouping | yes, 1 row read | yes, 1 row read | yes, 1 row read | **yes since this audit**, 1 row read; 1,040 before |
| Other aggregates, `GROUP BY` | not in the measured plan | yes, 959 rows read for 959 groups | not when grouping by text: 86,814 rows read for 959 groups | no, on purpose ([B3](bottleneck-analysis.md#b3-other-aggregates-and-top-n-on-cdata-stay-in-trino)) |
| Top-N | sent according to the code, not guaranteed: the plan keeps `TopN` in Trino, 155 rows read | yes | not on text | no |
| Join in the same catalog | no | possible, off by default | not possible even when enabled | no |
| Dynamic filter from another table | yes (plan shows `dynamicFilters` on the Contact scan) | yes, 244 rows instead of 207,122 when the join side is right | yes | only on columns with pushdown |

## Plans that show it

```
SELECT count(*) FROM zendesk.zendesk.tickets                              -- after B1
  TableScan[table = zendesk:Query[SELECT count(*) AS [_pfgnrtd_0] FROM [CData].[Zendesk].[Tickets]]]

SELECT status, count(*) FROM zendesk.zendesk.tickets GROUP BY status       -- stays in Trino
  Aggregate[FINAL] ─ Aggregate[PARTIAL] ─ TableScan[... columns=[Status]]

SELECT id, name, billingcountry FROM salesforce.default.account WHERE billingcountry = 'USA'
  ScanFilter[table = salesforce:Account WHERE BillingCountry = 'USA', filterPredicate = (billingcountry = 'USA')]

SELECT a.name, count(*) FROM salesforce.default.contact c JOIN salesforce.default.account a ON c.accountid = a.id GROUP BY a.name
  InnerJoin[distribution = PARTITIONED, dynamicFilterAssignments = {id -> #df}]
    ScanFilter[table = salesforce:Contact, dynamicFilters = {accountid = #df}]
    TableScan[table = salesforce:Account]
```

The Salesforce filter is in the SOQL and is also kept as `filterPredicate`: SOQL compares text
without regard to case, Trino does not, so Trino checks the rows again. That is correct, and
costs nothing measurable (0 to 230 rows).

## Remote statement against Trino SQL

| Trino | Sent to the source | Same meaning? |
| --- | --- | --- |
| `count(*)` on CData | `SELECT count(*) AS [alias] FROM [CData].[Zendesk].[Tickets]` | yes: 1,040 both ways, checksum equal |
| `count(*) WHERE id > 1100` on CData | `SELECT count(*) ... WHERE [Id] > 1100`, 1 row read | yes |
| `count(*) WHERE status = 'open'` on CData | rows with `[Status] = 'open'`, counted by Trino after its own check | yes: 464 |
| `... LIMIT 100` on CData | `... LIMIT 100`, and Trino limits again | yes |
| Databricks top-N | `ORDER BY ... LIMIT n` with explicit `NULLS FIRST/LAST` | yes (fixed earlier, J6) |

`count(*) WHERE id > 1100` took 5.5 s on the live stack after the change. The count is pushed
with the filter and one row comes back, but Zendesk has no count for an id range, so the driver
reads the tickets itself (the probe needed 6.6 s to return those rows). No gain and no loss in
time for this shape; the rows are no longer transferred to Trino.

## Not pushed although possible, and why it is left

- **Snowflake `GROUP BY` and top-N on text**: upstream behaviour, because the collation of a
  Snowflake column can be case-insensitive. Pushing it would change results on such columns.
- **Salesforce filter with more than 100 values**: not pushed at all
  (`SalesforceQueryBuilder.java:200`). A range that covers the values could be pushed for exact
  columns. Not done here: no large live object to measure it on. Recommendation R3.
- **Join pushdown on Databricks**: exists, off by default as in every JDBC connector, because a
  join on the source can be slower than a dynamic filter. Not changed.

Nothing was pushed that was measured to be slower or that can change a result.
