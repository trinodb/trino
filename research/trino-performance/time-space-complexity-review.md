# Time and space complexity review

`n` rows, `c` columns, `p` result pages, `t` tables.

## Connectors

| Path | Time | Space | Note |
| --- | --- | --- | --- |
| JDBC scan (`JdbcPageSource`) | O(n·c) | one page | streams; nothing is buffered beyond a page |
| CData `count(*)` before | O(n) rows transferred, n/pagesize API requests | one page | |
| CData `count(*)` after | O(1) rows, 1 API request for Zendesk tickets | constant | B1 |
| Salesforce REST scan | O(n·c), n/2,000 requests in sequence | one response of 2,000 records as a tree | L6 |
| Salesforce Bulk scan | O(n·c), n/10,000 requests in sequence | one response of 10,000 rows as `List<String[]>` | L2 |
| Salesforce filter → SOQL | O(values), cut off at 100 | O(values) | L3: above 100 nothing is pushed, the scan becomes O(n) |
| Column listing for all tables (JDBC) | O(t) metadata calls, sequential | O(t·c) | C3 |
| Column listing for all objects (Salesforce) | O(t) describes, 8 at a time, cached 10 minutes | O(t·c), at most 10,000 entries | fixed in the earlier report |
| Statistics per table (Databricks, Snowflake) | 1 statement per table and cache period | constant | cache key is the whole table handle, so variants of a handle are separate entries |
| Type mapping per value | O(1) | Salesforce: one `BigDecimal` per integer, one parse per timestamp | L7 |

No quadratic loop was found in any connector.

## SQL workbench

| Path | Before | After |
| --- | --- | --- |
| Appending result pages | O(n) total (`rows.push`) | unchanged |
| Parsing a page | O(bytes) with a callback per value | O(bytes), native, unless the page can hold a 16-digit integer |
| Filter keystroke on a sorted grid | O(n) filter + O(m log m) sort of the matches | O(n) filter of the kept order |
| New page while a sort is active | O(n log n) per page, so O(p·n log n) | unchanged; noted as open |
| Scroll event | O(visible rows · c) components rendered | O(rows that entered the view · c) |
| Selecting a node in the plan graph | Dagre layout of the whole plan | none |
| Persisting the workbench state | O(total SQL text of tabs and 200 history entries) per change | unchanged; noted as open |

Measured: page parse 13.2 ms → 3.9 ms; five filter keystrokes on 100,000 sorted rows 1,383 ms → 60 ms.

## Engine paths on these queries

Hash join build O(build rows) memory: 45 MB for 207,122 rows when the wrong side is built (B5),
1.2 MB for 244 rows with the filter factor. Aggregations are partial plus final on one node;
their CPU is under 0.5 s in every query.
