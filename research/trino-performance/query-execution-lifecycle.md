# Query execution lifecycle

One query traced through every stage, with what was measured at each. The numbers are the warm
P50 of the baseline unless stated.

| Stage | What happens | Measured | Blocking? |
| --- | --- | --- | --- |
| Workbench submit | `POST /ui/api/statement` with the session headers | part of the 4 to 9 ms between server and client totals | no |
| Dispatch, queue | Resource group admits the query | 0 to 1 ms | no |
| Parse, analyse | Table handles and columns through `CachingJdbcClient` or the Salesforce metadata cache | included in planning | cold: one or more requests to the source |
| Plan, optimize | Pushdown rules call the connector (`applyFilter`, `applyAggregation`, `applyLimit`, `applyTopN`); join order from statistics | 4 to 36 ms warm; 1.48 s cold for Databricks | cold: statistics statement per table |
| Schedule | One split per table scan | not visible, under 1 ms | no |
| Scan | Connector sends one statement or request and streams rows into pages | 60% to 99% of the total | yes, on the source |
| Operators | Filter that was not pushed, join, aggregation, sort | CPU 2 to 480 ms | no |
| Exchange | Between stages on the same node | no network; at most 45 MB held | no |
| Result | Pages to the client through `nextUri` | 87,000 rows: 0.55 s between first and last row | client pace |
| Workbench parse and render | `parseResults`, store update, grid | 13 ms per 10,000 rows before, 4 ms after | main thread |

## Time to first row and total

| Query | Queued | First row (client) | Total (client) | Execution | Blocked | P99 |
| --- | --- | --- | --- | --- | --- | --- |
| sfdc_limit | 0 ms | 197 ms | 201 ms | 189 ms | 0 ms | 281 ms |
| sfdc_count | 0 ms | 141 ms | 149 ms | 137 ms | 0 ms | 165 ms |
| sfdc_filter | 0 ms | 249 ms | 249 ms | 235 ms | 0 ms | 347 ms |
| sfdc_nonselective | 0 ms | 229 ms | 238 ms | 226 ms | 0 ms | 854 ms |
| sfdc_group | 0 ms | 241 ms | 246 ms | 234 ms | 3520 ms | 378 ms |
| sfdc_topn | 0 ms | 266 ms | 271 ms | 260 ms | 3980 ms | 566 ms |
| sfdc_join | 0 ms | 310 ms | 320 ms | 301 ms | 10430 ms | 328 ms |
| zd_limit | 0 ms | 4983 ms | 4989 ms | 4980 ms | 49430 ms | 5720 ms |
| zd_count | 0 ms | 5968 ms | 5972 ms | 5950 ms | 57940 ms | 6220 ms |
| zd_filter | 0 ms | 1413 ms | 1420 ms | 1400 ms | 1360 ms | 2680 ms |
| zd_group | 0 ms | 6768 ms | 6782 ms | 6750 ms | 112800 ms | 7050 ms |
| zd_topn | 0 ms | 5305 ms | 5309 ms | 5300 ms | 99600 ms | 6460 ms |
| zd_scan_1k | 0 ms | 5659 ms | 5663 ms | 5650 ms | 55420 ms | 7040 ms |
| dbx_limit | 0 ms | 604 ms | 945 ms | 929 ms | 329 ms | 1010 ms |
| dbx_count | 0 ms | 506 ms | 837 ms | 821 ms | 251 ms | 877 ms |
| dbx_group | 0 ms | 541 ms | 894 ms | 877 ms | 273 ms | 957 ms |
| dbx_topn | 0 ms | 506 ms | 829 ms | 818 ms | 256 ms | 867 ms |
| dbx_scan_207k | 0 ms | 1800 ms | 1803 ms | 1790 ms | 58620 ms | 2040 ms |
| dbx_result_87k | 0 ms | 1470 ms | 2033 ms | 2020 ms | 269 ms | 2850 ms |
| dbx_join | 0 ms | 3792 ms | 3804 ms | 3790 ms | 79200 ms | 4410 ms |
| sf_count | 0 ms | 524 ms | 697 ms | 684 ms | 205 ms | 1080 ms |
| sf_group | 0 ms | 1159 ms | 1165 ms | 1150 ms | 18230 ms | 1220 ms |
| x_selective | 0 ms | 3634 ms | 3639 ms | 3620 ms | 137400 ms | 3820 ms |
| x_full | 0 ms | 5457 ms | 5462 ms | 5450 ms | 113400 ms | 6080 ms |
| x_sfdc_zd | 0 ms | 779 ms | 791 ms | 771 ms | 21310 ms | 821 ms |
| x_sfdc_dbx | 0 ms | 1437 ms | 1443 ms | 1430 ms | 24620 ms | 1550 ms |

"First row" and "Total" are measured by the client from the `POST`. For a query that returns one
row they are the same. For Databricks the server reports about 0.3 s more than the client needed
for the first row ([B4](bottleneck-analysis.md#b4-databricks-floor-per-statement)).
"Blocked" is `totalBlockedTime` of the query statistics, which this build reports as 0 for these
plans; the wait is visible per operator instead, as in the diagram of the architecture analysis.

## Cold and warm

| Query | Cold | Warm P50 | What the cold run adds |
| --- | --- | --- | --- |
| `dbx_limit` | 11.96 s | 0.93 s | First connection to the SQL warehouse and its metadata |
| `sf_count` | 3.00 s | 0.69 s | First Snowflake session |
| `sfdc_nonselective` | 1.32 s | 0.23 s | Describe of the object |
| `zd_count` | 6.60 s | 5.96 s | Little: the driver's time dominates |

"Cold" is one run after `flush_metadata_cache`, so it is one sample and is not compared between
builds. Warehouse start-up (a stopped Databricks warehouse) was not triggered on purpose and is not in these numbers.
