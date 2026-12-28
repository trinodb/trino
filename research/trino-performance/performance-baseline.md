# Performance baseline

Measured 2026-12-28 before any change of this audit, on the image that was running
(`484-1342-g0c5e086`), one node, live sources. One cold run after `flush_metadata_cache`, then
5 warm runs per query, one client. Raw data: [`results/baseline.json`](results/baseline.json).

## Queries

[`queries.json`](queries.json): 7 on Salesforce, 6 on CData Zendesk, 7 on Databricks, 2 on
Snowflake, 4 across catalogs. They cover a simple `SELECT ... LIMIT`, a selective and a
non-selective filter, scans of 1,040 to 206,882 rows, aggregations, top-N, joins inside and
across catalogs, and a result of 86,814 rows.

## Latency and resources

| Query | Cold | P50 | P95 | Planning | Source wait | CPU | Peak memory | Source rows | Source bytes | Physical bytes | Remote queries | Result rows |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| sfdc_limit | 330 ms | 192 ms | 281 ms | 8 ms | 161 ms | 12 ms | 46.3 kB | 100 | 64.1 kB | 48.5 kB | 1 | 100 |
| sfdc_count | 134 ms | 140 ms | 165 ms | 6 ms | 120 ms | 2 ms | 88 B | 1 | 9 B | 3 B | 1 | 1 |
| sfdc_filter | 286 ms | 236 ms | 347 ms | 9 ms | 121 ms | 5 ms | 0 B | 0 | 0 B | 0 B | 1 | 0 |
| sfdc_nonselective | 1.32 s | 228 ms | 854 ms | 6 ms | 106 ms | 5 ms | 8.8 kB | 230 | 9.1 kB | 6.9 kB | 1 | 230 |
| sfdc_group | 304 ms | 238 ms | 378 ms | 7 ms | 106 ms | 9 ms | 696 B | 155 | 3.6 kB | 2.6 kB | 1 | 6 |
| sfdc_topn | 450 ms | 262 ms | 566 ms | 7 ms | 104 ms | 8 ms | 408 B | 155 | 4.8 kB | 3.9 kB | 1 | 10 |
| sfdc_join | 530 ms | 307 ms | 328 ms | 15 ms | 227 ms | 19 ms | 1.0 MB | 435 | 14.2 kB | 11.1 kB | 2 | 100 |
| zd_limit | 4.63 s | 4.98 s | 5.72 s | 15 ms | 4.91 s | 25 ms | 236.5 kB | 100 | 137.6 kB | 0 B | 1 | 100 |
| zd_count | 6.60 s | 5.96 s | 6.22 s | 17 ms | 4.76 s | 18 ms | 88 B | 1,040 | 0 B | 0 B | 1 | 1 |
| zd_filter | 2.03 s | 1.41 s | 2.68 s | 25 ms | 1.36 s | 6 ms | 29.0 kB | 464 | 33.9 kB | 0 B | 1 | 464 |
| zd_group | 6.54 s | 6.76 s | 7.05 s | 18 ms | 5.43 s | 28 ms | 400 B | 1,040 | 10.3 kB | 0 B | 1 | 4 |
| zd_topn | 5.05 s | 5.30 s | 6.46 s | 8 ms | 4.45 s | 37 ms | 224 B | 1,040 | 14.2 kB | 0 B | 1 | 10 |
| zd_scan_1k | 5.93 s | 5.66 s | 7.04 s | 10 ms | 4.71 s | 19 ms | 120 B | 1,040 | 721.7 kB | 0 B | 1 | 1 |
| dbx_limit | 11.96 s | 933 ms | 1.01 s | 6 ms | 329 ms | 31 ms | 2.5 kB | 100 | 36.1 kB | 0 B | 1 | 100 |
| dbx_count | 1.53 s | 822 ms | 877 ms | 5 ms | 251 ms | 20 ms | 96 B | 1 | 9 B | 0 B | 1 | 1 |
| dbx_group | 1.67 s | 881 ms | 957 ms | 11 ms | 273 ms | 23 ms | 216 B | 959 | 35.2 kB | 0 B | 1 | 959 |
| dbx_topn | 1.39 s | 820 ms | 867 ms | 4 ms | 256 ms | 20 ms | 216 B | 100 | 7.9 kB | 0 B | 1 | 100 |
| dbx_scan_207k | 5.23 s | 1.80 s | 2.04 s | 16 ms | 292 ms | 95 ms | 128.4 kB | 206,882 | 5.7 MB | 0 B | 1 | 1 |
| dbx_result_87k | 3.73 s | 2.02 s | 2.85 s | 5 ms | 269 ms | 79 ms | 2.2 MB | 86,814 | 7.5 MB | 0 B | 1 | 86,814 |
| dbx_join | 6.14 s | 3.80 s | 4.41 s | 15 ms | 1.21 s | 232 ms | 17.9 MB | 157,202 | 15.7 MB | 0 B | 2 | 14 |
| sf_count | 3.00 s | 685 ms | 1.08 s | 7 ms | 205 ms | 9 ms | 96 B | 1 | 9 B | 0 B | 1 | 1 |
| sf_group | 3.44 s | 1.16 s | 1.22 s | 13 ms | 221 ms | 54 ms | 108.8 kB | 86,814 | 1017.9 kB | 0 B | 1 | 959 |
| x_selective | 5.65 s | 3.63 s | 3.82 s | 36 ms | 649 ms | 244 ms | 45.3 MB | 207,122 | 38.7 MB | 0 B | 2 | 1 |
| x_full | 9.00 s | 5.45 s | 6.08 s | 19 ms | 584 ms | 433 ms | 23.7 MB | 293,695 | 26.5 MB | 0 B | 2 | 5 |
| x_sfdc_zd | 1000 ms | 777 ms | 821 ms | 22 ms | 856 ms | 20 ms | 1.0 MB | 409 | 14.3 kB | 8.8 kB | 2 | 1 |
| x_sfdc_dbx | 2.07 s | 1.44 s | 1.55 s | 10 ms | 632 ms | 77 ms | 4.6 MB | 87,019 | 2.0 MB | 3.5 kB | 2 | 1 |

"Source wait" is `physicalInputReadTime`. "Remote queries" is the number of scan drivers.

## Queue, first row, client total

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

## Reading the baseline

- Zendesk tickets cost 5 to 7 s whatever is asked, except a pushed filter (`zd_filter`, 1.4 s).
  `LIMIT 100` and `count(*)` cost as much as a full read.
- Databricks statements have a floor of 0.8 to 0.9 s.
- Salesforce answers in 0.14 to 0.31 s on an organization with 155 to 230 records per object.
- The cross-catalog joins transfer 207,122 and 293,695 rows.
- Planning is 4 to 36 ms. Queueing is 0 to 1 ms.

## Not in the baseline

No run with several clients (taken only after the change), no large Salesforce object, no
several workers. Throughput was not measured as queries per second; latencies under 4 clients
are in [performance-after-optimization.md](performance-after-optimization.md).
