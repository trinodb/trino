# Performance after optimization

Same queries, same sources, same day, after the CData plugin was replaced in the running
container. Raw data: [`results/after.json`](results/after.json),
[`results/after-c4.json`](results/after-c4.json), [`results/after-repeat.json`](results/after-repeat.json),
[`results/after-filter-factor.json`](results/after-filter-factor.json).

## Comparison

| Query | P50 baseline | P50 after | Change | P95 baseline | P95 after | Source rows | Source bytes | CPU | Peak memory | Same result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| sfdc_limit | 192 ms | 261 ms | +36% | 281 ms | 558 ms | 100 → 100 | 64.1 kB → 64.1 kB | 12 ms → 20 ms | 46.3 kB → 46.3 kB | yes |
| sfdc_count | 140 ms | 153 ms | +10% | 165 ms | 183 ms | 1 → 1 | 9 B → 9 B | 2 ms → 3 ms | 88 B → 88 B | yes |
| sfdc_filter | 236 ms | 332 ms | +41% | 347 ms | 480 ms | 0 → 0 | 0 B → 0 B | 5 ms → 5 ms | 0 B → 0 B | yes |
| sfdc_nonselective | 228 ms | 303 ms | +33% | 854 ms | 367 ms | 230 → 230 | 9.1 kB → 9.1 kB | 5 ms → 7 ms | 8.8 kB → 8.8 kB | yes |
| sfdc_group | 238 ms | 310 ms | +30% | 378 ms | 419 ms | 155 → 155 | 3.6 kB → 3.6 kB | 9 ms → 15 ms | 696 B → 696 B | yes |
| sfdc_topn | 262 ms | 315 ms | +20% | 566 ms | 327 ms | 155 → 155 | 4.8 kB → 4.8 kB | 8 ms → 14 ms | 408 B → 408 B | yes |
| sfdc_join | 307 ms | 525 ms | +71% | 328 ms | 1.55 s | 435 → 435 | 14.2 kB → 14.2 kB | 19 ms → 69 ms | 1.0 MB → 1.0 MB | yes |
| zd_limit | 4.98 s | 5.06 s | +2% | 5.72 s | 6.32 s | 100 → 100 | 137.6 kB → 137.6 kB | 25 ms → 25 ms | 236.5 kB → 236.5 kB | yes |
| zd_count | 5.96 s | 434 ms | -93% | 6.22 s | 446 ms | 1,040 → 1 | 0 B → 9 B | 18 ms → 3 ms | 88 B → 96 B | yes |
| zd_filter | 1.41 s | 1.60 s | +13% | 2.68 s | 2.03 s | 464 → 464 | 33.9 kB → 33.9 kB | 6 ms → 6 ms | 29.0 kB → 29.0 kB | yes |
| zd_group | 6.76 s | 6.74 s | -0% | 7.05 s | 7.45 s | 1,040 → 1,040 | 10.3 kB → 10.3 kB | 28 ms → 63 ms | 400 B → 400 B | yes |
| zd_topn | 5.30 s | 5.80 s | +9% | 6.46 s | 6.55 s | 1,040 → 1,040 | 14.2 kB → 14.2 kB | 37 ms → 66 ms | 224 B → 224 B | yes |
| zd_scan_1k | 5.66 s | 5.34 s | -6% | 7.04 s | 5.63 s | 1,040 → 1,040 | 721.7 kB → 721.7 kB | 19 ms → 23 ms | 120 B → 120 B | yes |
| dbx_limit | 933 ms | 901 ms | -3% | 1.01 s | 947 ms | 100 → 100 | 36.1 kB → 36.1 kB | 31 ms → 31 ms | 2.5 kB → 2.5 kB | yes |
| dbx_count | 822 ms | 811 ms | -1% | 877 ms | 853 ms | 1 → 1 | 9 B → 9 B | 20 ms → 23 ms | 96 B → 96 B | yes |
| dbx_group | 881 ms | 851 ms | -3% | 957 ms | 912 ms | 959 → 959 | 35.2 kB → 35.2 kB | 23 ms → 24 ms | 216 B → 216 B | yes |
| dbx_topn | 820 ms | 840 ms | +2% | 867 ms | 899 ms | 100 → 100 | 7.9 kB → 7.9 kB | 20 ms → 24 ms | 216 B → 216 B | yes |
| dbx_scan_207k | 1.80 s | 1.81 s | +1% | 2.04 s | 2.09 s | 206,882 → 206,882 | 5.7 MB → 5.7 MB | 95 ms → 101 ms | 128.4 kB → 128.4 kB | yes |
| dbx_result_87k | 2.02 s | 2.78 s | +38% | 2.85 s | 3.03 s | 86,814 → 86,814 | 7.5 MB → 7.5 MB | 79 ms → 84 ms | 2.2 MB → 2.2 MB | yes |
| dbx_join | 3.80 s | 3.95 s | +4% | 4.41 s | 4.69 s | 157,202 → 157,202 | 15.7 MB → 15.7 MB | 232 ms → 261 ms | 17.9 MB → 17.9 MB | yes |
| sf_count | 685 ms | 585 ms | -15% | 1.08 s | 994 ms | 1 → 1 | 9 B → 9 B | 9 ms → 9 ms | 96 B → 96 B | yes |
| sf_group | 1.16 s | 1.16 s | +0% | 1.22 s | 1.17 s | 86,814 → 86,814 | 1017.9 kB → 1017.9 kB | 54 ms → 58 ms | 108.8 kB → 34.1 kB | yes |
| x_selective | 3.63 s | 3.49 s | -4% | 3.82 s | 3.68 s | 207,122 → 207,122 | 38.7 MB → 38.7 MB | 244 ms → 258 ms | 45.3 MB → 44.1 MB | yes |
| x_full | 5.45 s | 4.19 s | -23% | 6.08 s | 4.59 s | 293,695 → 293,695 | 26.5 MB → 26.5 MB | 433 ms → 484 ms | 23.7 MB → 16.2 MB | yes |
| x_sfdc_zd | 777 ms | 854 ms | +10% | 821 ms | 913 ms | 409 → 409 | 14.3 kB → 14.3 kB | 20 ms → 22 ms | 1.0 MB → 1.0 MB | yes |
| x_sfdc_dbx | 1.44 s | 1.44 s | +0% | 1.55 s | 1.50 s | 87,019 → 87,019 | 2.0 MB → 2.0 MB | 77 ms → 102 ms | 4.6 MB → 4.6 MB | yes |

## What changed and what is noise

Only one query changed its path: **`zd_count`, 5.96 s → 0.43 s (−93%)**, rows read 1,040 → 1.

Every other difference is run-to-run variation of the sources, and some of it is large:

- The seven Salesforce queries show +10% to +71% in this run. Nothing in the Salesforce
  connector or its path was changed. A third run of the same queries (10 warm runs each,
  `after-repeat.json`) gave P50 of 177, 134, 250, 239, 281, 248 and 285 ms, which is at or below
  the baseline for five of seven. At 150 to 300 ms per query, one slow response moves the median.
- `dbx_result_87k` +38% and `x_full` −23% are also untouched paths; the repeat gave 2.33 s for the first.
- A flight recording ran during part of the "after" run.

So a difference under about ±40% on a sub-second query, or ±25% on a longer one, cannot be
attributed to a change from five runs. The `zd_count` change is 14 times, has a different plan
and reads 1 row instead of 1,040.

All 26 results have the same checksum before and after.

## Queue, first row, client total after

| Query | Queued | First row (client) | Total (client) | Execution | Blocked | P99 |
| --- | --- | --- | --- | --- | --- | --- |
| sfdc_limit | 0 ms | 264 ms | 275 ms | 256 ms | 0 ms | 558 ms |
| sfdc_count | 0 ms | 159 ms | 169 ms | 151 ms | 0 ms | 183 ms |
| sfdc_filter | 0 ms | 351 ms | 351 ms | 330 ms | 0 ms | 480 ms |
| sfdc_nonselective | 0 ms | 308 ms | 322 ms | 295 ms | 0 ms | 367 ms |
| sfdc_group | 0 ms | 308 ms | 321 ms | 307 ms | 4460 ms | 419 ms |
| sfdc_topn | 0 ms | 318 ms | 332 ms | 310 ms | 5050 ms | 327 ms |
| sfdc_join | 0 ms | 504 ms | 564 ms | 515 ms | 14630 ms | 1550 ms |
| zd_limit | 0 ms | 5074 ms | 5080 ms | 5060 ms | 50190 ms | 6320 ms |
| zd_count | 0 ms | 437 ms | 444 ms | 430 ms | 402 ms | 446 ms |
| zd_filter | 0 ms | 1603 ms | 1617 ms | 1590 ms | 1540 ms | 2030 ms |
| zd_group | 0 ms | 6763 ms | 6779 ms | 6670 ms | 108600 ms | 7450 ms |
| zd_topn | 0 ms | 5808 ms | 5818 ms | 5790 ms | 108600 ms | 6550 ms |
| zd_scan_1k | 0 ms | 5334 ms | 5361 ms | 5340 ms | 52200 ms | 5630 ms |
| dbx_limit | 0 ms | 582 ms | 923 ms | 895 ms | 310 ms | 947 ms |
| dbx_count | 0 ms | 498 ms | 824 ms | 808 ms | 247 ms | 853 ms |
| dbx_group | 0 ms | 524 ms | 866 ms | 848 ms | 258 ms | 912 ms |
| dbx_topn | 0 ms | 507 ms | 853 ms | 839 ms | 253 ms | 899 ms |
| dbx_scan_207k | 0 ms | 1814 ms | 1823 ms | 1810 ms | 58590 ms | 2090 ms |
| dbx_result_87k | 1 ms | 2286 ms | 2793 ms | 2780 ms | 294 ms | 3030 ms |
| dbx_join | 0 ms | 3951 ms | 3971 ms | 3950 ms | 80400 ms | 4690 ms |
| sf_count | 0 ms | 439 ms | 596 ms | 582 ms | 179 ms | 994 ms |
| sf_group | 0 ms | 1157 ms | 1167 ms | 1150 ms | 18230 ms | 1170 ms |
| x_selective | 0 ms | 3496 ms | 3503 ms | 3490 ms | 135000 ms | 3680 ms |
| x_full | 0 ms | 4190 ms | 4201 ms | 4180 ms | 85200 ms | 4590 ms |
| x_sfdc_zd | 0 ms | 856 ms | 865 ms | 849 ms | 23450 ms | 913 ms |
| x_sfdc_dbx | 0 ms | 1444 ms | 1452 ms | 1440 ms | 24580 ms | 1500 ms |

## Four clients

| Query | P50 | P95 | Runs |
| --- | --- | --- | --- |
| sfdc_limit | 238 ms | 398 ms | 12 |
| sfdc_count | 161 ms | 211 ms | 12 |
| sfdc_filter | 290 ms | 451 ms | 12 |
| sfdc_nonselective | 300 ms | 499 ms | 12 |
| sfdc_group | 297 ms | 1350 ms | 12 |
| sfdc_topn | 301 ms | 809 ms | 12 |
| sfdc_join | 418 ms | 1570 ms | 12 |
| zd_count | 466 ms | 1310 ms | 12 |
| zd_filter | 1460 ms | 2280 ms | 12 |
| dbx_count | 605 ms | 1020 ms | 12 |
| dbx_group | 601 ms | 680 ms | 12 |
| x_selective | 6780 ms | 16130 ms | 12 |
| x_full | 6300 ms | 15020 ms | 12 |
| x_sfdc_zd | 855 ms | 1570 ms | 12 |
| x_sfdc_dbx | 1240 ms | 1410 ms | 12 |

## Engine setting, measured, not applied

| Query | Default | `default_filter_factor_enabled=true` | Rows read |
| --- | --- | --- | --- |
| `x_selective` | 3.49 s | 1.83 s | 207,122 → 244 |
| `x_full` | 4.19 s | 8.30 s | 293,695 both |
| `x_sfdc_zd` | 0.85 s | 1.11 s | 409 both |
| `x_sfdc_dbx` | 1.44 s | 1.98 s | 87,019 both |

Checksums are the same with and without the setting.

## Workbench

| | Before | After |
| --- | --- | --- |
| Parse one result page (10,000 rows × 10 columns) | 13.15 ms | 3.87 ms |
| Five filter keystrokes, 100,000 sorted rows | 1,383 ms | 60 ms |

Measured as functions, not in a browser.
