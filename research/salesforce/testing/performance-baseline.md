# Performance baseline

## Method

- A simulated Salesforce server answers each request after 50 ms. It runs next to Trino on the same machine
  (8 CPUs, 6 GB container), so its own work is part of the time. Live data was not used, because loading
  a million records needs approval and would use up the API allocation.
- "Before" is the plugin of the image that was running before the audit. "After" is the final build.
  Both ran the same queries, alternating, after two warm-up runs.
- P95 is the highest sample when there are fewer than 20. P99 is omitted then. With an even number of samples, the median is the upper of the two middle ones.
- The four live tests ran on the same machine during the scans of 1,000,000 records, which can affect those times a little.
- The sizes are 100, 1,000, 10,000, 100,000 and 1,000,000.

## Results before the fixes

| Workload | Samples | Median s | P95 s | P99 s | API requests | kB received | CPU | Peak user memory |
|---|---|---|---|---|---|---|---|---|
| REST 100 narrow | 30 | 0.096 | 0.134 | 0.140 | 1 | 13 | 3.00ms | 144B |
| REST 1k narrow | 30 | 0.091 | 0.101 | 0.138 | 1 | 133 | 3.00ms | 144B |
| REST 10k narrow | 20 | 0.328 | 0.741 | 0.741 | 5 | 1358 | 23.00ms | 144B |
| REST 10k wide (20 columns) | 10 | 0.364 | 0.387 | n/a | 5 | 6278 | 57.00ms | 840B |
| REST 100k narrow | 4 | 3.043 | 3.103 | n/a | 50 | 13886 | 347.00ms | 144B |
| BULK 100k narrow | 10 | 0.834 | 0.869 | n/a | 13 | 2778 | 103.00ms | 144B |
| BULK 100k wide (20 columns) | 5 | 1.095 | 1.135 | n/a | 13 | 36964 | 362.00ms | 840B |
| BULK 1M narrow | 3 | 6.467 | 6.623 | n/a | 103 | 28779 | 993.00ms | 144B |
| AUTO 1M narrow | 3 | 6.320 | 6.665 | n/a | 104 | 28779 | 769.00ms | 144B |
| AUTO 1M, filter to 500 | 20 | 0.132 | 0.192 | 0.192 | 2 | 69 | 4.00ms | 144B |
| AUTO 1M count(*) | 20 | 0.074 | 0.085 | 0.085 | 1 | 0 | 1.00ms | 88B |
| AUTO 100k sorted in Trino | 5 | 2.947 | 3.006 | n/a | 51 | 11096 | 258.00ms | 104B |
| Join 10k with 100k | 4 | 0.794 | 0.796 | n/a | 18 | 5599 | 119.00ms | 8257536B |
| Wide 1M BULK | 2 | 9.321 | 9.321 | n/a | 103 | 370639 | 3.51s | 840B |
| First row of 100k | 4 | 2.956 | 3.012 | n/a | 50 | 11096 | 229.00ms | 12144B |

## Listing the columns of all 1,039 tables

| Run |
|---|
| run 1 old 56.97 s, requests 1034 |
| run 2 old 53.93 s, requests 978 |
| run 3 old 54.75 s, requests 1002 |

Every run repeated about 1,000 requests, because the cache was smaller than the number of objects.

## Where the time goes

- A REST scan spends its time waiting: 2,000 records per request, one request after another. 100,000 records
  take 50 requests. Trino itself used well under a second of CPU.
- `AUTO` needs one extra request to count the records. It starts the Bulk API above 100,000 records.
- The Bulk API needs three requests and at least one status check, whatever the size.
