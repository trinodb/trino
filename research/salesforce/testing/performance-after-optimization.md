# Performance after the fixes

## Method

- A simulated Salesforce server answers each request after 50 ms. It runs next to Trino on the same machine
  (8 CPUs, 6 GB container), so its own work is part of the time. Live data was not used, because loading
  a million records needs approval and would use up the API allocation.
- "Before" is the plugin of the image that was running before the audit. "After" is the final build.
  Both ran the same queries, alternating, after two warm-up runs.
- P95 is the highest sample when there are fewer than 20. P99 is omitted then. With an even number of samples, the median is the upper of the two middle ones.
- The four live tests ran on the same machine during the scans of 1,000,000 records, which can affect those times a little.
- The sizes are 100, 1,000, 10,000, 100,000 and 1,000,000.

## Listing the columns of all 1,039 tables

| Run |
|---|
| run 1 before 56.97 s, requests 1034 |
| run 1 after 7.2 s, requests 1034 |
| run 2 before 53.93 s, requests 978 |
| run 2 after 0.15 s, requests 0 |
| run 3 before 54.75 s, requests 1002 |
| run 3 after 0.22 s, requests 4 |

The first listing sends eight requests at a time. Later listings come from the cache.

## Scans

| Workload | Samples | Median before s | Median after s | Change | kB before | kB after | Less data | CPU before | CPU after |
|---|---|---|---|---|---|---|---|---|---|
| REST 100 narrow | 30 | 0.096 | 0.095 | -1% | 13 | 1 | 13x | 3.00ms | 2.00ms |
| REST 1k narrow | 30 | 0.091 | 0.087 | -4% | 133 | 10 | 13x | 3.00ms | 6.00ms |
| REST 10k narrow | 20 | 0.328 | 0.330 | +1% | 1358 | 95 | 14x | 23.00ms | 27.00ms |
| REST 10k wide (20 columns) | 10 | 0.364 | 0.364 | +0% | 6278 | 639 | 10x | 57.00ms | 48.00ms |
| REST 100k narrow | 4 | 3.043 | 2.986 | -2% | 13886 | 952 | 15x | 347.00ms | 238.00ms |
| BULK 100k narrow | 10 | 0.834 | 0.868 | +4% | 2778 | 590 | 5x | 103.00ms | 153.00ms |
| BULK 100k wide (20 columns) | 5 | 1.095 | 1.296 | +18% | 36964 | 4087 | 9x | 362.00ms | 584.00ms |
| BULK 1M narrow | 3 | 6.467 | 6.847 | +6% | 28779 | 5907 | 5x | 993.00ms | 1.47s |
| AUTO 1M narrow | 3 | 6.320 | 6.412 | +1% | 28779 | 5907 | 5x | 769.00ms | 997.00ms |
| AUTO 1M, filter to 500 | 20 | 0.132 | 0.133 | +1% | 69 | 5 | 14x | 4.00ms | 8.00ms |
| AUTO 1M count(*) | 20 | 0.074 | 0.074 | +0% | 0 | 0 | n/a | 1.00ms | 1.00ms |
| AUTO 100k sorted in Trino | 5 | 2.947 | 2.953 | +0% | 11096 | 561 | 20x | 258.00ms | 203.00ms |
| Join 10k with 100k | 4 | 0.794 | 0.874 | +10% | 5599 | 718 | 8x | 119.00ms | 196.00ms |
| Wide 1M BULK | 2 | 9.321 | 11.489 | +23% | 370639 | 42010 | 9x | 3.51s | 5.87s |
| First row of 100k | 4 | 2.956 | 2.994 | +1% | 11096 | 561 | 20x | 229.00ms | 254.00ms |

**Scans are not faster in this simulation, and wide Bulk scans are slower**, up to 23% for 1,000,000 records with 20 columns.
The cause is decompression. The simulated server is local, so sending bytes takes no time here. Against the live organization, one response shrank from 331,251 to 14,004 bytes and the median
went from 0.539 s to 0.509 s (9 samples each). It stays on because Salesforce is reached over a network: the wide
Bulk scan above receives 42 MB instead of 371 MB. The effect on a large live scan was not measured.

## Considered and not done

| Idea | Evidence | Decision |
|---|---|---|
| Larger gzip buffer (64 kB) | No difference beyond the noise in the same benchmark | Reverted |
| Several splits per scan | No stable way to divide a result; more requests at once against a shared allocation | Not done |
| Larger REST pages | 2,000 is the maximum of Salesforce | Not possible |
| Bulk API from fewer records | In the simulation Bulk is faster from 100,000 records, but a real job also waits in a queue, which was not measured with large data | Threshold kept, it is configurable |

## Full measurements after the fixes

| Workload | Samples | Median s | P95 s | P99 s | API requests | kB received | CPU | Peak user memory |
|---|---|---|---|---|---|---|---|---|
| REST 100 narrow | 30 | 0.095 | 0.120 | 0.125 | 1 | 1 | 2.00ms | 144B |
| REST 1k narrow | 30 | 0.087 | 0.102 | 0.144 | 1 | 10 | 6.00ms | 144B |
| REST 10k narrow | 20 | 0.330 | 0.418 | 0.418 | 5 | 95 | 27.00ms | 144B |
| REST 10k wide (20 columns) | 10 | 0.364 | 0.391 | n/a | 5 | 639 | 48.00ms | 840B |
| REST 100k narrow | 4 | 2.986 | 3.127 | n/a | 50 | 952 | 238.00ms | 144B |
| BULK 100k narrow | 10 | 0.868 | 0.900 | n/a | 13 | 590 | 153.00ms | 144B |
| BULK 100k wide (20 columns) | 5 | 1.296 | 1.319 | n/a | 13 | 4087 | 584.00ms | 840B |
| BULK 1M narrow | 3 | 6.847 | 6.858 | n/a | 103 | 5907 | 1.47s | 144B |
| AUTO 1M narrow | 3 | 6.412 | 7.014 | n/a | 104 | 5907 | 997.00ms | 144B |
| AUTO 1M, filter to 500 | 20 | 0.133 | 0.165 | 0.165 | 2 | 5 | 8.00ms | 144B |
| AUTO 1M count(*) | 20 | 0.074 | 0.090 | 0.090 | 1 | 0 | 1.00ms | 88B |
| AUTO 100k sorted in Trino | 5 | 2.953 | 2.988 | n/a | 51 | 561 | 203.00ms | 104B |
| Join 10k with 100k | 4 | 0.874 | 0.888 | n/a | 18 | 718 | 196.00ms | 9437904B |
| Wide 1M BULK | 2 | 11.489 | 11.489 | n/a | 103 | 42010 | 5.87s | 800B |
| First row of 100k | 4 | 2.994 | 3.054 | n/a | 50 | 561 | 254.00ms | 12144B |
