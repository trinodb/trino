# Concurrency

## Simulated: 10,000 wide records per query over REST

Each query sends five requests. At least 10 queries were run at each level.

| Queries at once | Build | Queries | Median s | P95 s | Queries per s | Requests | Most requests at once | Bulk jobs left |
|---|---|---|---|---|---|---|---|---|
| 1 | before | 10 | 0.347 | 0.4 | 2.861 | 50 | 1 | 0 |
| 1 | after | 10 | 0.359 | 0.412 | 2.766 | 50 | 1 | 0 |
| 5 | before | 10 | 0.339 | 0.394 | 13.672 | 50 | 5 | 0 |
| 5 | after | 10 | 0.356 | 0.398 | 13.716 | 50 | 5 | 0 |
| 10 | before | 10 | 0.37 | 0.377 | 26.416 | 50 | 10 | 0 |
| 10 | after | 10 | 0.382 | 0.39 | 25.345 | 50 | 10 | 0 |
| 25 | before | 25 | 0.604 | 0.791 | 30.976 | 125 | 16 | 0 |
| 25 | after | 25 | 0.853 | 1.081 | 22.258 | 125 | 16 | 0 |
| 50 | before | 50 | 1.342 | 1.371 | 32.844 | 250 | 16 | 0 |
| 50 | after | 50 | 1.473 | 1.489 | 29.826 | 250 | 16 | 0 |

- No query failed. The number of requests is exactly five per query at every level.
- Beyond about 16 queries, further ones wait for a free task slot of the node.
- At 25 and 50 queries the result varies between runs, since the servers and both builds share 8 CPUs. In an earlier run the
  new build was the faster one at 50. Neither run shows a reliable difference.

## Cancellation

A scan of 1,000,000 records was cancelled after 1.5 s:

| Result |
|---|
| before: 0.023 s, requests in the 3 s after it 0 |
| after: 0.054 s, requests in the 3 s after it 0 |

`testBulkJobIsAbortedOnCancellation` checks that a cancelled Bulk scan aborts and deletes its own job.

## Token renewal

`testConcurrentTokenRenewal`: 64 calls that find an expired token at once request one new token.

## Live: 10 queries at each level

| Queries at once | Median s | Highest s | Same result |
|---|---|---|---|
| 1 | 0.279 | 0.471 | yes |
| 5 | 0.346 | 0.574 | yes |
| 10 | 0.458 | 0.499 | yes |

25 and 50 at once were not run against the live organization, to spare its allocation: **SKIPPED**.
