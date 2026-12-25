# Production readiness

**Verdict: ready for a controlled pilot. Not yet proven for general production use.**

The review found 13 defects, 7 of them P1. All are fixed, and no known P0 or P1 defect of the connector remains. What is missing is
evidence that this trial organization cannot give.

| Area | State |
|---|---|
| Correct results | 72 of 72 statements equal an independent copy; up to 5 records of every object that has any were compared value by value |
| Failure handling | Retries, limits, cancellation and token renewal are tested in simulation, the credential cases also live |
| Performance | Measured up to 1,000,000 simulated records. A scan is limited by the round trips of one reader |
| Security | No secret in logs or files. S-1 and S-2 must be handled |
| Build | `verify` passes: 63 tests, 0 failures, 4 live tests skipped without credentials. The 4 live tests pass with credentials |

## Before production

1. Replace the credentials (S-2) and reduce the rights of the integration user (S-1).
2. Run the live tests and the statements of the [SQL matrix](sql-compatibility-matrix.md) in a sandbox that has custom objects.
3. Read an object with more than 100,000 records in that sandbox, over REST and Bulk.
4. Test with several currencies and with the JWT flow, if they are used.
5. Set `salesforce.api-usage-threshold` below 1, for example `0.8`, so that Trino cannot use up the allocation of other applications.
6. Tell the users of existing queries that currency and percent columns are now `DOUBLE` (SF-01).
