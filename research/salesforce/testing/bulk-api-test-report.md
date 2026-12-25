# Bulk API 2.0

| Case | Result | Evidence |
|---|---|---|
| Create, poll, read, delete | PASS | `testBulkLifecycle`; live scans in `BULK` mode |
| Results over several pages | PASS simulated | `testBulkLifecycle`, 103 requests for 1,000,000 records in the benchmark |
| Cancelled query aborts and deletes its job | PASS simulated | `testBulkJobIsAbortedOnCancellation` |
| No job left behind | PASS live | The organization listed no query job after all tests |
| Creation is not repeated after an unclear failure | **SKIPPED** | Confirmed by reading the code, no test covers it |
| `AUTO` chooses by the number of records | PASS simulated | `testAutoMode` |
| Aggregation, sort or address in `BULK` mode uses REST | PASS | `testBulkMode` |
| Query longer than a URI allows uses Bulk | PASS live | `PermissionSetLicense`, 18,004 bytes |
| Same values as REST | PASS live | [Data types](data-type-validation.md) |
| Gzip results | PASS live | A result of 437 bytes was sent as 178 |
| More than 100,000 live records, waiting in the queue, 1 TB limit | **SKIPPED** | The organization has no such data |

## Limits of Salesforce

- 10,000 query jobs and 1 TB of results in 24 hours, results kept for 7 days ([Bulk API limits](https://developer.salesforce.com/docs/platform/salesforce-app-limits-cheatsheet/guide/salesforce-app-limits-platform-bulkapi.html)).
- No `GROUP BY`, `OFFSET`, `TYPEOF` or aggregate functions ([Create a query job](https://developer.salesforce.com/docs/platform/api-asynch/guide/query-create-job.html)).
