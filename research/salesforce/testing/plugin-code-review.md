# Code review

All 3,170 lines of the main sources were reviewed for correctness, SPI use, concurrency, resources, errors and security.
Severity: P0 wrong or lost data without an error in common use, P1 valid queries fail, P2 less common, P3 minor.

## Defects

All 13 are fixed and covered by a test, except SF-13, which was checked live only.

| ID | Severity | Defect | Before / after |
|---|---|---|---|
| SF-01 | P1 | A number with more decimals than its field declares fails the whole query | 4 of 1,039 objects failed / 0 fail |
| SF-02 | P1 | A filter with a number above 2147483647 fails | HTTP 400 / correct |
| SF-03 | P1 | A response above 16 MB fails | Failed / reads 1,000 records |
| SF-04 | P1 | Objects with several hundred fields fail | 4 objects failed / 0 fail |
| SF-05 | P1 | `count(*)` fails on objects whose `Id` cannot be aggregated | 20 objects failed / 1 fails |
| SF-06 | P1 | After the API usage threshold is reached, a node refuses scans until it is restarted | Refused forever / recovers |
| SF-07 | P1 | `NOT` on a checkbox fails | HTTP 400 / correct |
| SF-08 | P2 | Comparing an ID with text that is no ID fails | HTTP 400 / 0 rows |
| SF-09 | P2 | Bulk results lose the carriage return of `\r\n` in text | Altered / identical to REST |
| SF-10 | P2 | `LIMIT` above 2147483647 fails | HTTP 400 / correct |
| SF-11 | P2 | Listing all columns is slow and never cached in a large organization | See performance-after-optimization.md |
| SF-12 | P3 | Responses are not compressed | Live response of 331,251 bytes / 14,004 bytes |
| SF-13 | P3 | A network or TLS failure of the token request is reported as an authentication error named `UncheckedIOException` | See rest-api-test-report.md |

### SF-01 (P1): A number with more decimals than its field declares fails the whole query

- **Where:** [`SalesforceTypeMapping.java:61`](../../../plugin/trino-salesforce/src/main/java/io/trino/plugin/salesforce/SalesforceTypeMapping.java#L61)
- **Cause:** `currency`, `percent` and long `double` fields were `DECIMAL(p, s)`. Salesforce stores a binary double and does not enforce the declared scale through its API.
- **Reproduce:** Store 1.23456 in `Amount` (scale 2) through the API, then `SELECT amount`. `LoginGeo`, `AnalyticsDashboard`, `AnalyticsVisualization` and `AnalyticsVizViewDef` failed without any preparation.
- **Fix:** These types map to `DOUBLE`, which is what Salesforce stores.
- **Evidence:** `testNumberWithMoreDigitsThanDeclared`; all four objects read live.

### SF-02 (P1): A filter with a number above 2147483647 fails

- **Where:** [`SalesforceQueryBuilder.java:255`](../../../plugin/trino-salesforce/src/main/java/io/trino/plugin/salesforce/SalesforceQueryBuilder.java#L255)
- **Cause:** SOQL reads digits without a decimal point as an `int`.
- **Reproduce:** `WHERE annualrevenue > 3000000000`.
- **Fix:** Double literals always have a decimal point; integers out of range, and doubles from 1e24, are compared by Trino.
- **Evidence:** `testLiteralsThatSalesforceRejects`, `testPredicates`; live 20 rows, equal to the reference.

### SF-03 (P1): A response above 16 MB fails

- **Where:** [`SalesforceModule.java:37`](../../../plugin/trino-salesforce/src/main/java/io/trino/plugin/salesforce/SalesforceModule.java#L37)
- **Cause:** Default response limit of the HTTP client.
- **Reproduce:** 1,000 records with 32,000 characters each.
- **Fix:** Limit of 1 GB as a configuration default. Responses are parsed as a stream.
- **Evidence:** `testLargeResponse`.

### SF-04 (P1): Objects with several hundred fields fail

- **Where:** [`SalesforceModule.java:37`](../../../plugin/trino-salesforce/src/main/java/io/trino/plugin/salesforce/SalesforceModule.java#L37)
- **Cause:** The request header limit of the HTTP client is 8 kB, while the connector sends queries of up to 16 kB in the URI.
- **Reproduce:** `SELECT * FROM permissionset`.
- **Fix:** Header limit of 32 kB as a configuration default.
- **Evidence:** `testWideObject`; `Profile`, `PermissionSet`, `MutingPermissionSet`, `UserPermissionAccess` read live.

### SF-05 (P1): `count(*)` fails on objects whose `Id` cannot be aggregated

- **Where:** [`SalesforceMetadata.java:382`](../../../plugin/trino-salesforce/src/main/java/io/trino/plugin/salesforce/SalesforceMetadata.java#L382)
- **Cause:** `COUNT(Id)` was sent without checking the `aggregatable` flag.
- **Reproduce:** `SELECT count(*) FROM entitydefinition`.
- **Fix:** Such objects are counted by Trino.
- **Evidence:** `testCountOfObjectWithoutAggregation`; 19 of 20 objects equal `COUNT()` live, the other is L-05.

### SF-06 (P1): After the API usage threshold is reached, a node refuses scans until it is restarted

- **Where:** [`SalesforceClient.java:405`](../../../plugin/trino-salesforce/src/main/java/io/trino/plugin/salesforce/SalesforceClient.java#L405)
- **Cause:** Usage was only updated by responses, and no request was sent any more.
- **Reproduce:** Set `salesforce.api-usage-threshold`, reach it, let the allocation recover.
- **Fix:** Usage is read again from the `limits` resource before a scan is refused.
- **Evidence:** `testApiUsageIsReadAgainAtThreshold`.

### SF-07 (P1): `NOT` on a checkbox fails

- **Where:** [`SalesforceQueryBuilder.java:179`](../../../plugin/trino-salesforce/src/main/java/io/trino/plugin/salesforce/SalesforceQueryBuilder.java#L179)
- **Cause:** Trino passes `NOT x` as the range `x < true OR x > true`, which SOQL rejects for a checkbox.
- **Reproduce:** `SELECT id FROM opportunity WHERE NOT isclosed`.
- **Fix:** The filter is sent as `= false` or `= true`.
- **Evidence:** `testFilterPushdown`, `testPredicates`; live results equal the reference.

### SF-08 (P2): Comparing an ID with text that is no ID fails

- **Where:** [`SalesforceQueryBuilder.java:300`](../../../plugin/trino-salesforce/src/main/java/io/trino/plugin/salesforce/SalesforceQueryBuilder.java#L300)
- **Cause:** Salesforce validates the format of an ID.
- **Reproduce:** `WHERE id = 'abc'`.
- **Fix:** Such text is compared by Trino.
- **Evidence:** `testLiteralsThatSalesforceRejects`; live 0 rows.

### SF-09 (P2): Bulk results lose the carriage return of `\r\n` in text

- **Where:** [`SalesforceClient.java:346`](../../../plugin/trino-salesforce/src/main/java/io/trino/plugin/salesforce/SalesforceClient.java#L346)
- **Cause:** Default of the CSV reader. This changed data without an error.
- **Reproduce:** Text with a Windows line break, read in `BULK` mode.
- **Fix:** The reader keeps carriage returns.
- **Evidence:** `testBulkLifecycle`.

### SF-10 (P2): `LIMIT` above 2147483647 fails

- **Where:** [`SalesforceMetadata.java:325`](../../../plugin/trino-salesforce/src/main/java/io/trino/plugin/salesforce/SalesforceMetadata.java#L325)
- **Cause:** SOQL accepts an `int` only.
- **Reproduce:** `LIMIT 3000000000`.
- **Fix:** Trino applies such a limit.
- **Evidence:** `testLiteralsThatSalesforceRejects`.

### SF-11 (P2): Listing all columns is slow and never cached in a large organization

- **Where:** [`SalesforceMetadata.java:88`](../../../plugin/trino-salesforce/src/main/java/io/trino/plugin/salesforce/SalesforceMetadata.java#L88)
- **Cause:** Objects were described one after another, and the cache held 1,000 descriptions while the organization has 1,039. Exhausted limits and rejected credentials were ignored once per object.
- **Reproduce:** `SELECT count(*) FROM information_schema.columns`.
- **Fix:** Eight requests at a time, a cache of 10,000, and the listing stops when Salesforce is unavailable.
- **Evidence:** `testListColumnsOfAllTables`; simulated benchmark.

### SF-12 (P3): Responses are not compressed

- **Where:** [`SalesforceClient.java:471`](../../../plugin/trino-salesforce/src/main/java/io/trino/plugin/salesforce/SalesforceClient.java#L471)
- **Cause:** `Accept-Encoding` was not sent.
- **Reproduce:** Any scan.
- **Fix:** gzip is requested and decoded.
- **Evidence:** `testCompression`.

### SF-13 (P3): A network or TLS failure of the token request is reported as an authentication error named `UncheckedIOException`

- **Where:** [`SalesforceAuthenticator.java:139`](../../../plugin/trino-salesforce/src/main/java/io/trino/plugin/salesforce/SalesforceAuthenticator.java#L139)
- **Cause:** The outer exception was reported.
- **Reproduce:** Point `salesforce.instance-url` to a host with an invalid certificate.
- **Fix:** `SALESFORCE_CONNECTION_ERROR` with the root cause, such as `SSLHandshakeException`.
- **Evidence:** Live negative tests.

## Reviewed and correct

- Pushdown reaches a fixed point: `applyFilter`, `applyLimit` and `applyTopN` return empty when nothing changes, as the SPI requires ([Trino connector SPI](https://trino.io/docs/current/develop/connectors.html)).
- Filters on text are applied again by Trino, because Salesforce ignores case. No aggregation or limit is pushed down over them.
- `currency` filters are pushed down: without an ISO code Salesforce compares the stored number ([Currency fields in SOQL](https://developer.salesforce.com/docs/platform/salesforce-soql-sosl/guide/sforce-api-calls-soql-querying-currency-fields.html)).
- The creation of a Bulk job is never repeated after an unclear failure, and only the job of the current scan is aborted or deleted.
- Token renewal is synchronized, redirects are refused, and retries are bounded.
- Pagination follows the locator of Salesforce to the end. A lost locator fails the query instead of returning part of the records.
