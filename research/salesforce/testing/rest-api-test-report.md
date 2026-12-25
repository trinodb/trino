# REST API

## Authentication

| Case | Message | Time | Result |
|---|---|---|---|
| Wrong client secret | `SALESFORCE_AUTHENTICATION_ERROR: Token request to <organization> failed with HTTP status 400: invalid_client invalid client credentials` | 0.7 s | PASS |
| Wrong client id | `SALESFORCE_AUTHENTICATION_ERROR: Token request to <organization> failed with HTTP status 400: invalid_client_id client identifier invalid` | 1.6 s | PASS |
| Invalid access token | `SALESFORCE_AUTHENTICATION_ERROR: Salesforce request failed with HTTP status 401 INVALID_SESSION_ID: Session expired or invalid` | 0.4 s | PASS |
| Certificate that is not trusted | `SALESFORCE_CONNECTION_ERROR: Token request to self-signed.badssl.com failed: SSLHandshakeException` | 3.3 s | PASS |
| Host that does not answer | `SALESFORCE_CONNECTION_ERROR: Token request to 10.255.255.1 failed: SocketTimeoutException` | 2.0 s | PASS |

| Case | Result | Evidence |
|---|---|---|
| Client credentials flow | PASS | Live, all tests |
| Expired token is renewed and the request repeated | PASS | `testTokenRenewal` |
| Fixed token is not renewed | PASS | `testFixedAccessTokenIsNotRenewed` |
| Rejected credentials | PASS | `testInvalidCredentials` |
| JWT bearer flow | PASS simulated, **SKIPPED** live: no certificate is configured | `testJwtBearer` |

## Queries

| Case | Result | Evidence |
|---|---|---|
| Pagination over several responses | PASS | `testRestPagination` |
| Expired query locator fails the query | PASS | `testInvalidQueryLocator` |
| Invalid SOQL | PASS | `testMalformedQuery` |
| HTTP 429, 502, 503, 504 and lost connections are retried, a limited number of times | PASS | `testRetry`, `testRetriesAreBounded` |
| Exhausted allocation fails at once | PASS | `testApiLimitIsNotRetried` |
| Usage threshold | PASS | `testApiUsageThreshold`, `testApiUsageIsReadAgainAtThreshold` |
| Redirect is refused | PASS | `testRedirectIsNotFollowed` |
| Time limit | PASS | `testQueryTimeout` |
| Compressed and large responses | PASS | `testCompression`, `testLargeResponse` |
| Query of almost 16 kB in the URI | PASS | `testWideObject` |
| Pagination against live Salesforce | **SKIPPED**: no object with records to compare has more than 2,000 | `DataType` has, but Salesforce refuses its second page (L-05) |
