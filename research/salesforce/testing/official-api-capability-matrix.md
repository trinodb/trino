# Salesforce capabilities and the connector

The documentation site refuses automated page requests (HTTP 403). The statements below come from search extracts of the
official pages, and were checked against the live organization where the last column says so.

| Capability | Salesforce | Connector | Source | Checked live |
|---|---|---|---|---|
| REST query | 200 to 2,000 records per response, then a locator | Used, 2,000 by default | Response of the API | Yes |
| Bulk API 2.0 query | Asynchronous job, CSV pages with a locator | Used for large scans | [Create a query job](https://developer.salesforce.com/docs/platform/api-asynch/guide/query-create-job.html) | Yes |
| Aggregates in Bulk | Not supported | REST is used | [Create a query job](https://developer.salesforce.com/docs/platform/api-asynch/guide/query-create-job.html) | No |
| Address and geolocation in Bulk | Not supported | REST is used | [Bulk API concepts and limits](https://developer.salesforce.com/docs/platform/api-asynch/guide/asynch-api-concepts-limits.html) | No |
| Query jobs | 10,000 in 24 hours | Not counted by the connector | [Bulk API limits](https://developer.salesforce.com/docs/platform/salesforce-app-limits-cheatsheet/guide/salesforce-app-limits-platform-bulkapi.html) | No |
| Daily requests | By edition and licences. HTTP 403 `REQUEST_LIMIT_EXCEEDED` when used up | Fails without a retry; optional threshold | [API request limits](https://developer.salesforce.com/docs/platform/salesforce-app-limits-cheatsheet/guide/salesforce-app-limits-platform-api.html) | Allocation of 15,000 read |
| Long requests at once | 5 in Developer and Trial, 25 in production, for requests of 20 s or more | Not limited by the connector. Use resource groups | [API request limits](https://developer.salesforce.com/docs/platform/salesforce-app-limits-cheatsheet/guide/salesforce-app-limits-platform-api.html) | No |
| Usage per response | `Sforce-Limit-Info` | Read and published through JMX | [Usage header](https://developer.salesforce.com/docs/platform/api-rest/guide/headers-api-usage.html) | Yes |
| Currency in filters | Compares the stored number without an ISO code | Pushed down | [Currency fields in SOQL](https://developer.salesforce.com/docs/platform/salesforce-soql-sosl/guide/sforce-api-calls-soql-querying-currency-fields.html) | Yes, one currency |
| Currency aggregates | Converted to the default currency of the organization | Kept in Trino | [Currency fields in SOQL](https://developer.salesforce.com/docs/platform/salesforce-soql-sosl/guide/sforce-api-calls-soql-querying-currency-fields.html) | No |
| Integer literals | Up to 2147483647 | Larger ones kept in Trino | Not found in the documentation | Yes |
| Number literals | Below 1e24 | Larger ones kept in Trino | Error message of the API | Yes |
| Text comparison | Ignores case | Applied again by Trino |  | Yes |
| SOSL, `queryAll`, relationship queries, streaming | Available | Not used |  | No |
| Create, update, delete | Available | Refused, read-only |  | Yes |
