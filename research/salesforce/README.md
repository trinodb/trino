# Native Salesforce connector

Design notes for `plugin/trino-salesforce`: a read-only Trino connector that talks to Salesforce
with the REST API, SOQL and Bulk API 2.0. It uses no CData or other JDBC driver, and no service
between Trino and Salesforce. The user documentation is
[`docs/src/main/sphinx/connector/salesforce.md`](../../docs/src/main/sphinx/connector/salesforce.md).
Step-by-step org setup for the OAuth client credentials flow is in [`org-setup.md`](org-setup.md).

## Repository assessment

- No Salesforce connector existed. `plugin/trino-password-authenticators` has a Salesforce
  *password authenticator*, which logs users in to Trino and reads no data.
- `plugin/trino-cdata` can reach Salesforce through the commercial CData JDBC driver. It extends
  `trino-base-jdbc`. The native connector shares no code with it, and does not use `trino-base-jdbc`,
  because nothing here is JDBC.
- Reused: the connector layout of `trino-example-http`, the Airlift HTTP client as bound in
  `trino-ai-functions` and `trino-opa`, the JMX wiring and the pushdown structure of
  `trino-elasticsearch`, `EvictableCacheBuilder` of `trino-cache`, and `opencsv`, which the root POM
  already manages.

## Architecture

```mermaid
flowchart LR
    engine["Trino engine"] -->|metadata, pushdown| metadata["SalesforceMetadata"]
    engine -->|one split per scan| pages["SalesforcePageSource"]
    metadata --> builder["SalesforceQueryBuilder<br/>table handle to SOQL"]
    pages --> builder
    metadata --> client["SalesforceClient"]
    pages --> client
    client --> auth["SalesforceAuthenticator"]
    client -->|"REST: sobjects, describe, query<br/>Bulk 2.0: jobs/query"| sf[("Salesforce")]
    auth -->|"/services/oauth2/token"| sf
```

| Class | Responsibility |
| --- | --- |
| `SalesforceConfig` | Catalog properties and their validation |
| `SalesforceAuthenticator` | Access token of the one identity of the catalog: client credentials, JWT bearer or fixed token |
| `SalesforceClient` | All HTTP: object list, describe, REST query pages, Bulk job life cycle, retries, error mapping, metadata caches |
| `SalesforceMetadata` | Schemas, tables, columns, and `applyFilter`, `applyLimit`, `applyTopN`, `applyAggregation` |
| `SalesforceQueryBuilder` | SOQL text from a table handle; decides which predicates SOQL evaluates like Trino |
| `SalesforceTypeMapping` | Salesforce field type to Trino type, and API text to Trino values |
| `SalesforcePageSourceProvider` | Chooses REST or Bulk for a scan |
| `SalesforcePageSource` | Reads one REST response or one Bulk result page per Trino page |

`applyProjection` is not implemented, because it would add nothing: the engine hands the page source
exactly the columns a query needs, and the `SELECT` list is built from those.

A scan is one split. A SOQL result has no stable way to be divided, so a second split could repeat
or miss records.

## API capabilities used

| Resource | Use |
| --- | --- |
| `GET /services/data/` | Check once that the configured API version exists |
| `GET /services/data/vXX.X/sobjects/` | List objects; only `queryable` ones become tables |
| `GET /services/data/vXX.X/sobjects/{object}/describe/` | Fields of one object, fetched on first use and cached |
| `GET /services/data/vXX.X/query?q=` and `nextRecordsUrl` | REST query and its pages; `SELECT COUNT()` for the `AUTO` mode |
| `POST`, `GET`, `PATCH`, `DELETE /services/data/vXX.X/jobs/query` | Bulk API 2.0 query job: create, poll, read result pages by locator, abort, delete |
| `Sforce-Limit-Info` response header | API usage of the organization, instead of spending requests on `/limits` |

Facts were checked against the Salesforce REST API, SOQL and SOSL, Bulk API 2.0 and Object Reference
guides for API version 68.0 (Winter '27). Where those guides are silent, the connector assumes
nothing:

| Not documented | What the connector does |
| --- | --- |
| Whether an aggregation without `GROUP BY` over no records returns a row | Produces the SQL result itself when Salesforce returns no row |
| Whether `GROUP BY` on text ignores case | Does not push down grouping on text |
| Lifetime of an access token | Renews the token when Salesforce rejects it with HTTP 401 |
| HTTP status of `INVALID_QUERY_LOCATOR` | Recognizes the error code, not the status |
| `IN` on numbers and dates | Uses `OR` of equalities for anything but text |
| Fractional seconds in a dateTime literal | Writes them only for a value that has them |

## Type mapping

See the table in the user documentation. The decisions behind it:

- Salesforce stores `double`, `currency` and `percent` as a binary double and does not enforce the
  declared scale through its API. They map to `DOUBLE`; see `testing/data-type-validation.md`.
- JSON numbers are parsed as `BigDecimal`, never as binary floating point.
- A value that does not fit its Trino type fails the query. Nothing is rounded or truncated.
- Text columns are unbounded `VARCHAR`, so the declared length of a field cannot truncate a value.
- `address` and `location` are JSON text, `multipicklist` is the `;` separated text Salesforce
  returns, and `base64` fields are not exposed, since a query returns a URL instead of the content.

## Pushdown support

| Operation | Pushed down | Kept in Trino |
| --- | --- | --- |
| Comparison, range, `IN`, null check on boolean, number, date, timestamp | Yes, enforced by Salesforce | Fields that are not `filterable`; dates outside 1700 to 4000 |
| Equality and `IN` on text and IDs | Yes, and applied again by Trino, since Salesforce ignores case | Ranges and inequality of text |
| `OR` across fields, `LIKE`, expressions | No | Yes |
| `LIMIT` | Yes, when Trino has no predicate left to apply | |
| `ORDER BY ... LIMIT` | Sortable number, date, timestamp fields | Text (locale collation), `currency` |
| `count`, `sum`, `min`, `max`, `avg` without `GROUP BY` | Yes, per the rules in the user documentation | `currency`, text `min`, `max`, `count(DISTINCT)` |
| `GROUP BY` | Only with `salesforce.group-by-pushdown.enabled` | Default, because Salesforce fails above 2000 groups |
| Joins | No | Yes. Relationship queries are a separate investigation |

A checkbox is never null, and Salesforce treats `field = null` on one as `field = false`, so null
checks on checkboxes are not pushed down.

## Security

- One catalog is one Salesforce identity. Salesforce enforces the object, field and record
  permissions of that identity, and Trino access control decides who may use the catalog.
- Secrets are `@ConfigSecuritySensitive`. Table handles, column handles and splits hold names and
  predicates only. Token endpoint responses are never logged or put in an error message.
- `salesforce.instance-url` and the token URL must be `https` (plain HTTP is accepted for
  `localhost` only, for the test server). TLS verification is that of the Airlift HTTP client.
- Requests go to the configured instance only: redirects are not followed, and a `nextRecordsUrl`
  must be a path of the REST query resource.
- Object and field names are validated as plain identifiers before they reach SOQL, and values are
  rendered as typed, escaped SOQL literals.
- The connector implements no write operation.

## Performance and API governance

- The object list and descriptions are cached per catalog, bounded by
  `salesforce.metadata.cache-maximum-size` and `salesforce.metadata.cache-ttl`.
- Memory per scan is one REST response (at most 2000 records) or one Bulk result page.
- HTTP connections are pooled and bounded by the `salesforce.http-client.*` properties.
- Reads are retried with exponential backoff on HTTP 429, 502, 503, 504 and transport failures.
  Bulk job creation is not repeated after a failure without a response.
- `salesforce.api-usage-threshold` stops new scans before the organization runs out of requests.
- Request count, failures, retries, latency and API usage are exported over JMX.

Not implemented: parallel download of Bulk results (`resultPages`, API version 58.0 and later),
and table statistics for the cost-based optimizer.

## Testing

All automated tests run against `TestingSalesforceServer`, an in-process HTTP server that answers
only the exact SOQL a test registers, so each test also asserts the SOQL that was sent.

| Test | Covers |
| --- | --- |
| `TestSalesforceConfig` | Defaults, property mapping, validation |
| `TestSalesforceQueryBuilder` | SOQL generation, literals, escaping, identifier validation |
| `TestSalesforceTypeMapping` | Type mapping, value conversion, values that do not fit |
| `TestSalesforceClient` | OAuth flows, token renewal, retries and their bound, API limits, redirects, REST paging, Bulk job life cycle and cancellation, timeout |
| `TestSalesforceConnector` | Metadata, pushdown correctness through the engine, query modes, `EXPLAIN`, federation with `tpch`, read-only behavior |
| `TestSalesforceLive` | Opt-in, against a real organization: pushed-down results equal Trino's own |

`TestSalesforceLive` runs only when `SALESFORCE_INSTANCE_URL`, `SALESFORCE_CLIENT_ID` and
`SALESFORCE_CLIENT_SECRET` are set. **It has not been run: the connector has not been validated
against a live Salesforce organization.** Run it before relying on the undocumented behavior
listed above.

## Audit

The results of the audit of 2026-12-25 are in [testing](testing/README.md).
