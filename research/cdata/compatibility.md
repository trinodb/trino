# Feasibility, compatibility matrix and limitations

Status on 2026-12-23. The source of truth for per-driver facts is
[`drivers.json`](../../plugin/trino-cdata/registry/drivers.json); the full list of drivers is in
[inventory.md](inventory.md).

## Feasibility

**Can one connector serve all CData JDBC drivers?** Probably most of them, and nothing found so
far says otherwise, but it is proven for one. What the connector relies on is common to the CData
JDBC product line according to the documentation read for nine drivers:

| Assumption of the connector | Documented for | Risk for other drivers |
| --- | --- | --- |
| Driver class in `cdata.jdbc.<source>` and JAR `cdata.jdbc.<source>.jar` | All 9 | Low |
| URL `jdbc:<source>:Name=Value;...` | All 9 | Low |
| Secrets can be passed as connection properties instead of in the URL | All 9 (JDBC standard) | Low |
| `SELECT ... LIMIT n` | Zendesk (observed), HubSpot and ServiceNow (documented) | Low: one SQL engine is shared by the drivers |
| `[identifier]` quoting | Zendesk (observed) | Low, same reason |
| Driver evaluates what the source cannot, so a pushed-down filter is never wrong | Stated generically in the help of each driver | Medium: Trino applies character filters again, but trusts integer, decimal and boolean filters |
| Pure Java, nothing needed besides the JAR | 8 of 9 | **SAP ERP needs SAP JCo with a native library.** Other SAP and database drivers may have similar needs |
| Runs without a browser | Every driver has at least one scheme that does, except where noted below | Medium: several default schemes are interactive |
| License by `.lic` file next to the JAR or the `RTK` property | All 9 | Commercial, not technical: see Licensing |

**The 246 are not one kind of thing.** The catalog mixes SaaS APIs, files, NoSQL stores and
relational databases that Trino already has native connectors for (PostgreSQL, MySQL, SQL Server,
Oracle, Snowflake, BigQuery, MongoDB, Cassandra, Elasticsearch, and so on), a driver for Trino
itself, and a JDBC-ODBC bridge. For sources with a native Trino connector, the native connector
is the better choice: it pushes down more and parallelizes reads. This connector is for the
sources Trino has no connector for.

**What 233 or 246 means.** The brief counted 233 candidates. The catalog page listed 246 named
JDBC drivers on 2026-12-23, plus a link to an "API Driver" for more sources. The registry holds
the 246. Which 233 were meant is not known.

## Compatibility matrix

`doc` = read in the CData documentation. `obs` = observed with this connector. `-` = unknown.

| Capability | Zendesk | Shopify | WooCommerce | Amazon Marketplace | Salesforce | HubSpot | ServiceNow | SAP ERP | NetSuite |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Registry status | validated | configured | configured | configured | configured | configured | configured | blocked | configured |
| Driver class matches the connector rule | obs | doc | doc | doc | doc | doc | doc | doc | doc |
| Driver loaded in Trino | obs | - | - | - | - | - | - | - | - |
| Unattended authentication | obs: client credentials by the connector | doc: `OAuthClient` | doc: `Basic` keys | doc: custom app and refresh token | doc: `OAuthClient`, `OAuthJWT` | doc: `PrivateAppToken` | doc: `OAuthClient`, `OAuthJWT`, `Basic` | doc: user and password | doc: `Token`, `OAuthJWT` |
| Schemas and tables listed | obs: 1 schema, 113 tables | - | - | - | - | - | - | - | - |
| Type mapping | obs: 1610 columns, 6 types | - | - | - | - | - | - | - | - |
| Pagination, full scan | obs | - | - | - | - | - | - | doc: can duplicate or miss rows under concurrent changes | - |
| `LIMIT` pushdown | obs | - | - | - | - | doc | doc | - | - |
| Equality pushdown | obs | - | - | - | - | - | - | - | - |
| Aggregation and join (in Trino) | obs | - | - | - | - | - | - | - | - |
| Tables that need a filter or are refused | obs: 19 of 113 | - | - | doc: report views create report requests | - | - | - | - | - |
| Dependencies besides the JAR | none | none doc | none doc | none doc | none doc | none doc | none doc | **SAP JCo + native library** | none doc |
| Coordinator and workers | - | - | - | - | - | - | - | - | - |

Zendesk evidence: [validation/zendesk.md](validation/zendesk.md).

### Priority sources: what to expect

| Source | Recommended setup | Open questions before `connected` |
| --- | --- | --- |
| Shopify | `AuthScheme=OAuthClient` with an app of your own organization | Cost-based rate limit with several Trino queries; which GraphQL API version (`Schema`) to pin |
| WooCommerce | `AuthScheme=Basic` with consumer key and secret over HTTPS | The keys travel as query parameters: check the logging of proxies in between |
| Amazon Marketplace | Custom Selling Partner app, `InitiateOAuth=REFRESH` | Whether the AWS keys are needed; refresh token file on several nodes; report views have side effects at the source and should not be previewed blindly |
| Salesforce | `AuthScheme=OAuthClient` with `LoginURL`, or `OAuthJWT` | Dynamic metadata size and its cost at startup; `UseBulkAPI` for large objects |
| HubSpot | `AuthScheme=PrivateAppToken` | Daily and burst API limits with `MaxThreads=5` per connection |
| ServiceNow | `AuthScheme=OAuthClient` (instance property must allow it), else `Basic` | Metadata through SOAP for thousands of tables; ACLs of the integration user |
| SAP ERP | User and password with `ConnectionType=JCo` | **Blocked**: SAP JCo JAR and native library; whether `ConnectionType=Soap` avoids them |
| NetSuite | `AuthScheme=Token` with `Schema=SuiteQL` | Concurrency governance of the account; `SuiteTalk` only where SuiteQL lacks a record type |

## Limitations

Of the connector, for every driver:

- Read-only. Writes and `system.execute` are denied.
- One split per table scan. A table is read by one node through one connection.
- Not pushed down: joins, aggregations, `ORDER BY`, `LIKE`, range filters on character columns,
  all filters on date, timestamp, real and double columns.
- Timestamps are read as the wall-clock values the driver presents, to millisecond precision.
- Identifiers that contain `]` are rejected.
- No stored procedures, so driver features offered only as procedures are unavailable.
- All queries of a catalog use one identity at the source. Trino access control decides who may
  query the catalog; it cannot map Trino users to source users.

Of deployments:

- Every node needs the same driver JARs and license. The connector logs the driver version at
  catalog creation; comparing those lines is manual.
- Tokens obtained by the connector live in memory per node. With `cdata.oauth.grant-type=REFRESH_TOKEN`
  a rotated refresh token is lost on restart and not shared, so the refresh token grant is only
  safe with identity providers that do not rotate, or on a single node.
- Tokens refreshed by a driver are stored in a file per node (`OAuthSettingsLocation`). The same
  restriction applies.
- No limit on concurrent connections per catalog (see architecture.md, decisions).
- Two driver JARs in one plugin directory have never been tried.

Of this research:

- Categories of the catalog page could not be mapped to drivers.
- Product pages on `www.cdata.com` refused direct fetches; only the help on `cdn.cdata.com` was
  read in detail, for 39 drivers. 206 drivers have no verified technical detail.
- No driver other than Zendesk was available. Nothing about any other driver is observed.

## Licensing

CData drivers are proprietary. This repository must never contain a driver JAR, a `.lic` file or
a runtime key; `.gitignore` and `.dockerignore` in `docker/cdata` enforce that for the local
stack. Whether a given CData license permits a server deployment on several Trino nodes, or
embedding in a product (the `RTK` key is tied to OEM licenses), is a question for the license
agreement, and has to be answered per deployment before `production-ready`.
