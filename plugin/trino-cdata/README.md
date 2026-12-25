# CData connector

The CData connector lets Trino query the SaaS applications and databases that
[CData JDBC drivers](https://www.cdata.com/jdbc/) expose as SQL tables. Zendesk is the first
source it was written for. Because every CData driver speaks the same SQL-92 dialect and reports
standard JDBC types, the connector contains no source-specific code: Salesforce, HubSpot, SAP,
Microsoft Dynamics, ServiceNow and other sources are added with a driver JAR and a catalog file.

The connector is **read-only**.

> **Verification status.** The automated tests run against a stand-in driver backed by H2
> (`src/test/java/cdata/jdbc/testing/TestingDriver.java`). In addition,
> `TestCDataZendeskIntegration` was run once against a live Zendesk account with CData Zendesk
> JDBC driver 26.0.9839 (schema and table discovery, type mapping, `LIMIT`, filters, aggregation,
> a join, and rejection of writes), and once through `docker/cdata` on a single-node Trino
> server. Other CData sources and multi-node clusters have not been tested. Statements about driver behavior that were not observed
> come from the [CData Zendesk JDBC documentation](https://cdn.cdata.com/help/FZN/jdbc).

## Architecture

The plugin is a thin layer over `trino-base-jdbc`, which provides metadata listing, split
generation, the page source, query building, metadata caching, connection retries, connection
reuse and cancellation.

| Class | Responsibility |
| --- | --- |
| `CDataPlugin` | Registers the `cdata` connector through `JdbcPlugin` |
| `CDataClientModule` | Guice bindings, builds the connection factory, binds read-only access control |
| `CDataConfig` | The `cdata.*` catalog properties and their validation |
| `CDataDriverProvider` | Loads the operator-installed driver, restricted to the `cdata.jdbc` namespace |
| `CDataConnectionFactory` | Redacts secret property values from connection errors |
| `CDataClient` | JDBC to Trino type mapping, `[identifier]` quoting, predicate and limit pushdown |

Driver loading: `cdata.driver-class` must match `cdata.jdbc.<source>.<Name>Driver`, the class is
loaded from the plugin class loader only, must implement `java.sql.Driver`, and must accept the
configured `connection-url`. A catalog property therefore cannot instantiate an arbitrary class.

There is one split per table scan. CData sources are paginated HTTP APIs, and nothing guarantees
that parallel ranges would neither skip nor duplicate rows.

## Supported Trino versions

The plugin is built as part of Trino and only loads in the Trino version it was built for
(currently `485-SNAPSHOT`); Trino enforces an exact SPI version match.

## Prerequisites

- JDK and Maven wrapper as required by the Trino build (see `.github/DEVELOPMENT.md`)
- A licensed CData JDBC driver for each source, for example `cdata.jdbc.zendesk.jar`
- Credentials for the source

## CData licensing

CData JDBC drivers are proprietary. This connector is Apache 2.0 licensed and follows a
bring-your-own-driver model:

- No CData JAR, license file or runtime key is part of this repository, and none may be added
- The build does not depend on any CData class
- Trino distributions that include this plugin do not include a driver
- An image or tarball to which you add a driver contains proprietary files; distribute it only
  as your CData license allows

Per the CData documentation, a driver is licensed either by a `cdata.jdbc.<source>.lic` file that
"must be placed in same folder as the JAR", or, for OEM licenses, by the `RTK` connection
property.

## JDBC driver installation

Copy the driver JAR (and the `.lic` file, when used) into the `cdata` plugin directory **on the
coordinator and on every worker**, then restart the nodes:

```
<trino-install>/plugin/cdata/cdata.jdbc.zendesk.jar
<trino-install>/plugin/cdata/cdata.jdbc.zendesk.lic
```

Workers execute the scans, so a worker without the driver fails queries with
`CData JDBC driver class ... not found`. Several drivers can be installed side by side, one
catalog per source.

## Configuration

`etc/catalog/zendesk.properties`:

```properties
connector.name=cdata
cdata.driver-class=cdata.jdbc.zendesk.ZendeskDriver
connection-url=${ENV:ZENDESK_JDBC_URL}
cdata.connection-properties=OAuthClientId=${ENV:ZENDESK_CLIENT_ID};OAuthClientSecret=${ENV:ZENDESK_CLIENT_SECRET};RTK=${ENV:CDATA_ZENDESK_RTK}
cdata.oauth.token-url=${ENV:ZENDESK_OAUTH_TOKEN_URL}
cdata.oauth.scope=read
case-insensitive-name-matching=true
metadata.cache-ttl=10m
unsupported-type-handling=CONVERT_TO_VARCHAR
```

| Property | Description | Default |
| --- | --- | --- |
| `cdata.driver-class` | Driver class, must match `cdata.jdbc.<source>.<Name>Driver`. Required | |
| `connection-url` | JDBC URL, for example `jdbc:zendesk:URL=https://example.zendesk.com;AuthScheme=OAuth`. **Logged by Trino at startup, must not contain secrets.** Required | |
| `cdata.connection-properties` | Semicolon separated `Name=Value` driver properties that hold secrets. Redacted in logs. Properties with an empty value are skipped. A value cannot contain `;` | |
| `cdata.predicate-pushdown.enabled` | Push down the predicates listed under [Pushdown](#pushdown) | `true` |
| `cdata.limit-pushdown.enabled` | Push down `LIMIT` | `true` |
| `cdata.fetch-size` | JDBC fetch size hint. Not set on the statement unless configured | |
| `cdata.query-timeout` | JDBC query timeout. Not set on the statement unless configured | |
| `cdata.oauth.token-url` | OAuth token endpoint (https). When set, the connector obtains and renews the access token, and passes it to the driver as `OAuthAccessToken` | |
| `cdata.oauth.grant-type` | `CLIENT_CREDENTIALS` uses `OAuthClientId` and `OAuthClientSecret` from `cdata.connection-properties`. `REFRESH_TOKEN` uses `OAuthClientId`, `OAuthRefreshToken` and, when present, `OAuthClientSecret`. A refresh token rotated by the endpoint is kept in memory only | `CLIENT_CREDENTIALS` |
| `cdata.oauth.client-authentication` | `BODY` sends the client ID and secret in the form body, `BASIC` as HTTP Basic authentication | `BODY` |
| `cdata.oauth.scope` | Scope requested from the token endpoint | |

All general JDBC connector properties also apply, in particular `metadata.cache-ttl`,
`case-insensitive-name-matching`, `unsupported-type-handling`, `jdbc-types-mapped-to-varchar`,
`query.reuse-connection`, and `connection-user` / `connection-password`.

Driver-side settings go into `connection-url`. For Zendesk the documentation lists `Timeout`
(seconds per API call, default 60), `Pagesize` (default 1000), `MaxRows` and `Readonly`.

Every `${ENV:...}` variable referenced in a catalog file must be set on every node, possibly to
an empty value.

### OAuth authentication for Zendesk

A client ID and client secret alone do **not** authenticate. Per the CData documentation
(`AuthScheme` values are `OAuth`, `OAuthPKCE` and the deprecated `APIToken`):

- The first token comes from an interactive browser login. On a server ("headless machine") you
  either obtain an `OAuthVerifier` on another machine, or create the OAuth settings file there and
  copy it over.
- `InitiateOAuth=OFF` (driver default): you supply `OAuthAccessToken` and replace it yourself
  when it expires.
- `InitiateOAuth=REFRESH`: the driver refreshes the access token using `OAuthRefreshToken`,
  `OAuthClientId` and `OAuthClientSecret`, and stores the new tokens in the file named by
  `OAuthSettingsLocation`. That file must be writable by the Trino user and must persist.

Automatic tokens: when `cdata.oauth.token-url` is set, the connector requests the access token
itself with the OAuth `client_credentials` grant, using `OAuthClientId` and `OAuthClientSecret`
from `cdata.connection-properties`, and passes it to the driver as `OAuthAccessToken`. The token
is renewed once half of its lifetime has passed. Use `InitiateOAuth=OFF` in the connection URL
and do not set `OAuthAccessToken`. This was verified against a live Zendesk account, where the
token endpoint is `https://<subdomain>.zendesk.com/oauth/tokens` and tokens last 30 minutes.

Open point for multi-node clusters: with `REFRESH`, every node refreshes on its own and writes
its own settings file. Whether Zendesk invalidates a refresh token once another node has used it
is not covered by the CData documentation and has not been tested. Until it is, prefer a
long-lived access token with `InitiateOAuth=OFF`, or a shared `OAuthSettingsLocation`.

## Build

```bash
./mvnw install -DskipTests -Dair.check.skip-all=true -pl plugin/trino-cdata -am   # first build
./mvnw test -Dair.check.skip-all=true -pl plugin/trino-cdata                      # tests, no driver needed
```

The plugin is packaged as `plugin/trino-cdata/target/trino-cdata-<version>.zip` and is part of the
server tarball (`core/trino-server`) as `plugin/cdata`.

Optional test against a real Zendesk account, with the Zendesk variables from
`docker/cdata/.env` exported:

```bash
./mvnw test -Dair.check.skip-all=true -pl plugin/trino-cdata \
    -Dtest=TestCDataZendeskIntegration -Dcdata.driver.jar=/path/to/cdata.jdbc.zendesk.jar
```

## Docker deployment

```bash
./mvnw install -DskipTests -Dair.check.skip-all=true      # builds the server tarball
core/docker/build.sh -a arm64                             # or amd64, creates trino:<version>-<arch>

cd docker/cdata
# create .env locally (never commit)
cp /path/to/cdata.jdbc.zendesk.jar drivers/               # plus the .lic file, when used
docker compose up --build
docker compose exec trino trino --execute 'SHOW SCHEMAS FROM zendesk'
```

The compose file starts a single node. For a cluster, use the same image (plugin, driver and
catalog file) for the coordinator and all workers, and provide the same environment variables to
each. Health: the image's built-in `/usr/lib/trino/bin/health-check`, plus a compose health check
that requires the `zendesk` catalog to be listed.

## End-to-end validation

Schema and table names are discovered, not assumed:

```sql
SHOW CATALOGS;
SHOW SCHEMAS FROM zendesk;
SHOW TABLES FROM zendesk.<schema>;
DESCRIBE zendesk.<schema>.tickets;
SELECT * FROM zendesk.<schema>.tickets LIMIT 10;
SELECT status, count(*) AS total_tickets FROM zendesk.<schema>.tickets GROUP BY status;
SELECT id, subject, status FROM zendesk.<schema>.tickets WHERE status = 'open' LIMIT 100;

EXPLAIN SELECT id, subject, status FROM zendesk.<schema>.tickets WHERE id = 1;
```

In `EXPLAIN`, pushed-down predicates and limits appear inside the `TableScan` of the `zendesk`
catalog; a `ScanFilter` above it means Trino evaluates the predicate. API request volume is
visible in the driver log (`Logfile` and `Verbosity` connection properties).

## Type mapping

| JDBC type | Trino type |
| --- | --- |
| `BIT`, `BOOLEAN` | `BOOLEAN` |
| `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT` | same |
| `REAL` | `REAL` |
| `FLOAT`, `DOUBLE` | `DOUBLE` |
| `NUMERIC(p, s)`, `DECIMAL(p, s)` with `p` up to 38 | `DECIMAL(p, s)` |
| `CHAR`, `NCHAR` | `CHAR(n)` |
| `VARCHAR`, `NVARCHAR`, `LONGVARCHAR`, `LONGNVARCHAR`, `CLOB`, `NCLOB` | `VARCHAR` (unbounded, the declared length is not enforced by the source) |
| `BINARY`, `VARBINARY`, `LONGVARBINARY`, `BLOB` | `VARBINARY` |
| `DATE` | `DATE` |
| `TIMESTAMP` | `TIMESTAMP(3)` |

Anything else (`TIME`, arrays, decimals wider than 38 digits, ...) is hidden, or read as `VARCHAR`
with `unsupported-type-handling=CONVERT_TO_VARCHAR`. JSON documents are reported by CData drivers
as strings and are read as `VARCHAR`; use `json_parse` in Trino.

Observed for Zendesk: the driver exposes catalog `CData` and schema `Zendesk` (`zendesk` in
Trino), string columns are declared as `VARCHAR(2000)` but hold longer values (a ticket
description, for example), which is why they are read as unbounded `VARCHAR`, ticket custom fields appear as additional columns
named after the field, and string equality in the driver is case-sensitive.

Timestamps: the Zendesk driver documentation states that date-time values are rendered in "the
local time of the machine" unless `Other=ConvertDateTimeToGMT=True` is set. Trino reads the value
as presented. Run all nodes with the same JVM time zone, preferably UTC.

## Pushdown

| Operation | Pushed down |
| --- | --- |
| Column projection | Yes |
| `=`, `<>`, `<`, `>`, `IN`, `IS NULL` on boolean, integer and decimal columns | Yes |
| `=`, `IN`, `IS NULL` on character columns | Yes, and Trino applies the predicate again, because the case sensitivity of string comparison in the driver is not documented |
| Other predicates on character columns, floating point, date and timestamp predicates | No |
| `LIMIT` | Yes, when no predicate is left for Trino to evaluate. Trino keeps its own `LIMIT` as well |
| `ORDER BY`, Top-N, aggregations, joins | No, executed by Trino |

Ranges of at most 100 integer or decimal values, such as `id BETWEEN 2 AND 50`, are sent as `IN`
lists. Trino merges adjacent values into a range, so this also covers `id IN (2, 3)`. Drivers turn
`=` and `IN` on key columns into API lookups, but apply a range only after reading the whole table.

What the driver does with a pushed-down predicate is up to the driver: for Zendesk `Tickets` the
documentation lists `Id` and Search API fields such as `Status` and `CreatedAt` as processed by
Zendesk, and "other filters are processed client-side within the driver".

## Known limitations

- Read-only. `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `TRUNCATE`, DDL and the `system.execute`
  procedure fail with `Access Denied`. The `system.query` table function is not available.
- `WHERE status = 'open' LIMIT 100` sends the predicate but not the limit to the driver.
- Date and timestamp predicates are not pushed down, so incremental filters such as
  `updated_at > ...` read the whole table.
- No table statistics, so no cost-based join ordering for these tables.
- Some Zendesk tables cannot be read without a filter. Child tables such as `SideConversations`,
  `PostComments` or `UserSubscriptions` fail with `At least TICKETID ... should be specified`
  until the query has an `=` or `IN` predicate on that key. `TicketComments`, `Attachments`,
  `Collaborators`, `TicketEmailCCs` and similar tables can be read without one, but cost one API
  request per ticket: about nine minutes for 1000 tickets. Filter them on `ticketid`.
- `cdata.query-timeout` is passed to the driver, but the Zendesk driver was observed not to
  enforce it during a scan. Use `query.max-execution-time` to bound queries.
- Identifiers containing `]` are not supported.
- Rate limits: failures the driver reports as `SQLTransientException` while connecting or reading
  metadata are retried by the base JDBC connector, at most 5 attempts within 30 seconds. A
  failure in the middle of a scan fails the query. Whether the driver itself retries HTTP 429 is
  not documented.
- Secret values are redacted from connection errors only. An error raised later by the driver
  that echoes a credential would not be redacted.

## Troubleshooting

| Symptom | Cause |
| --- | --- |
| `CData JDBC driver class ... not found` | Driver JAR missing from `plugin/cdata` on that node |
| `must be a CData JDBC driver class` | `cdata.driver-class` is outside the `cdata.jdbc` namespace |
| `does not accept connection-url starting with 'jdbc:...'` | URL prefix does not belong to the configured driver |
| License error from the driver | `.lic` file not next to the JAR, or `RTK` missing or wrong |
| Catalog fails to load with a missing environment variable | A `${ENV:...}` variable is not set on that node |
| Table not found although it is listed | Set `case-insensitive-name-matching=true` |
| Columns missing | Unsupported type, set `unsupported-type-handling=CONVERT_TO_VARCHAR` |
| `At least <KEY> should be specified in this SQL statement` | The table needs an `=` or `IN` predicate on that key column, see [Known limitations](#known-limitations) |
| `HTTP [40002] You do not have access to this page` or `Contact your account administrator to enable this feature` | Zendesk refused the request: the user or OAuth client behind the token is not an admin, or the Zendesk plan does not include the feature (`AuditLogs`, `AccessLogs`, `GroupSLAPolicies`, `SatisfactionReasons`) |
| `This will only work on TicketEvents when authenticated role is admin, and UseIncrementalApi is set` | `TicketEvents` and `Calls` need an admin token and `UseIncrementalApi=Auto` in `connection-url` |
| A filtered query on a child table runs for minutes | The predicate on the key is a large range or is not pushed down, so the driver reads every parent row. Check the predicate with `EXPLAIN` |
| `Broken pipe` stack trace from `ServerRuntime$Responder` in the server log | A client (browser tab, `curl`) closed the connection while Trino was writing a response. Harmless |
| Authentication fails after some time | Access token expired, see [OAuth](#oauth-authentication-for-zendesk) |

## Authentication schemes

How a source is authenticated is decided by the driver's own properties, which the connector
passes through. Put anything secret in `cdata.connection-properties`, the rest in `connection-url`.

| Scheme | Where it is configured | Renewal |
| --- | --- | --- |
| API key, private app token, personal access token | Driver property in `cdata.connection-properties` | None needed |
| User and password | `User` and `Password` in `cdata.connection-properties` | None needed |
| OAuth client credentials, done by the driver | `AuthScheme` of the driver (often `OAuthClient`) in `connection-url`, client ID and secret in `cdata.connection-properties` | Driver, per node |
| OAuth with a refresh token, done by the driver | `InitiateOAuth=REFRESH` and `OAuthSettingsLocation` in `connection-url`, tokens in `cdata.connection-properties` | Driver, stored in a file per node |
| OAuth done by the connector | `InitiateOAuth=OFF` in `connection-url`, and `cdata.oauth.*` | Connector, in memory per node, at half of the token lifetime |
| Service account or JWT with a key file | Driver properties such as `OAuthJWTCert`. Mount the key file at the same path on every node | Driver, per node |

Schemes that open a browser cannot be used. The scheme names and properties of a driver are in its
CData documentation; those reviewed so far are in the [driver registry](registry/README.md).

## Adding another CData source

No code change and no new plugin is needed: a source is a catalog.

1. Look the driver up in the [driver registry](registry/README.md). It records the driver class,
   URL format, authentication schemes and what has been verified. When the driver is only
   `listed`, take these from its CData documentation.
2. Install the driver JAR in `plugin/cdata` on every node, with the same version on all of them.
   Every node logs `Loaded CData JDBC driver ... version ...` when the catalog is created.
3. Create the catalog file. With the local stack, `make catalog SOURCE=<id>` in `docker/cdata`
   writes it from the registry.
4. Validate: `make validate CATALOG=<name>` against the local stack, or `TestCDataLiveDriver`
   (see its Javadoc for the environment variables). Both only read.
5. Check type mapping and pushed-down predicates for that source. If a source cannot evaluate
   them correctly, set `cdata.predicate-pushdown.enabled=false` or
   `cdata.limit-pushdown.enabled=false`.
6. Record the result in the registry.

Background and open questions: [`research/cdata`](../../research/cdata/README.md).

## Contributing

Follow `.github/DEVELOPMENT.md`. Tests must run without a CData driver; extend `TestingDriver`
rather than depending on proprietary classes, and never add customer data or credentials to
fixtures.
