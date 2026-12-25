# Trino to Zendesk through the CData connector: end-to-end flow

This document explains how a SQL statement typed in Trino ends up as Zendesk API calls, and
which piece is responsible for each step. It covers the local setup in this directory.

For the reference of every catalog property, the type mapping, pushdown rules, limitations and
troubleshooting, see [`plugin/trino-cdata/README.md`](../../plugin/trino-cdata/README.md).

## The pieces

| Piece | Where it lives | What it does |
| --- | --- | --- |
| Trino server | Base image named by `TRINO_IMAGE` | Parses, plans and executes SQL. Serves the Web UI and the SQL workbench |
| `cdata` plugin | `plugin/trino-cdata`, installed in the image as `/usr/lib/trino/plugin/cdata/trino-cdata-*.jar` | The Trino connector. Open source, contains no CData code |
| CData Zendesk JDBC driver | `drivers/cdata.jdbc.zendesk.jar`, which you supply. Copied to `/usr/lib/trino/plugin/cdata/` | Proprietary. Turns SQL into Zendesk REST API requests and the JSON responses into JDBC rows |
| Catalog file | `catalog/zendesk.properties`, copied to `/etc/trino/catalog/` | Declares the `zendesk` catalog: which connector, which driver class, which URL and credentials |
| Secrets | `.env`, never committed | Injected as container environment variables, referenced from the catalog file as `${ENV:...}` |
| Zendesk | `https://<subdomain>.zendesk.com` | OAuth token endpoint and REST API |

```mermaid
flowchart LR
    client["Client<br/>SQL workbench, CLI, JDBC"] -->|SQL over HTTP| trino

    subgraph container["Trino container"]
        trino["Trino engine<br/>parser, planner, scheduler"]
        subgraph plugin["plugin/cdata class loader"]
            connector["cdata connector<br/>trino-cdata + trino-base-jdbc"]
            driver["CData Zendesk JDBC driver<br/>cdata.jdbc.zendesk.ZendeskDriver"]
        end
        trino -->|connector SPI| connector
        connector -->|JDBC| driver
    end

    connector -->|"POST /oauth/tokens<br/>client credentials"| zendesk[("Zendesk")]
    driver -->|"REST API with<br/>Bearer access token"| zendesk
```

The connector and the driver are loaded by the same plugin class loader, which is why the driver
JAR must sit in the same directory as the plugin JAR.

## How the image is put together

1. The Trino build (`./mvnw install`, then `core/docker/build.sh`) produces a server image that
   already contains `plugin/cdata`. The plugin only loads in the Trino version it was built for.
2. [`Dockerfile`](Dockerfile) starts from that image and adds two things: the driver JAR from
   `drivers/`, and the catalog file from `catalog/`. The build fails when either the plugin JAR
   or the driver JAR is missing.
3. [`docker-compose.yml`](docker-compose.yml) builds that image, passes the variables of `.env`
   into the container, publishes port 8080, and mounts a volume at `/data/trino/cdata`.

## What happens when Trino starts

```mermaid
sequenceDiagram
    participant T as Trino server
    participant P as cdata plugin
    participant D as CData driver

    T->>P: load plugin/cdata, register connector "cdata"
    T->>T: read /etc/trino/catalog/zendesk.properties,<br/>replace ${ENV:...} with environment variables
    T->>P: create catalog "zendesk" (connector.name=cdata)
    P->>P: check cdata.driver-class matches cdata.jdbc.<source>.<Name>Driver
    P->>D: load the class from the plugin class loader, create the driver
    P->>D: acceptsURL(connection-url)?
    D-->>P: yes
    P-->>T: catalog ready, read-only access control bound
```

In code:

- `CDataPlugin` registers the connector name `cdata` through `JdbcPlugin` of `trino-base-jdbc`.
- `CDataConfig` holds the `cdata.*` properties. `cdata.connection-properties` is parsed into
  `Name=Value` pairs; pairs with an empty value are dropped.
- `CDataDriverProvider.loadDriver` only accepts class names in the `cdata.jdbc` namespace, loads
  the class from the plugin class loader, and verifies that the driver accepts the URL. A catalog
  property can therefore not instantiate an arbitrary class.
- `CDataClientModule` builds the connection factory and binds `ReadOnlyAccessControl`, so every
  write statement fails with `Access Denied` before it reaches the driver.

No connection to Zendesk is made at startup. The catalog loads even when the credentials are
wrong; the first query reports the problem.

## How authentication works

Zendesk is accessed with OAuth. The connection URL carries `AuthScheme=OAuth;InitiateOAuth=OFF`,
which tells the driver to use the access token it is given and not to run an OAuth flow itself.
The connector obtains that token.

```mermaid
sequenceDiagram
    participant C as cdata connector
    participant Z as Zendesk
    participant D as CData driver

    Note over C: a JDBC connection is needed
    alt no token yet, or half of its lifetime has passed
        C->>Z: POST /oauth/tokens<br/>grant_type=client_credentials, client_id, client_secret, scope=read
        Z-->>C: access_token, expires_in
    end
    C->>D: connect(connection-url,<br/>OAuthClientId, OAuthClientSecret, RTK, OAuthAccessToken)
    D->>Z: API requests with Authorization: Bearer access_token
```

- `CDataOAuthTokenProvider` is active when `cdata.oauth.token-url` is set. It takes
  `OAuthClientId` and `OAuthClientSecret` from `cdata.connection-properties`, requests a token
  with the client credentials grant, and adds it to the connection as `OAuthAccessToken`.
- The token is cached in memory and requested again once half of its lifetime has passed. Zendesk
  tokens were observed to last 30 minutes.
- `RTK` is the CData runtime key of an OEM license. With a `.lic` file next to the driver JAR it
  stays empty.

Where each secret travels:

| Secret | Set in | Reaches |
| --- | --- | --- |
| Client ID and client secret | `.env` → container environment → `cdata.connection-properties` | Zendesk token endpoint, and the driver as connection properties |
| Access token | Requested by the connector, held in memory | The driver, then Zendesk as a bearer token |
| Runtime key | `.env` → `cdata.connection-properties` | The driver only |

`connection-url` is logged by Trino at startup, so it holds no secrets. The values of
`cdata.connection-properties` are redacted in logs, and `CDataConnectionFactory` replaces secret
values and the current access token with `***` in connection errors.

The permissions of every query are those of the Zendesk OAuth client behind the token. The Trino
user who runs the query does not change what Zendesk allows.

## What happens when a query runs

Example: `SELECT id, subject FROM zendesk.zendesk.tickets WHERE id = 42`

```mermaid
sequenceDiagram
    participant U as Client
    participant T as Trino engine
    participant C as cdata connector
    participant D as CData driver
    participant Z as Zendesk API

    U->>T: SQL statement
    T->>C: list schemas, tables, columns (cached 10 minutes)
    C->>D: JDBC DatabaseMetaData
    D-->>C: tables and JDBC column types
    C-->>T: Trino types, for example VARCHAR, BIGINT, TIMESTAMP(3)
    T->>C: offer the filter id = 42 and the column list for pushdown
    C-->>T: accepted
    T->>C: get splits (one split per table scan)
    T->>C: read the split
    C->>D: SELECT [id], [subject] FROM [Tickets] WHERE [id] = ? (table name fully qualified)
    D->>Z: REST requests (the driver picks the endpoints)
    Z-->>D: JSON
    D-->>C: JDBC rows
    C-->>T: pages of rows
    T-->>U: result
```

Step by step:

1. **Metadata.** Trino asks the connector for schemas, tables and columns. The connector reads
   them through JDBC metadata calls on the driver, which exposes catalog `CData` and schema
   `Zendesk`. With `case-insensitive-name-matching=true` the mixed-case names (`Tickets`) are
   matched to Trino's lower-case names (`tickets`). Results are cached for `metadata.cache-ttl`,
   because a lookup can cost Zendesk API requests.
2. **Type mapping.** `CDataClient.toColumnMapping` turns JDBC types into Trino types. Types it
   cannot map are read as `VARCHAR` because of `unsupported-type-handling=CONVERT_TO_VARCHAR`.
3. **Pushdown.** The connector accepts column projection, `=`, `<>`, `<`, `>`, `IN` and
   `IS NULL` on boolean, integer and decimal columns, `=`, `IN` and `IS NULL` on character
   columns, and `LIMIT` when no filter is left for Trino. Everything else (joins, aggregations,
   `ORDER BY`, date filters) is executed by Trino on the rows the driver returns.
   `CDataQueryBuilder` turns small integer ranges into `IN` lists, because the driver turns `=`
   and `IN` on key columns into API lookups but applies a range only after reading the table.
4. **Splits.** One split per table scan. The source is a paginated HTTP API, so the scan is not
   parallelized by Trino. The driver's `MaxThreads` setting parallelizes requests inside it.
5. **Remote SQL.** The connector generates SQL in the CData dialect, quoting identifiers with
   square brackets, and runs it as a JDBC prepared statement.
6. **Driver.** The driver decides which Zendesk endpoints to call, pages through the responses,
   applies filters Zendesk cannot evaluate, and returns rows.
7. **Results.** The connector converts the JDBC result set into Trino pages. Trino applies the
   remaining operations and returns the result to the client.

To see what was pushed down, run `EXPLAIN` on the statement: pushed-down filters and limits
appear inside the `TableScan` of the `zendesk` catalog, and a `ScanFilter` above it means Trino
evaluates the filter.

### Why a listed table can fail

Listing tables comes from the driver's metadata and costs nothing at Zendesk. Reading a table
calls the Zendesk API, which can refuse:

- `HTTP [40002] Contact your account administrator to enable this feature`: the Zendesk plan or
  the OAuth client does not include that API, for example `accesslogs` or `auditlogs`.
- `At least TICKETID ... should be specified`: a child table such as `sideconversations` needs an
  `=` or `IN` filter on its parent key.

The SQL workbench hides such tables by reading one row of each table when a schema is expanded.

## Basic details

| Item | Value |
| --- | --- |
| Connector name | `cdata` (`connector.name=cdata`) |
| Catalog name | `zendesk`, from the file name `zendesk.properties` |
| Schema exposed by the driver | `zendesk` (plus Trino's `information_schema`) |
| Trino version | `485-SNAPSHOT`. The plugin loads only in the version it was built for |
| Java | JDK 25, part of the Trino image |
| Driver class | `cdata.jdbc.zendesk.ZendeskDriver` |
| Driver JAR | `cdata.jdbc.zendesk.jar`. Verified with CData Zendesk JDBC driver 26.0.9839 |
| JDBC URL prefix | `jdbc:zendesk:` |
| Authentication | OAuth, client credentials grant against `https://<subdomain>.zendesk.com/oauth/tokens` |
| Access | Read-only |
| Port | 8080 (Web UI, SQL workbench, client protocol) |
| Maven module | `plugin/trino-cdata`, packaging `trino-plugin`, artifact `io.trino:trino-cdata` |

## Technical files

Connector source, in `plugin/trino-cdata/src/main/java/io/trino/plugin/cdata/`:

| File | Role |
| --- | --- |
| `CDataPlugin.java` | Entry point. Registers the connector name `cdata` |
| `CDataClientModule.java` | Wires everything: JDBC client, query builder, connection factory, read-only access control |
| `CDataConfig.java` | The `cdata.*` catalog properties and their validation |
| `CDataDriverProvider.java` | Loads the driver class, restricted to the `cdata.jdbc` namespace |
| `CDataOAuthTokenProvider.java` | Requests and renews the OAuth access token |
| `CDataConnectionFactory.java` | Opens connections and removes secrets from connection errors |
| `CDataClient.java` | Type mapping, `[identifier]` quoting, filter and `LIMIT` pushdown |
| `CDataQueryBuilder.java` | Turns small ranges into `IN` lists in the SQL sent to the driver |

Tests, in `plugin/trino-cdata/src/test/java/`:

| File | Role |
| --- | --- |
| `cdata/jdbc/testing/TestingDriver.java` | Stand-in driver backed by H2, so tests need no CData driver |
| `cdata/jdbc/testing/NotADriver.java` | Class used to test that non-drivers are rejected |
| `io/trino/plugin/cdata/TestCDataConnector.java` | Queries, type mapping, pushdown and rejected writes through a Trino query runner |
| `io/trino/plugin/cdata/TestCDataConfig.java` | Catalog property defaults, mappings and validation |
| `io/trino/plugin/cdata/TestCDataDriverProvider.java` | Driver loading rules |
| `io/trino/plugin/cdata/TestCDataOAuthTokenProvider.java` | Token request and renewal |
| `io/trino/plugin/cdata/TestCDataPlugin.java` | Connector creation from a catalog configuration |
| `io/trino/plugin/cdata/TestCDataZendeskIntegration.java` | Optional test against a real Zendesk account, needs the driver JAR and credentials |

Build and packaging:

| File | Role |
| --- | --- |
| `plugin/trino-cdata/pom.xml` | Maven module of the connector and its dependencies |
| `pom.xml` (repository root) | Lists `plugin/trino-cdata` as a module |
| `core/trino-server/src/main/provisio/trino.xml` | Adds the plugin to the server tarball as `plugin/cdata` |
| `plugin/trino-cdata/README.md` | Reference documentation of the connector |

Local deployment, in `docker/cdata/`:

| File | Role |
| --- | --- |
| `Dockerfile` | Adds the driver JAR and the catalog file to a Trino image |
| `docker-compose.yml` | Coordinator and optional workers: passes `.env` to the containers, port, token volume, health check for every catalog |
| `etc/worker.properties` | Trino configuration of a worker |
| `bin/validate.sh` | Read-only validation of a running catalog |
| `bin/registry.py` | Catalog templates and the inventory from the driver registry |
| `bin/salesforce_mock_data.py` | Adds mock accounts, contacts and opportunities to a Salesforce test organization, and deletes them with `--delete` |
| `bin/salesforce_custom_objects.py` | Creates three custom objects in a Salesforce test organization, with mock records |
| `Makefile` | `start`, `dev`, `image`, `logs`, `stop` |
| `catalog/zendesk.properties` | The `zendesk` catalog definition |
| `.env` | Your values, including secrets. Ignored by git. Create it locally; it is not in the repo |
| `drivers/` | Where you put the driver JAR and, when used, the `.lic` file. Ignored by git |

## Dependencies

What the connector needs at run time, from the outside in:

| Dependency | Supplied by | Used for |
| --- | --- | --- |
| Trino server and SPI (`io.trino:trino-spi`) | Trino image | Hosts the plugin. Versions must match exactly |
| `io.trino:trino-base-jdbc` | Plugin package | Generic JDBC connector: metadata, splits, page source, query building, metadata cache, connection retries |
| `io.trino:trino-plugin-toolkit` | Plugin package | Shared plugin utilities, read-only access control |
| `io.airlift:configuration`, `json`, `units`, `zest` | Plugin package | Catalog property binding, JSON parsing of the token response, durations and supporting utilities |
| `com.google.guava:guava` | Plugin package | Collections |
| `jakarta.validation:jakarta.validation-api` | Plugin package | Validation of catalog properties |
| OpenTelemetry API, `io.airlift:slice`, Jackson annotations | Trino server (`provided`) | Tracing of JDBC calls and shared SPI types |
| `java.net.http` | JDK | The HTTP call to the OAuth token endpoint |
| CData Zendesk JDBC driver | **You**, in `drivers/` | SQL to Zendesk REST API. Not a Maven dependency, never part of the build |
| CData license (`.lic` file or `RTK`) | **You** | Lets the driver run |
| Zendesk OAuth client (client ID and secret) | **You**, in `.env` | Access to the Zendesk account |

Test-only dependencies: H2 (`com.h2database:h2`) behind the stand-in driver, `trino-main`,
`trino-testing`, `trino-tpch`, JUnit 5 and AssertJ.

To list the exact resolved versions, and to see what is installed in the running container:

```bash
./mvnw dependency:tree -pl plugin/trino-cdata
docker compose exec trino ls /usr/lib/trino/plugin/cdata
```

The plugin directory in the image holds `trino-cdata-<version>.jar`, the libraries above with
their transitive dependencies, and `cdata.jdbc.zendesk.jar`.

Environment variables read by the catalog file:

| Variable | Used as | Secret |
| --- | --- | --- |
| `TRINO_IMAGE` | Base image of the build | No |
| `ZENDESK_JDBC_URL` | `connection-url` | No, and it must not contain one |
| `ZENDESK_OAUTH_TOKEN_URL` | `cdata.oauth.token-url` | No |
| `ZENDESK_CLIENT_ID` | `OAuthClientId` | Yes |
| `ZENDESK_CLIENT_SECRET` | `OAuthClientSecret` | Yes |
| `CDATA_ZENDESK_RTK` | `RTK`, only with an OEM license | Yes |

## Questions and answers

| Question | Answer |
| --- | --- |
| Is the CData driver used to query Zendesk data? | **Yes.** The `zendesk` catalog sets `cdata.driver-class=cdata.jdbc.zendesk.ZendeskDriver`, and the connector opens every connection through that driver |
| Does Trino call the Zendesk API directly for data? | **No.** Trino sends SQL to the driver over JDBC. The driver makes the Zendesk REST calls and returns rows |
| Does Trino call Zendesk directly for anything? | **Yes, one thing.** The connector requests the OAuth access token from `/oauth/tokens`, then hands it to the driver |
| Is the driver part of the Trino source or build? | **No.** It is the proprietary JAR you place in `drivers/`, copied into the image next to the plugin |
| Do queries work without the driver JAR? | **No.** The image build fails when the JAR is missing, and the catalog cannot load the driver class |
| How can I tell that a failure came from the driver? | The query fails with `JDBC_ERROR` and a `java.sql.SQLException` that carries the message of Zendesk, for example `HTTP [40002] ...` |
| Are filters and limits sent to the driver? | **Partly.** `=`, `IN`, `IS NULL` and comparisons on numbers, and `LIMIT`, are pushed to it. Joins, aggregations and `ORDER BY` run in Trino |
| Can queries write to Zendesk? | **No.** The connector is read-only, and the connection URL also sets `Readonly=true` |
| Does the logged-in Trino user change what Zendesk allows? | **No.** Zendesk permissions are those of the OAuth client behind the token |
| Is the SQL workbench a different path to Zendesk? | **No.** It submits regular Trino statements, so it uses the same connector and driver |

## Run it

Prerequisites: Docker, a Trino image that contains the `cdata` plugin, the licensed driver JAR,
and a Zendesk OAuth client.

```bash
cd docker/cdata
# create .env locally (never commit). Required: TRINO_IMAGE, ZENDESK_JDBC_URL,
# ZENDESK_OAUTH_TOKEN_URL, ZENDESK_CLIENT_ID, ZENDESK_CLIENT_SECRET, CDATA_ZENDESK_RTK
cp /path/to/cdata.jdbc.zendesk.jar drivers/       # plus the .lic file, when used
make start                                        # build the image, start Trino, wait for the catalog
```

| Command | Effect |
| --- | --- |
| `make start` | Builds the image on `TRINO_IMAGE` from `.env`, starts Trino, waits until every catalog of `catalog/` is listed |
| `make start WORKERS=2` | The same with two workers on the same image |
| `make validate CATALOG=zendesk TABLE=zendesk.tickets` | Runs read-only checks on a running catalog and writes `research/cdata/validation/<catalog>.md` |
| `make catalog SOURCE=<id>` | Writes `catalog/<id>.properties` for a driver of the registry and prints the lines to add to `.env` |
| `make registry` | Regenerates `research/cdata/inventory.md` from the registry |
| `make dev` | Rebuilds the Web UI, server and `cdata` plugin jars from this checkout, layers them on `BASE_IMAGE`, and starts Trino on the result. Use it to get the current SQL workbench into the local image |
| `make logs` | Follows the Trino log |
| `make stop` | Stops and removes the containers |

Then open:

- `http://localhost:8080/ui/workbench` for the SQL workbench
- `http://localhost:8080/ui/` for the cluster monitoring UI

Or use the CLI in the container:

```bash
docker compose exec trino trino --execute 'SHOW TABLES FROM zendesk.zendesk'
docker compose exec trino trino --execute 'SELECT id, subject, status FROM zendesk.zendesk.tickets LIMIT 10'
```

## Check each step when something fails

| Check | Command | Failure means |
| --- | --- | --- |
| Plugin and driver are in the image | `docker compose exec trino ls /usr/lib/trino/plugin/cdata` | Missing `trino-cdata-*.jar`: wrong base image. Missing `cdata.jdbc.zendesk.jar`: driver not in `drivers/` |
| Catalog loaded | `docker compose exec trino trino --execute 'SHOW CATALOGS'` | `zendesk` missing: see `make logs` for a configuration error or an unset `${ENV:...}` variable |
| Driver answers metadata | `SHOW TABLES FROM zendesk.zendesk` | License error: `.lic` file or `RTK`. No tables: driver cannot reach Zendesk |
| Token and API work | `SELECT id FROM zendesk.zendesk.tickets LIMIT 1` | `OAuth token request ... failed with HTTP status ...`: Zendesk rejected the client ID or secret. `HTTP [40002]`: Zendesk refuses that table |
| What a failed query reported | `SELECT query_id, error_code, query FROM system.runtime.queries WHERE state = 'FAILED'` | The full message is in the query details of the Web UI |

## Using another CData source

Nothing in the connector or in this directory is specific to Zendesk. The image takes every file
of `drivers/` and every catalog of `catalog/`, and the containers get every variable of `.env`.

```bash
make catalog SOURCE=hubspot                  # writes catalog/hubspot.properties, prints .env lines
cp /path/to/cdata.jdbc.hubspot.jar drivers/  # plus the .lic file, when used
# add the printed lines to .env and fill them in
make start
make validate CATALOG=hubspot
```

A catalog file whose variables are missing from `.env` stops Trino from starting; `make logs`
names the variable. To take a catalog out, move its file out of `catalog/`.

The [driver registry](../../plugin/trino-cdata/registry/README.md) lists the drivers and what is
verified for each. Only Zendesk has been run; the other templates are written from the CData
documentation. See [`research/cdata`](../../research/cdata/README.md) and
[Adding another CData source](../../plugin/trino-cdata/README.md#adding-another-cdata-source).

## Coordinator and workers

`make start WORKERS=2` starts workers from the same image as the coordinator, so every node has the
same plugin, driver JARs, license files and catalogs, and receives the same `.env`. Table scans
run on workers, so each worker loads the driver and authenticates on its own:

- Tokens obtained by the connector are held in memory per node. Each node requests its own.
- Tokens a driver refreshes itself are stored in a file per node. Only the coordinator keeps that
  file in a volume. A source that replaces the refresh token on every use cannot be shared by
  several nodes this way.
- API rate limits of the source are shared by all nodes.

Compare the `Loaded CData JDBC driver` log line of the nodes to confirm they run the same build:

```bash
docker compose --profile workers logs | grep 'Loaded CData JDBC driver'
```
