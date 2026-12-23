# Universal CData connector: architecture review and gap analysis

Reviewed: `plugin/trino-cdata`, `plugin/trino-base-jdbc`, `docker/cdata`, the SQL workbench in
`core/trino-web-ui`, at commit `f5d174c9343` (the tip of `cdata-workbench`, same as local `master`).

## Finding in one paragraph

The connector is already source-neutral. Nothing in `plugin/trino-cdata/src/main` names Zendesk
except one code comment and the example in an error message. A catalog selects a driver with
three properties (`cdata.driver-class`, `connection-url`, `cdata.connection-properties`), so one
plugin serves any number of CData drivers, each as its own catalog. What is specific to Zendesk
is everything around the plugin: the Compose file, the health check, the Makefile, the live test,
and the absence of any record of which other drivers exist and what is known about them. The work
is therefore mostly a registry, deployment generalization and a validation path, with small
additions to the connector. No new plugin and no per-source Java class is needed or wanted.

## Current architecture

```mermaid
flowchart TB
    subgraph trino["Trino node (coordinator and every worker)"]
        engine["Engine"]
        subgraph loader["plugin/cdata class loader"]
            plugin["CDataPlugin -> JdbcPlugin('cdata')"]
            module["CDataClientModule"]
            client["CDataClient (BaseJdbcClient)<br/>types, [quoting], pushdown, read-only"]
            qb["CDataQueryBuilder<br/>small ranges -> IN"]
            cf["CDataConnectionFactory<br/>secret redaction"]
            tp["CDataOAuthTokenProvider<br/>optional, client credentials"]
            dp["CDataDriverProvider<br/>cdata.jdbc.* only"]
            base["trino-base-jdbc<br/>metadata cache, retries, splits, page source"]
            drv["cdata.jdbc.&lt;source&gt;.jar (one or more, supplied by the operator)"]
        end
        engine --> plugin --> module
        module --> client & qb & cf
        cf --> tp
        module --> dp --> drv
        client --> base --> cf --> drv
    end
    drv --> api[("Source API")]
    tp --> idp[("OAuth token endpoint")]
```

| Concern | Where it is handled | Source-neutral |
| --- | --- | --- |
| Driver selection | `cdata.driver-class`, checked against `cdata\.jdbc\.[a-z][a-z0-9]*\.[A-Za-z][A-Za-z0-9]*Driver`, loaded from the plugin class loader, `acceptsURL` verified | Yes |
| Non-secret settings | `connection-url` | Yes |
| Secrets | `cdata.connection-properties` (`@ConfigSecuritySensitive`), redacted from connection errors | Yes |
| Authentication done by the driver | Any driver property, passed through | Yes |
| Authentication done by the connector | `cdata.oauth.token-url` + `cdata.oauth.scope`: client credentials grant, secret in the form body | Partly: one grant, one client authentication style |
| Type mapping | `CDataClient.toColumnMapping` on JDBC types; unknown types to `VARCHAR` on request | Yes |
| Pushdown | Projection; `=`, `<>`, `<`, `>`, `IN`, `IS NULL` on boolean, integer, decimal; `=`, `IN` on character; `LIMIT` | Yes, conservative for every driver |
| Joins, aggregation, sorting | Not pushed down, executed by Trino | Yes |
| Splits | One per table scan (base JDBC) | Yes |
| Retries | `RetryingModule` of base JDBC, bounded, not on authentication failures | Yes |
| Timeout, fetch size | `cdata.query-timeout`, `cdata.fetch-size` | Yes |
| Cancellation | Base JDBC cancels the statement when the query is cancelled | Yes |
| Metadata cost | `metadata.cache-ttl` and related base JDBC properties | Yes |
| Writes | Denied by `ReadOnlyAccessControl`; `toWriteMapping` and `execute` throw | Yes |

## Gap analysis

Severity: **A** blocks onboarding a second driver, **B** needed for production, **C** useful.

| # | Gap | Sev | Evidence | Resolution |
| --- | --- | --- | --- | --- |
| 1 | No record of which drivers exist, their class, URL format, authentication and what has been proven | A | Only Zendesk values exist, in a catalog file | Versioned registry `plugin/trino-cdata/registry/drivers.json` with a status per driver backed by evidence; checked by a unit test |
| 2 | Compose passes a fixed list of `ZENDESK_*` variables and fails without them | A | `docker-compose.yml` `environment:` block | Pass `.env` through with `env_file`, so a catalog file can reference any variable |
| 3 | Health check and Makefile know one catalog | A | `grep -q zendesk` | Health check requires every catalog file in `/etc/trino/catalog` to be listed |
| 4 | No way to add a catalog for another driver except by hand | A | One file in `catalog/` | Catalog templates generated from the registry (`make catalog SOURCE=...`) |
| 5 | Live test is Zendesk only | A | `TestCDataZendeskIntegration` | Generic `TestCDataLiveDriver`, driven by environment variables, plus a SQL validation suite that runs against any running catalog (`make validate CATALOG=...`) |
| 6 | Connector-managed OAuth supports only client credentials with the secret in the body | B | `CDataOAuthTokenProvider` | Add the refresh token grant and HTTP Basic client authentication, both by configuration. Driver-managed OAuth stays the default path |
| 7 | Single node only; nothing shows that workers get the same driver | B | One service in Compose | Optional worker service on the same image (`make start WORKERS=n`); the connector logs driver name and version at catalog creation, so nodes can be compared |
| 8 | Driver-managed OAuth writes refreshed tokens to a local file | B | CData `OAuthSettingsLocation`; `/data/trino/cdata` volume exists for it | Document: each node keeps its own file. Sources that rotate refresh tokens cannot be shared by several nodes this way; use connector-managed tokens or a non-rotating scheme |
| 9 | No bound on concurrent connections per catalog | B | None in base JDBC | Not implemented, see below |
| 10 | Driver dependencies outside the driver JAR (for example SAP JCo) have no place | B | Dockerfile copies `drivers/*.jar` only | Dockerfile copies everything in `drivers/` except documentation, registry records the dependency |
| 11 | Temporal predicates and floating point predicates are never pushed down | C | `CDataClient` comments: time zone and NaN semantics of the driver engine are undocumented | Keep. Incremental reads by timestamp are the most valuable missing pushdown; needs per-driver measurement before it can be enabled safely |
| 12 | Aggregation, join, `ORDER BY`/TopN pushdown | C | Not implemented | Keep in Trino. CData drivers execute most of these client-side anyway, so pushdown buys little and risks wrong results |
| 13 | Workbench discovers catalogs, schemas, tables, runs queries, previews with `LIMIT 100` | none | `Explorer.tsx`, `metadataCache.ts` | Already generic (uses `SHOW CATALOGS`, `information_schema`, `DESCRIBE`). No change needed |

### Decisions

**One plugin, many catalogs.** A catalog per source, all with `connector.name=cdata`. Several
driver JARs sit in `plugin/cdata` together; CData drivers live in separate `cdata.jdbc.<source>`
packages. *Unverified risk:* two driver JARs may bundle different versions of shared, non-shaded
classes. This has to be tested with two real JARs before two drivers are declared compatible in
one deployment. The fallback is one image per conflicting driver, not a second plugin.

**The registry is data for tooling, not for the connector.** The connector does not read it at
run time. A driver that is not in the registry still works when its catalog is configured
correctly, and a registry mistake cannot break a running catalog.

**Authentication stays a pass-through.** API keys, access tokens, user and password, and service
account files are driver connection properties, and already work through
`cdata.connection-properties`. The connector only steps in where a token has to be obtained and
renewed and the driver cannot do it or cannot do it safely on several nodes.

**No connection limit in the connector (gap 9).** A semaphore around connections deadlocks a join
whose probe side holds a connection under back pressure while the build side waits for one. The
safe controls are the driver's own `MaxThreads` and pooling properties in `connection-url`, Trino
resource groups for query concurrency, and the bounded retry on rate limit errors that exists.

**Statuses are claims with evidence.** `listed` < `configured` < `connected` < `validated` <
`production-ready`, or `blocked`. See [registry](../../plugin/trino-cdata/registry/README.md).

## Target layout

```
plugin/trino-cdata/
  registry/drivers.json        versioned registry, one entry per CData JDBC driver
  registry/README.md           schema and status definitions
  src/main/...                 connector (unchanged shape)
  src/test/.../TestCDataDriverRegistry   registry consistency against the connector's rules
  src/test/.../TestCDataLiveDriver       optional, any driver, by environment variables
docker/cdata/
  Dockerfile, docker-compose.yml, Makefile   any number of drivers and catalogs, optional workers
  catalog/                     active catalogs (zendesk.properties stays)
  bin/registry.py              registry -> catalog template, inventory tables
  bin/validate.sh              SQL validation of a running catalog
research/cdata/
  architecture.md  inventory.md  compatibility.md  roadmap.md  validation/
```
