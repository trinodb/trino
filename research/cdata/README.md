# CData universal connector research

One Trino plugin (`plugin/trino-cdata`) for any CData JDBC driver, one catalog per source.

| Document | Content |
| --- | --- |
| [architecture.md](architecture.md) | Review of the existing connector, gap analysis, decisions, target layout |
| [inventory.md](inventory.md) | All 246 drivers of the CData JDBC catalog with their status. Generated |
| [compatibility.md](compatibility.md) | Feasibility, compatibility matrix, limitations, licensing |
| [roadmap.md](roadmap.md) | What is done, what is next, exit criteria per status |
| [Earlier review](#earlier-review-and-expansion-plan) | First review of the connector and plan to cover more drivers, below. With [connector-matrix.md](connector-matrix.md) and [implementation-prompt.md](implementation-prompt.md) |
| [validation/](validation/) | Reports of `make validate`, one per catalog |
| [Registry](../../plugin/trino-cdata/registry/README.md) | `drivers.json`, its fields and status definitions |

## Status on 2026-12-23

| Status | Drivers | Which |
| --- | --- | --- |
| production-ready | 0 | |
| validated | 1 | Zendesk |
| connected | 0 | |
| configured | 37 | Shopify, WooCommerce, Amazon Marketplace, Salesforce, HubSpot, ServiceNow, NetSuite, and 30 more across CRM and ERP, marketing and ads, collaboration and support, commerce and payments: see [inventory.md](inventory.md) |
| blocked | 2 | SAP ERP (needs SAP JCo), JDBC-ODBC Bridge (not a data source) |
| listed | 206 | Everything else |

Only Zendesk has been run. The 37 `configured` drivers have a catalog template written from
their documentation and have never been loaded: no driver JAR, license or account was available.

Sources: the CData JDBC catalog (`https://www.cdata.com/jdbc/`) and the JDBC help of each driver
under `https://cdn.cdata.com/help/`, build 26.0, read on 2026-12-23.

## Earlier review and expansion plan

The first review, titled "Trino CData universal JDBC connector research", kept in full. Where it differs from the documents above, they are newer.

Reviewed 2026-12-23 against branch `cdata-workbench` of [Yogi776/trino](https://github.com/Yogi776/trino/tree/cdata-workbench).

### Executive conclusion

Use one open-source Trino connector (`connector.name=cdata`) with one catalog per licensed driver/source account. The current connector is already built on `trino-base-jdbc` and is designed to load several CData JDBC drivers; there is no need to develop hundreds of Trino plugins. There IS a need to prove source-specific compatibility, authentication, entitlement, security and distributed behavior.

| Metric | Count | Meaning |
| --- | ---: | --- |
| Named entries in retrieved main CData driver catalog | 234 | Multiple driver technologies; not all JDBC |
| Named entries in retrieved JDBC subscription list | 233 | Potential onboarding inventory, not certified Trino coverage |
| Live-tested sources reported in repository | 1 | Zendesk 26.0.9839, single node |
| Other JDBC-list entries | 232 | Not live-tested in this review |
| General catalog only | 1 | SQLite, JDBC availability not established |
| Additional API Driver profiles | Not counted | Profile-by-profile research required |

The count is a snapshot of named links on the retrieved pages, not a guarantee about a current commercial entitlement, distinct deployed accounts, or the number of sources a single license covers. The author's research did not run any driver or Trino instance.

### Inventory by proposed business category

| Category | JDBC-listed entries |
| --- | ---: |
| Commerce, marketplaces, payments & fulfillment | 14 |
| CRM, sales, customer service | 23 |
| ERP, finance, accounting & procurement | 37 |
| Marketing, ads, analytics & communications | 26 |
| Collaboration, content, productivity & developer tools | 39 |
| HR, identity & healthcare | 14 |
| Relational databases, warehouses & SQL engines | 39 |
| NoSQL, search, graph & streaming | 16 |
| Files, object storage & generic formats | 17 |
| API, metadata & specialized bridges | 8 |
| Total | 233 |

See [the full candidate inventory](connector-matrix.md). The commerce group includes dedicated storefronts and marketplaces (Adobe Commerce, Amazon Marketplace, BigCommerce, eBay, Shopify, WooCommerce), marketplace analytics (eBay Analytics), fulfillment (ShipStation), and adjacent financial services (Authorize.Net, Avalara AvaTax, PayPal, Square, Stripe, TaxJar). The category is an editorial grouping, not an assertion about CData's website filter.

### Current implementation audit

| Component | Current implementation | Change / validation |
| --- | --- | --- |
| `plugin/trino-cdata` | Generic JDBC plugin; Trino 485-SNAPSHOT / JDK 25 in branch docs | Retain one module and exact build/runtime version match |
| `CDataDriverProvider` | Namespace/reg-ex validation, plugin class loader, Driver type and acceptsURL check | Verify official JAR/class/URL per version; reject arbitrary class and missing artifacts; test multiple vendor JARs together |
| `CDataConfig`, `CDataClientModule` | Generic connection properties; a single client-credentials OAuth mode; read-only access control | Add source capability manifest and auth strategies only where evidence requires; check property escaping, conflicts and secret handling |
| `CDataOAuthTokenProvider` | HTTP client-credentials token request; cache and renew at half lifetime | Do not force on all sources; support documented API key/basic/token/service-account/driver-managed refresh flows; test distributed token refresh |
| `CDataClient` and `CDataQueryBuilder` | Square bracket identifiers, JDBC types, conservative pushdown, small-range expansion, one split / scan | Prove SQL dialect and predicate correctness per driver: collation, null, timestamps/time zones, identifier escaping, decimals, required filters and limits |
| `CDataConnectionFactory` | Redacts secrets in connection errors | Audit metadata, statement, scan, OAuth and driver log redaction; never log credentials, RTK, token URLs with secrets |
| `docker/cdata/Dockerfile` | Copies driver JARs and all catalog files into local image; build checks plugin/JAR present | Install only selected catalogs and licensed JARs; mount/inject .lic where needed (current COPY is JAR-only); preflight versions and permissions; keep image private |
| `docker/cdata/docker-compose.yml`, `Makefile` | Zendesk-specific required env and health check; single-node local workflow | Generalize selected driver configuration and catalog readiness, provide independent live connectivity probes, keep Zendesk backwards compatible |
| Workbench | Uses regular Trino SQL; schema expansion may test table reads | Avoid eager full scans; use metadata first, bounded opt-in preview; distinguish discovered/restricted/queryable tables |
| Tests | H2 fake driver and optional live Zendesk test | Keep vendor-free unit/CI tests, add opt-in signed-off live and multi-node validation per driver version |

Sources: [deployment README](../../docker/cdata/README.md), [plugin README](../../plugin/trino-cdata/README.md), [connector code](../../plugin/trino-cdata/src/main/java/io/trino/plugin/cdata/), [Docker setup](../../docker/cdata/).

### Proposed architecture

```mermaid
flowchart LR
    U["SQL workbench / BI / CLI"] --> T["Trino coordinator"]
    T --> W["Trino workers"]
    R["Catalog manifest + capability evidence"] -.-> T
    R -.-> W
    S["Secret provider"] -.-> T
    S -.-> W
    T --> P["CData plugin / trino-base-jdbc"]
    W --> P
    P --> D1["Zendesk JDBC"]
    P --> D2["Shopify JDBC"]
    P --> D3["Other licensed JDBC drivers"]
    D1 --> A1["Zendesk"]
    D2 --> A2["Shopify"]
    D3 --> A3["Source API / SQL / file system"]
```

The plugin and each required driver/dependency must be installed on every participating node. Each node must have required catalog config and secrets, access to source endpoints, appropriate licenses, and consistent time zone/version. The diagram is logical, not a new runtime guarantee.

#### Onboarding paths

1. **Direct JDBC:** approved driver JAR and class, JDBC URL, account credentials, source-specific settings. Existing generic connector can be evaluated without new Java code.
2. **Profile-based JDBC:** a manifest/configuration template for each tested driver describing supported auth, required parameters, dialect and safe pushdown flags. Keep credentials and vendor package outside git.
3. **Specialized compatibility:** native dependencies, SAP RFC, JDBC-ODBC bridge, XMLA, streams, required filters, file permissions, or source-specific SQL and metadata; add smallest necessary adapter only following a failing test.
4. **Native Trino alternative:** for relational engines, lake storage and some NoSQL sources compare existing native Trino connectors for cost, pushdown, parallelism, semantics and supportability. Do not wrap a native connector just to inflate count.
5. **Generic API driver:** evaluate vendor-supported REST/GraphQL/OData/API Driver profiles as separate, bounded research. A Connect AI integration or non-JDBC listing alone is not direct compatibility.

#### Configuration pattern

```properties
connector.name=cdata
cdata.driver-class=<verified driver class>
connection-url=${ENV:SOURCE_JDBC_URL}
cdata.connection-properties=<documented secret properties using ENV placeholders>
case-insensitive-name-matching=true
metadata.cache-ttl=10m
unsupported-type-handling=CONVERT_TO_VARCHAR
cdata.predicate-pushdown.enabled=false
cdata.limit-pushdown.enabled=false
```

Template only; class, URL and properties require official driver docs and an actual installation. No credentials in URL because Trino logs it. Enable pushdown only after correctness tests. Use read-only upstream scopes plus connector access control. Share no refresh-token files across nodes unless vendor behavior, storage and locking are proven.

### Compatibility lifecycle

| State | Evidence required |
| --- | --- |
| Listed | Official CData JDBC listing and individual product documentation |
| Configured | Exact driver version/JAR/class, URL, dependencies, license and auth documented |
| Connected | Successful authentication with bounded smoke probe |
| Read validated | Schema/table/column discovery, SELECT, LIMIT, representative predicates, null/time/decimal/type fidelity and required filters |
| Query validated | Join/aggregate correctness vs baseline, EXPLAIN and API volume/rate-limit checks, write rejection |
| Production validated | Multi-node, cancellation, timeout, backoff, safe token renewal, concurrency, resource bounds, no credential leaks, entitlement reviewed |

Failures should be labeled blocked by license/environment, incorrect semantics, source permission, unsupported feature or transient error. Do not count catalog presence as a connection, or presence of a JDBC driver as production support. Capture version, source docs link, sanitized reproducible test evidence, date, capability flags and owner in the manifest.

### Roadmap

- P0: preserve Zendesk regression, make Docker selection and health checks generic, build manifest/schema and a generic conformance harness, test redaction and classloader compatibility.
- P1 commerce-focused pilot: Shopify, WooCommerce, BigCommerce, Amazon Marketplace, eBay, Stripe, PayPal, Square. Parallel business pilot: Salesforce, HubSpot, ServiceNow, Jira, Freshdesk, Google Sheets, SharePoint, QuickBooks Online, NetSuite. Priorities only.
- P2: broad source categories in the inventory; benchmark native Trino alternatives. Expand only as licensed test accounts and evidence become available.
- P3: specialized adapters, API profiles, native dependencies and distributed production readiness.

### Licensing and security gates

CData is proprietary; Trino plugin is open source and the branch intentionally requires bring-your-own-driver. Do not add JARs, licenses, RTKs, .env, credential examples with real values or private driver images to the repo or public registries. The CData subscription page describes separate server licensing and excludes distribution rights from the standard subscription. Confirm the intended Trino coordinator/worker deployment and embedded/redistribution rights with CData before rollout. Do not assume a developer subscription authorizes shared server or cluster operation.

### Sources

- [CData driver catalog](https://www.cdata.com/drivers/#ecommerce)
- [CData JDBC product](https://www.cdata.com/jdbc/)
- [CData JDBC subscriptions / server and distribution licensing](https://www.cdata.com/subscriptions/jdbc/)
- [CData Shopify JDBC](https://www.cdata.com/drivers/shopify/jdbc/) and [authentication reference](https://cdn.cdata.com/help/FOM/jdbc/RSBShopify_c_Authentication.htm)
- [CData SQLite product](https://www.cdata.com/drivers/sqlite/)
- [Trino connector development guide](https://trino.io/docs/current/develop/connectors.html)
- [Current implementation and validation](../../plugin/trino-cdata/README.md)

See [implementation prompt](implementation-prompt.md) for the next engineering step.
