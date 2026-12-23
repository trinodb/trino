# Implementation roadmap

## Done (2026-12-23)

| Step | Result |
| --- | --- |
| Architecture review and gap analysis | [architecture.md](architecture.md) |
| Driver inventory from the CData catalog | 246 drivers in the registry, [inventory.md](inventory.md) |
| Versioned registry with evidence-based status | `plugin/trino-cdata/registry/`, checked by `TestCDataDriverRegistry` |
| Documentation review of the eight priority sources | Seven `configured` with a catalog template, SAP ERP `blocked` |
| Documentation review of 30 more drivers (CRM and ERP, marketing and ads, collaboration and support, commerce and payments) | All 30 `configured`, registry version 1.1.0 |
| Connector: refresh token grant and HTTP Basic client authentication for connector-managed OAuth | `cdata.oauth.grant-type`, `cdata.oauth.client-authentication` |
| Connector: driver version logged at catalog creation | `CDataDriverProvider` |
| Deployment: any number of drivers and catalogs, optional workers | `docker/cdata` |
| Validation: SQL checks for a running catalog, generic live JUnit test | `make validate`, `TestCDataLiveDriver` |
| Zendesk re-validated after the changes | [validation/zendesk.md](validation/zendesk.md) |

## Next, in order

Each step needs something this repository cannot supply: a licensed driver JAR and an account.

1. **Second driver in the same image.** Pick the priority source whose driver and sandbox are
   easiest to get (HubSpot with a private app token and a developer account is the least setup).
   `make catalog`, `make start`, `make validate`. This answers the largest open question: whether
   two CData JARs coexist in one plugin class loader. Record `connected`, then `validated`.
2. **Workers with a real driver under load.** `make start WORKERS=2`, concurrent queries on
   several tables, until the source throttles. Observe retries, error messages, token requests
   per node. Needed for any `production-ready` claim, Zendesk included.
3. **Remaining priority sources**: Salesforce, ServiceNow, Shopify, NetSuite, WooCommerce, Amazon
   Marketplace, each through the same three commands. Amazon Marketplace last: its report views
   have side effects.
4. **SAP ERP.** Obtain SAP JCo. Try `ConnectionType=Soap` first. If JCo is required, test whether
   the native library loads from the plugin directory; if not, it needs `java.library.path` in
   `jvm.config` of every node.
5. **Timestamp filter pushdown**, per driver, behind a catalog property that is off by default.
   Incremental reads (`updated_at > ...`) are what most SaaS tables need to stay within rate
   limits. Requires measuring how each driver treats time zones.
6. **Categories and the rest of the inventory.** Fill `category`, and verify driver class and
   authentication for further drivers only when someone needs them.

## Exit criteria

| To reach | A driver needs |
| --- | --- |
| `configured` | Class, JAR, URL prefix and one unattended authentication scheme read from its documentation; template in the registry |
| `connected` | JAR loaded by Trino, one query with rows, driver version recorded |
| `validated` | `make validate` with zero failed checks on a representative table; known refused tables listed in `notes` |
| `production-ready` | `validated` with workers; a run at the rate limit of the source without wrong results; token renewal observed over more than one token lifetime; license confirmed for the deployment |
