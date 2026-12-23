# CData universal connector research

One Trino plugin (`plugin/trino-cdata`) for any CData JDBC driver, one catalog per source.

| Document | Content |
| --- | --- |
| [architecture.md](architecture.md) | Review of the existing connector, gap analysis, decisions, target layout |
| [inventory.md](inventory.md) | All 246 drivers of the CData JDBC catalog with their status. Generated |
| [compatibility.md](compatibility.md) | Feasibility, compatibility matrix, limitations, licensing |
| [roadmap.md](roadmap.md) | What is done, what is next, exit criteria per status |
| [expansion-architecture.md](expansion-architecture.md) | Earlier review of the connector and plan to cover more drivers, with [connector-matrix.md](connector-matrix.md) and [implementation-prompt.md](implementation-prompt.md) |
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
