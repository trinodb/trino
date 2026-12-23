# CData driver registry

[`drivers.json`](drivers.json) records every CData JDBC driver that is known to exist, and what
has been proven about it with this connector. It is data for people and tooling. The connector
does not read it: a catalog works from its own properties, whether or not its driver is listed.

`TestCDataDriverRegistry` checks the file against the rules of the connector on every build.

## Status

A status is a claim. Each one above `listed` needs the `evidence` field to say what was observed.

| Status | Meaning | Evidence required |
| --- | --- | --- |
| `listed` | Appears on the CData JDBC catalog page | The catalog page |
| `configured` | Driver class, JAR, URL prefix and authentication read from the CData documentation of the driver; a catalog template exists | Documentation links |
| `connected` | A real driver JAR was loaded and a query returned rows from a real account | Driver version, date, who ran it |
| `validated` | `make validate` in `docker/cdata`, or `TestCDataLiveDriver`, passed against a real account | Report under `research/cdata/validation/` |
| `production-ready` | Validated, and also run with workers, under concurrent queries at the rate limit of the source, with the license terms confirmed for the deployment | Reports for each |
| `blocked` | Cannot proceed without something outside this repository | `blockedBy` |

A driver never moves up because a similar driver did.

## Fields

| Field | Content |
| --- | --- |
| `id` | Slug of the CData product page, used as the default catalog name |
| `name`, `productUrl` | As on the CData catalog page |
| `category` | Category on the catalog page, `null` while unknown |
| `status`, `evidence`, `blockedBy`, `pending` | See above |
| `driverClass`, `jar`, `urlPrefix`, `docs` | Read from the documentation of that driver, never derived from a naming pattern |
| `auth` | Authentication schemes of the driver. `managedBy` is `driver` when the driver obtains and renews credentials itself, `connector` when `cdata.oauth.token-url` does |
| `template` | One recommended setup for a server: `connectionUrl` without secrets, `connectionProperties` as driver property to environment variable name, `env` with example values of the non-secret variables |
| `catalogProperties` | More catalog properties the template needs |
| `dependencies` | Files the driver needs besides its JAR |
| `notes` | Documented or observed behaviour that affects queries |

No secret, runtime key or license content is ever stored here; only names of environment variables.

## Changing the registry

1. Edit `drivers.json`. Raise `registryVersion`: patch for corrections, minor for new drivers or
   status changes, major when a field changes meaning.
2. Run `./mvnw test -pl plugin/trino-cdata -Dtest=TestCDataDriverRegistry`.
3. Run `make registry` in `docker/cdata` to regenerate `research/cdata/inventory.md`.

## Onboarding a driver

```bash
cd docker/cdata
make catalog SOURCE=salesforce     # writes catalog/salesforce.properties, prints the .env lines
cp /path/to/cdata.jdbc.salesforce.jar drivers/
make start
make validate CATALOG=salesforce   # read-only; the report goes to research/cdata/validation/
```

Then record the result in `drivers.json`.
