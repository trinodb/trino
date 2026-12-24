# Configuration

## Catalog file

```properties
connector.name=databricks
connection-url=jdbc:databricks://<workspace-host>:443;httpPath=/sql/1.0/warehouses/<warehouse-id>;AuthMech=3
connection-user=token
connection-password=${ENV:DATABRICKS_TOKEN}
```

This is the proposed configuration, unchanged. It was checked against the driver's source: `AuthMech=3` selects token
authentication, and the driver reads the token from the `password` property that Trino sets from `connection-password`.
The user name is ignored by the driver for this mechanism.

| Property | Purpose | Default |
| --- | --- | --- |
| `databricks.catalog` | Unity Catalog catalog to expose | Default catalog of the warehouse |
| `databricks.oauth.client-id`, `databricks.oauth.client-secret` | Service principal for OAuth machine-to-machine | Not set |
| `metadata.cache-ttl` | How long schema, table and column listings are kept | `0s` (off) |
| `statistics.enabled` | Read row counts for the optimizer | `true` |
| `join-pushdown.enabled` | Push joins of two tables of the same catalog | `false` |
| `unsupported-type-handling` | `CONVERT_TO_VARCHAR` shows columns of unsupported types as text | `IGNORE` |

Driver parameters go into the URL, for example `socketTimeout=300` or `EnableQueryResultDownload=0`.
URL parameters take precedence over the properties the connector sets.

## JVM options

Every node needs these in `jvm.config`, or the catalog fails to load with a message that names the missing option:

```text
--add-opens=java.base/java.nio=ALL-UNNAMED
--sun-misc-unsafe-memory-access=allow
```

## Local stack

`docker/cdata/catalog/databricks.properties` reads host, HTTP path and token from `.env`.

```bash
cd docker/cdata
# set DATABRICKS_HOST, DATABRICKS_HTTP_PATH and DATABRICKS_TOKEN in .env (never committed)
make dev                                   # builds the plugin into the image and starts Trino
make validate CATALOG=databricks TABLE=<schema>.<table> REPORTS=../../research/databricks/validation
```

- `make dev` is needed once, because only the image it builds contains the plugin and the JVM options.
- Without a token in `.env` the catalog still loads, and its queries fail with an authentication error. Other catalogs are unaffected.
- On an image without the plugin, the Databricks catalog file is left out so that the other catalogs start.

## Full distribution

The plugin is in the root `pom.xml` module list and in `core/trino-server/src/main/provisio/trino.xml`, so
`./mvnw install` and `core/docker/build.sh` include it in the server tarball and the standard Docker image.
