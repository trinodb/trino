# Trino to Databricks: end-to-end flow

This page explains, step by step, how a query typed in Trino reaches a Databricks SQL warehouse
and how the rows come back. It covers the local stack in this directory. For every property of
the connector, see the reference page
[`docs/src/main/sphinx/connector/databricks.md`](../../docs/src/main/sphinx/connector/databricks.md).

In one sentence: Trino turns your SQL into Databricks SQL, sends it to the warehouse through the
Databricks JDBC driver, and only reads. It never writes to Databricks.

## The pieces

```mermaid
flowchart LR
    U[You: SQL workbench or trino CLI] -->|SQL over HTTP 8080| T[Trino]
    T --> P[databricks plugin]
    P --> J[Databricks JDBC driver 3.5.0]
    J -->|HTTPS 443| W[Databricks SQL warehouse]
    W --> UC[Unity Catalog tables]
```

| Piece | What it is | Where it lives |
| --- | --- | --- |
| Trino | The query engine you talk to | Container `cdata-trino-1`, port 8080 |
| `databricks` plugin | The Trino connector for Databricks, built from this repository | `plugin/trino-databricks`, in the image at `/usr/lib/trino/plugin/databricks` |
| Databricks JDBC driver | The open source driver from Databricks, version 3.5.0, Apache 2.0 license | Bundled inside the plugin. Nothing to download |
| Catalog file | Tells Trino which warehouse to use and how to sign in | [`catalog/databricks.properties`](catalog/databricks.properties) |
| `.env` | Holds the access token. Git ignores it | `.env`, created from [`.env.example`](.env.example) |
| SQL warehouse | The Databricks compute that runs the SQL | Your Databricks workspace |
| Unity Catalog | Decides which tables the token may see and read | Your Databricks workspace |

The driver is the same file that Databricks offers on its
[download page](https://www.databricks.com/spark/jdbc-drivers-download). Do not copy it into
`drivers/`: that folder is only for CData drivers.

## How names map

Databricks has three levels: catalog, schema, table. Trino has the same three, but one Trino
catalog shows exactly one Databricks catalog.

| Databricks | Trino | Example |
| --- | --- | --- |
| Unity Catalog catalog `development` | The Trino catalog `databricks` | `databricks` |
| Schema `telemetry` | Schema | `databricks.telemetry` |
| Table `battery` | Table | `databricks.telemetry.battery` |

Without `databricks.catalog` in the catalog file, Trino shows the default catalog of the
warehouse. To see another Databricks catalog, copy the catalog file under a new name and add
`databricks.catalog=<name>`. Trino can join across the two.

## The catalog file

```properties
connector.name=databricks
connection-url=jdbc:databricks://<workspace-host>:443;httpPath=/sql/1.0/warehouses/<warehouse-id>;AuthMech=3
connection-user=token
connection-password=${ENV:DATABRICKS_TOKEN}
metadata.cache-ttl=10m
metadata.cache-missing=true
```

| Line | Meaning |
| --- | --- |
| `connector.name=databricks` | Use the `databricks` plugin for this catalog |
| `connection-url` | Workspace host and the HTTP path of the SQL warehouse. Both are on the warehouse's **Connection details** tab in Databricks. Trino writes this line to its log, so never put a token in it |
| `connection-user=token` | The literal word `token`. It tells Databricks that the password is a personal access token |
| `connection-password` | The token. `${ENV:DATABRICKS_TOKEN}` reads it from the environment, which Docker Compose fills from `.env` |
| `metadata.cache-ttl=10m` | Trino remembers schema, table and column lists for 10 minutes |
| `metadata.cache-missing=true` | Trino also remembers that a name does not exist |

The file name is the catalog name: `databricks.properties` gives the catalog `databricks`.

## What happens when Trino starts

1. Trino loads every plugin folder, including `plugin/databricks`, and learns the connector name
   `databricks`.
2. Trino reads `catalog/databricks.properties` and replaces `${ENV:DATABRICKS_TOKEN}` with the
   value from the environment.
3. The plugin checks that the driver accepts the URL and prepares a connection factory.
4. The plugin marks the catalog read-only.

No connection to Databricks is opened at this point. A stopped warehouse or a wrong token does
not stop Trino from starting; the first query reports the problem.

Two JVM flags are required, because the driver reads results with Apache Arrow:
`--add-opens=java.base/java.nio=ALL-UNNAMED` and `--sun-misc-unsafe-memory-access=allow`.
`make image` adds them to `/etc/trino/jvm.config`. Without them the catalog refuses to load.

## How sign-in works

The local stack uses a personal access token. On every connection the driver sends the token to
the warehouse over HTTPS. Databricks then runs the query as the user who owns the token, and
Unity Catalog applies that user's permissions.

So the token decides what Trino can see. Everyone who uses this Trino catalog sees the same
tables, whoever they are in Trino.

For a service instead of a person, the connector also supports a service principal. Replace the
user and password lines with `databricks.oauth.client-id` and `databricks.oauth.client-secret`.

## How a query runs

Take this query:

```sql
SELECT battery_condition, count(*)
FROM databricks.telemetry.battery
GROUP BY 1
```

```mermaid
sequenceDiagram
    participant U as You
    participant T as Trino
    participant P as databricks plugin
    participant W as SQL warehouse

    U->>T: SELECT ... FROM databricks.telemetry.battery GROUP BY 1
    T->>P: which columns does battery have?
    P->>W: metadata request (answered from the cache when fresh)
    W-->>P: columns and types
    T->>P: can you do the GROUP BY and count yourself?
    P-->>T: yes
    P->>W: SELECT `battery_condition`, count(*) FROM `development`.`telemetry`.`battery` GROUP BY `battery_condition`
    W-->>P: result rows (Apache Arrow batches)
    P-->>T: rows as Trino pages
    T-->>U: result
```

1. **Parse and look up.** Trino parses the SQL and asks the plugin for the table's columns and
   types. The plugin asks the driver, unless the answer is in the metadata cache.
2. **Plan and push down.** Trino offers each part of the query to the plugin: the selected
   columns, the filter, the limit, the sort, the aggregation. Every part the plugin accepts
   becomes part of the SQL sent to Databricks, so the warehouse does that work and fewer rows
   travel.
3. **Run on the warehouse.** The plugin opens a connection and sends one Databricks SQL
   statement. Names are quoted with backticks, and values are sent as parameters.
4. **Read the rows.** The warehouse returns Arrow batches. For large results the driver
   downloads the data straight from cloud storage with short-lived links (Cloud Fetch).
5. **Finish in Trino.** Anything that was not pushed down runs in Trino on the returned rows.
   Then the result goes to you.

### What you can see for yourself

`EXPLAIN` shows what was sent. These three plans were taken from this stack.

Aggregation pushed down. The whole statement appears inside the table scan, and Trino has no
`Aggregate` step:

```text
TableScan[table = databricks:Query[SELECT `battery_condition`, count(*) AS `_pfgnrtd_0`
  FROM `development`.`telemetry`.`battery` GROUP BY `battery_condition`] ...]
```

Filter and limit pushed down, for
`SELECT uuid, battery_condition FROM ... WHERE battery_condition = 'Good' LIMIT 10`:

```text
TableScan[table = databricks:telemetry.battery development.telemetry.battery
  constraint on [battery_condition] limit=10 columns=[uuid, battery_condition]]
```

Partly pushed down, for
`SELECT battery_manufacture_name, count(*) ... WHERE battery_cycle_count > 100 GROUP BY 1`.
The filter goes to Databricks, but Trino checks it again and therefore also does the counting:

```text
Aggregate[type = PARTIAL, keys = [battery_manufacture_name]]
└─ ScanFilterProject[table = databricks:telemetry.battery ... constraint on [battery_cycle_count]
     filterPredicate = (double '100.0' < battery_cycle_count)]
```

The **Query History** page in Databricks shows the exact SQL the warehouse received.

### What is pushed down

| Sent to Databricks | Stays in Trino |
| --- | --- |
| Only the columns you select | `LIKE` |
| Comparisons, `BETWEEN`, `IN`, `IS NULL`, `AND`, `OR`, `NOT` | Arithmetic and functions in a filter |
| `LIMIT`, and `ORDER BY ... LIMIT` | Anything on `ARRAY`, `MAP`, `STRUCT`, `VARIANT` columns, which Trino reads as text |
| `count`, `min`, `max`, `sum`, `avg`, `stddev`, `variance` | Joins, unless `join-pushdown.enabled=true` |
| | Joins with another catalog, always |

### Joining with another source

A join between Databricks and, for example, Snowflake cannot be pushed down: no single system
has both tables. Trino reads each side from its source and joins them itself:

```sql
SELECT a.model, count(*)
FROM snowflake.public.device a
JOIN databricks.telemetry.battery b ON a.d_id = b.d_id
GROUP BY 1
```

Filter each side as much as you can, because every row that survives the filter is transferred.

## Data types

| Databricks | Trino |
| --- | --- |
| `BOOLEAN`, `TINYINT`, `SMALLINT`, `INT`, `BIGINT` | The same |
| `FLOAT` | `real` |
| `DOUBLE`, `DECIMAL(p,s)`, `DATE` | The same |
| `STRING`, `VARCHAR(n)`, `CHAR(n)` | `varchar` |
| `BINARY` | `varbinary` |
| `TIMESTAMP` | `timestamp(6) with time zone` |
| `TIMESTAMP_NTZ` | `timestamp(6)` |
| `ARRAY`, `MAP`, `STRUCT`, `VARIANT`, `INTERVAL` | `varchar`, as the text the warehouse returns |

A column of a type that is not in this table is hidden. It never makes a query fail.

## Where metadata is remembered

Listing schemas, tables and columns costs a round trip to the warehouse each time, so the lists
are kept in two places.

| Where | What it keeps | How long | How to refresh |
| --- | --- | --- | --- |
| Trino, per catalog | Schema, table and column lists | 10 minutes (`metadata.cache-ttl`) | Wait, or restart Trino. The read-only rule also refuses `flush_metadata_cache` |
| SQL workbench, in your browser | What the data explorer and autocomplete loaded | Until you refresh it. It survives a page reload | The refresh button of the data explorer, or **Refresh** in a node's menu |

The workbench setting **Metadata cache lifetime** is `0` by default, which means "keep until
refreshed". Set a number of minutes to make it expire on its own. A `CREATE`, `DROP` or `ALTER`
that you run in the workbench also clears it.

A table created in Databricks therefore appears after you refresh the explorer, once Trino's own
10 minutes have passed.

## Read-only

Every statement that would change data is refused by Trino before anything is sent:

```text
INSERT INTO databricks.telemetry.battery ...
Access Denied: Cannot insert into table telemetry.battery
```

The same rule covers `UPDATE`, `DELETE`, `CREATE TABLE`, `DROP TABLE` and procedure calls.

## Run it

```bash
cd docker/cdata

# once: create .env and set DATABRICKS_TOKEN
cp .env.example .env

# build the image with the plugin, then start Trino
make dev
```

`make dev` builds the image `trino-with-cdata:workbench` and starts Trino on it. When that image
already exists, this starts faster:

```bash
TRINO_IMAGE=trino-with-cdata:workbench make start
```

The image named in `.env` (`trino-with-cdata:local`) does not contain the plugin. Started on it,
the stack leaves the Databricks catalog out so that the other catalogs still work.

Then open http://localhost:8080/ui/workbench, or use the command line:

```bash
docker compose exec trino trino --execute 'SHOW SCHEMAS FROM databricks'
docker compose exec trino trino --execute 'SHOW TABLES FROM databricks.telemetry'
docker compose exec trino trino --execute 'SELECT * FROM databricks.telemetry.battery LIMIT 5'
```

In the workbench, right-click a table and choose **Preview data**. The statement is added on a
new line of the open tab and run. The tables you used are listed under **Recent tables**.

## Check each step when something fails

| What you see | Likely cause | What to do |
| --- | --- | --- |
| `databricks` is missing from `SHOW CATALOGS` | The image has no plugin | Start with `TRINO_IMAGE=trino-with-cdata:workbench make start`, or run `make dev` |
| Trino does not start, the log names `DATABRICKS_TOKEN` | The variable is not in `.env` | Add `DATABRICKS_TOKEN=` to `.env` |
| Trino does not start, the log mentions `add-opens` | The JVM flags are missing | Build the image with `make image` |
| The query fails with an authentication error or HTTP 401 or 403 | The token is empty, wrong or expired | Create a new token in Databricks and put it in `.env`, then restart |
| The first query takes a minute | The warehouse was stopped and is starting | Wait. Later queries are fast |
| A schema shows no tables | The token's user may not read them, or the schema is empty | Check the grants in Unity Catalog |
| A new table does not appear | The metadata caches | Refresh the explorer; see [Where metadata is remembered](#where-metadata-is-remembered) |

`make logs` follows the Trino log. `docker compose ps` shows whether the container is healthy.

## Limits

- Read-only. There is no way to write through this connector.
- One identity per catalog: all Trino users share the permissions of the token.
- A personal access token expires. Use a service principal for anything long-lived.
- One Trino catalog shows one Databricks catalog.
- The connector was written against driver 3.5.0. Listing, reading, filters, limits, aggregation
  and a join with Snowflake were run on a real warehouse from this stack. The full test suite of
  the connector has not been run against one.
