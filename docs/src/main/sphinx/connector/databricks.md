---
myst:
  substitutions:
    default_domain_compaction_threshold: "`256`"
---
# Databricks connector

The Databricks connector allows querying tables and views of
[Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)
through a [Databricks SQL warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/).
This can be used to join data between different systems like Databricks and
PostgreSQL, or between two different Databricks workspaces.

The connector is read-only.

## Requirements

To connect to Databricks, you need:

- A running SQL warehouse, and network access from the Trino coordinator and
  workers to the workspace host on port 443.
- A personal access token, or an OAuth secret of a service principal, with the
  `CAN USE` permission on the SQL warehouse.
- The following JVM options in the [](jvm-config) file of every node, which the
  Apache Arrow code of the Databricks JDBC driver needs:

  ```text
  --add-opens=java.base/java.nio=ALL-UNNAMED
  --sun-misc-unsafe-memory-access=allow
  ```

The connector bundles the open source
[Databricks JDBC driver](https://github.com/databricks/databricks-jdbc).

## Configuration

To configure the Databricks connector, create a catalog properties file in
`etc/catalog` named, for example, `example.properties`, to mount the Databricks
connector as the `example` catalog. Create the file with the following
contents, replacing the connection properties as appropriate for your setup:

```none
connector.name=databricks
connection-url=jdbc:databricks://<workspace-host>:443;httpPath=/sql/1.0/warehouses/<warehouse-id>;AuthMech=3
connection-user=token
connection-password=${ENV:DATABRICKS_TOKEN}
```

The `connection-url` is the JDBC URL shown in the connection details of the SQL
warehouse. The connection URL is logged, and must not contain a secret: provide
the token with `connection-password`, for example from an environment variable
or with another [secret mechanism](/security/secrets).

Parameters of the Databricks JDBC driver, such as `socketTimeout`, can be added
to the connection URL.

### Unity Catalog namespaces

A Trino catalog exposes the schemas, tables and views of one Unity Catalog
catalog. Unity Catalog `catalog.schema.table` becomes Trino
`<trino catalog>.schema.table`.

By default, the catalog is the default catalog of the SQL warehouse. Set
`databricks.catalog` to select another one:

```none
databricks.catalog=main
```

To query several Unity Catalog catalogs, create one catalog properties file for
each, with the same connection properties and a different `databricks.catalog`.
The following query lists the catalogs the token can use, when the catalog
`system` is configured as the Trino catalog `databricks_system`:

```sql
SELECT catalog_name FROM databricks_system.information_schema.catalogs;
```

### Authentication

The connector supports two ways to authenticate.

For a personal access token, use `AuthMech=3` in the connection URL, the
user `token`, and the token as password, as shown in the preceding example.

For OAuth machine-to-machine authentication of a service principal, leave
`AuthMech`, `connection-user` and `connection-password` out and set:

```none
connector.name=databricks
connection-url=jdbc:databricks://<workspace-host>:443;httpPath=/sql/1.0/warehouses/<warehouse-id>
databricks.oauth.client-id=<client-id>
databricks.oauth.client-secret=${ENV:DATABRICKS_CLIENT_SECRET}
```

The JDBC driver requests and renews the access tokens.

All queries of a catalog run with the configured identity. Unity Catalog
permissions of that identity decide which catalogs, schemas, tables and rows
Trino can read.

:::{list-table} Databricks configuration properties
:widths: 35, 65
:header-rows: 1

* - Property name
  - Description
* - `databricks.catalog`
  - Unity Catalog catalog that the Trino catalog exposes. Defaults to the
    default catalog of the SQL warehouse.
* - `databricks.oauth.client-id`
  - Client ID of the service principal for OAuth machine-to-machine
    authentication.
* - `databricks.oauth.client-secret`
  - OAuth secret of the service principal.
:::

```{include} jdbc-common-configurations.fragment
```

```{include} query-comment-format.fragment
```

```{include} jdbc-domain-compaction-threshold.fragment
```

```{include} jdbc-case-insensitive-matching.fragment
```

(databricks-type-mapping)=
## Type mapping

Because Trino and Databricks each support types that the other does not, this
connector {ref}`modifies some types <type-mapping-overview>` when reading data.

### Databricks type to Trino type mapping

The connector maps Databricks types to the corresponding Trino types following
this table:

:::{list-table} Databricks type to Trino type mapping
:widths: 30, 30, 40
:header-rows: 1

* - Databricks type
  - Trino type
  - Notes
* - `BOOLEAN`
  - `BOOLEAN`
  -
* - `TINYINT`
  - `TINYINT`
  -
* - `SMALLINT`
  - `SMALLINT`
  -
* - `INT`
  - `INTEGER`
  -
* - `BIGINT`
  - `BIGINT`
  -
* - `FLOAT`
  - `REAL`
  -
* - `DOUBLE`
  - `DOUBLE`
  -
* - `DECIMAL(p, s)`
  - `DECIMAL(p, s)`
  -
* - `STRING`, `VARCHAR(n)`
  - `VARCHAR`
  - Without a length.
* - `BINARY`
  - `VARBINARY`
  -
* - `DATE`
  - `DATE`
  -
* - `TIMESTAMP`
  - `TIMESTAMP(6) WITH TIME ZONE`
  - A point in time. Values are returned in UTC.
* - `TIMESTAMP_NTZ`
  - `TIMESTAMP(6)`
  -
* - `ARRAY`, `MAP`, `STRUCT`, `VARIANT`
  - `VARCHAR`
  - The text the SQL warehouse returns for the value, which is JSON. Use
    [JSON functions](/functions/json) to read it. Operations on these columns
    are not pushed down.
* - `CHAR(n)`, `INTERVAL`
  - `VARCHAR`
  - The text the SQL warehouse returns for the value. Operations on these
    columns are not pushed down.
:::

No other types are supported, including `GEOGRAPHY`, `GEOMETRY` and `VOID`.

```{include} jdbc-type-mapping.fragment
```

(databricks-sql-support)=
## SQL support

The connector provides read access to data and metadata in Databricks. It
supports the {ref}`globally available <sql-globally-available>` and
{ref}`read operation <sql-read-operations>` statements.

Statements that write data or change metadata fail with an `Access Denied`
error.

```{include} jdbc-procedures-flush.fragment
```

## Performance

The connector includes a number of performance improvements, detailed in the
following sections.

### Table statistics

The connector reads the row count of a table from Unity Catalog, and Trino uses
it for [cost based optimizations](/optimizer/cost-based-optimizations). A row
count is available after `ANALYZE TABLE ... COMPUTE STATISTICS` ran in
Databricks. Set `statistics.enabled=false` to disable this.

Reading the row count is one statement on the SQL warehouse for each table of a
query. Set `metadata.cache-ttl`, or `metadata.statistics.cache-ttl` alone, so
that the row count is read once per table in that time and not for every query.

(databricks-pushdown)=
### Pushdown

The connector supports pushdown for a number of operations:

- {ref}`join-pushdown`
- {ref}`limit-pushdown`
- {ref}`topn-pushdown`

{ref}`Aggregate pushdown <aggregation-pushdown>` for the following functions:

- {func}`avg`
- {func}`count`
- {func}`max`
- {func}`min`
- {func}`sum`
- {func}`stddev`
- {func}`stddev_pop`
- {func}`stddev_samp`
- {func}`variance`
- {func}`var_pop`
- {func}`var_samp`
- {func}`covar_pop`
- {func}`covar_samp`
- {func}`corr`

```{include} pushdown-correctness-behavior.fragment
```

```{include} join-pushdown-enabled-false.fragment
```

#### Predicate pushdown support

The connector pushes down comparisons, `IN`, `IS NULL`, `nullif`, and their
combinations with `AND`, `OR` and `NOT`. Predicates with other functions,
`LIKE`, casts, or arithmetic are evaluated in Trino.

String comparisons are pushed down, because the default collation of
Databricks, `UTF8_BINARY`, compares strings like Trino does. For a column
defined with another collation in Databricks, the result of a pushed down
comparison, sort or grouping can differ from the result Trino computes.

## Limitations

- The connector cannot write data or change metadata.
- One Trino catalog exposes one Unity Catalog catalog.
- Each query uses the SQL warehouse, which must be running or allowed to start
  automatically. Listing schemas, tables and columns also uses it; consider
  setting `metadata.cache-ttl`.

## Examples

```sql
SHOW SCHEMAS FROM example;
SHOW TABLES FROM example.sales;
DESCRIBE example.sales.orders;

SELECT status, count(*), sum(total)
FROM example.sales.orders
WHERE ordered >= DATE '2024-01-01'
GROUP BY status;

-- join with another catalog
SELECT c.name, o.total
FROM example.sales.orders o
JOIN postgresql.public.customers c ON o.customer_id = c.id;
```

Use [](/sql/explain) to see which part of a query runs in Databricks.
