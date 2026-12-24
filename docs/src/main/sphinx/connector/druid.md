---
myst:
  substitutions:
      default_domain_compaction_threshold: '`256`'
---

# Druid connector

```{raw} html
<img src="../_static/img/druid.png" class="connector-logo">
```

The Druid connector allows querying an [Apache Druid](https://druid.apache.org/)
database from Trino.

## Requirements

To connect to Druid, you need:

- Druid version 0.22.0 or higher.
- Network access from the Trino coordinator and workers to your Druid broker.
  Port 8082 is the default port.

## Configuration

Create a catalog properties file that specifies the Druid connector by setting
the `connector.name` to `druid` and configuring the `connection-url` with
the JDBC string to connect to Druid.

For example, to access a database as `example`, create the file
`etc/catalog/example.properties`. Replace `BROKER:8082` with the correct
host and port of your Druid broker.

```properties
connector.name=druid
connection-url=jdbc:avatica:remote:url=http://BROKER:8082/druid/v2/sql/avatica/
```

You can add authentication details to connect to a Druid deployment that is
secured by basic authentication by updating the URL and adding credentials:

```properties
connection-url=jdbc:avatica:remote:url=http://BROKER:port/druid/v2/sql/avatica/;authentication=BASIC
connection-user=root
connection-password=secret
```

With Druid 39.0.0 or higher, you can use the
[Druid JDBC driver](https://druid.apache.org/docs/latest/querying/sql-jdbc)
instead of Avatica by setting a `connection-url` that starts with `jdbc:druid:`:

```properties
connection-url=jdbc:druid:http://BROKER:8082/druid/v2/sql/
```

The Druid JDBC driver uses the Druid SQL API and keeps no connection state on
the broker, so the URL can point to a load balancer in front of multiple
brokers. With Avatica, all requests of a connection must reach the same broker.

Now you can access your Druid database in Trino with the `example` catalog
name from the properties file.

The `connection-user` and `connection-password` are typically required and
determine the user credentials for the connection, often a service user. You can
use {doc}`secrets </security/secrets>` to avoid actual values in the catalog
properties files.

Additionally, the following configuration properties can be set depending
on the use-case:

:::{list-table} Druid Configuration Properties
:widths: 30, 35, 35
:header-rows: 1

* - Property Name
  - Description
  - Default
* - `druid.execution-timeout`
  - Query timeout for Druid queries, beyond which unfinished queries will be cancelled. Example: `10s`, `1m`, and `1000ms`.
  - `None`
:::

```{include} jdbc-authentication.fragment
```

```{include} jdbc-common-configurations.fragment
```

```{include} query-comment-format.fragment
```

```{include} jdbc-domain-compaction-threshold.fragment
```

```{include} jdbc-case-insensitive-matching.fragment
```

(druid-type-mapping)=
## Type mapping

Because Trino and Druid each support types that the other does not, this
connector {ref}`modifies some types <type-mapping-overview>` when reading data.

### Druid type to Trino type mapping

The connector maps Druid types to the corresponding Trino types according to the
following table:

:::{list-table} Druid type to Trino type mapping
:widths: 30, 30, 50
:header-rows: 1

* - Druid type
  - Trino type
  - Notes
* - `STRING`
  - `VARCHAR`
  -
* - `FLOAT`
  - `REAL`
  -
* - `DOUBLE`
  - `DOUBLE`
  -
* - `LONG`
  - `BIGINT`
  - Except for the special `_time` column, which is mapped to `TIMESTAMP`.
* - `TIMESTAMP`
  - `TIMESTAMP`
  - Only applicable to the special `_time` column.
:::

No other data types are supported.

For results that match Trino semantics, Druid must use SQL-compatible null
handling (`druid.generic.useDefaultValueForNull=false`), which preserves `NULL`
values for all data types. This is the default since Druid 28.0.0 and mandatory
from Druid 32.0.0; on earlier versions set it explicitly. With Druid's legacy null
handling (`druid.generic.useDefaultValueForNull=true`), `NULL` is replaced with
default values such as `0` for `LONG`, `0.0` for `DOUBLE`, and an empty string
`''` for `STRING`. Those results do not match Trino semantics, including for
{ref}`pushed-down aggregations <druid-pushdown>`.

```{include} jdbc-type-mapping.fragment
```

(druid-sql-support)=
## SQL support

The connector provides read access to data and metadata in the Druid database.
In addition to the [globally available](sql-globally-available) and [read
operation](sql-read-operations) statements, the connector supports the following
features:

- [](druid-procedures)
- [](druid-table-functions)

(druid-procedures)=
### Procedures

```{include} jdbc-procedures-flush.fragment
```
```{include} procedures-execute.fragment
```

(druid-table-functions)=
### Table functions

The connector provides specific {doc}`table functions </functions/table>` to
access Druid.

(druid-query-function)=
#### `query(varchar) -> table`

The `query` function allows you to query the underlying database directly. It
requires syntax native to Druid, because the full query is pushed down and
processed in Druid. This can be useful for accessing native features which are
not available in Trino or for improving query performance in situations where
running a query natively may be faster.

```{include} query-passthrough-warning.fragment
```

As an example, query the `example` catalog and use `STRING_TO_MV` and
`MV_LENGTH` from [Druid SQL's multi-value string functions](https://druid.apache.org/docs/latest/querying/sql-multivalue-string-functions.html)
to split and then count the number of comma-separated values in a column:

```
SELECT
  num_reports
FROM
  TABLE(
    example.system.query(
      query => 'SELECT
        MV_LENGTH(
          STRING_TO_MV(direct_reports, ",")
        ) AS num_reports
      FROM company.managers'
    )
  );
```

```{include} query-table-function-ordering.fragment
```

## Performance

(druid-pushdown)=
### Pushdown

The connector supports {ref}`aggregate pushdown <aggregation-pushdown>` for the following functions:

- {func}`avg`
- {func}`count`
- {func}`max`
- {func}`min`
- {func}`sum`

Pushed-down aggregations follow Trino's `NULL` semantics, which relies on Druid's
SQL-compatible null handling (`druid.generic.useDefaultValueForNull=false`, the
default since Druid 28.0.0). For example, `avg`, `min`, `max`, and `sum` over empty
input return `NULL` rather than Druid's legacy default values.

If your Druid cluster must keep legacy null handling enabled
(`druid.generic.useDefaultValueForNull=true`), disable aggregate pushdown so that
aggregation results stay consistent with Trino's `NULL` semantics. Set the
`aggregation-pushdown.enabled` catalog configuration property (or the
`aggregation_pushdown_enabled` catalog session property) to `false`.

```{include} pushdown-correctness-behavior.fragment
```

### Top-N pushdown

The connector supports {ref}`Top-N pushdown <topn-pushdown>` when the query
orders exclusively by the `__time` column, which is the only sort key Druid
supports for non-aggregating queries. Ordering by any other column is performed
by Trino.

### Predicate pushdown support

The connector supports {ref}`predicate expression pushdown <predicate-pushdown>`.
Comparisons between numeric columns (`=`, `<>`, `<`, `<=`, `>`, `>=`) are pushed down
to Druid rather than evaluated by Trino, including predicates that cannot be expressed
as a range, such as comparisons between two columns. Arithmetic operators and `LIKE`
expressions are not pushed down.
