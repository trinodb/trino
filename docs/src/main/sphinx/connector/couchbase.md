# Couchbase connector

The Couchbase connector allows querying data stored in a
[Couchbase](https://www.couchbase.com/) cluster. This document describes how to
configure a catalog with the Couchbase connector to run SQL queries against
Couchbase collections.

The connector is read-only.

## Requirements

To connect to Couchbase, you need:

- Couchbase Server 7.0 or higher, with the Query service enabled.
- Network access from the Trino coordinator and workers to the Couchbase
  cluster.
- A primary index, or another index usable for `ORDER BY META().id`, on every
  collection you want to query.

## Configuration

Create a catalog properties file that specifies the Couchbase connector by
setting the `connector.name` to `couchbase`.

For example, to access a cluster as the `example` catalog, create the file
`etc/catalog/example.properties`.

```text
connector.name=couchbase
couchbase.cluster=couchbase://couchbase.example.com
couchbase.username=trino
couchbase.password=secret
couchbase.bucket=travel
couchbase.scope=inventory
couchbase.schema-folder=etc/couchbase-schema
```

:::{list-table} Couchbase configuration properties
:widths: 40, 60
:header-rows: 1

* - Property name
  - Description
* - `couchbase.cluster`
  - Connection string of the cluster. Defaults to `couchbase://localhost`.
* - `couchbase.username`, `couchbase.password`
  - Credentials for password authentication. Required unless
    `couchbase.tls-key` is set.
* - `couchbase.tls-key`
  - Path to, or PEM content of, the client private key for mutual TLS.
* - `couchbase.tls-key-password`
  - Password of the client private key.
* - `couchbase.tls-client-certificate`
  - Path to the client certificate chain for mutual TLS.
* - `couchbase.tls-certificate`
  - Path to the cluster root certificate used as trust anchor.
* - `couchbase.bucket`
  - Bucket to read from. Defaults to `default`.
* - `couchbase.scope`
  - Scope to read from. Defaults to `_default`.
* - `couchbase.schema-folder`
  - Folder with the table definitions. Defaults to `couchbase-schema`.
* - `couchbase.timeouts`
  - Timeout for key-value and query operations. Defaults to `60s`.
* - `couchbase.page-size`
  - Maximum number of rows fetched by a single query. Defaults to `5000`.
:::

## Table definitions

The configured scope is exposed as a single schema, named after the scope, and
each collection as a table. Collections are described by a JSON file named
`<collection>.json` in the schema folder. For example,
`etc/couchbase-schema/airline.json`:

```json
{
  "columns": [
    {"name": "name", "type": "varchar"},
    {"name": "id", "type": "bigint"},
    {"name": "active", "type": "boolean"}
  ]
}
```

Only collections with a definition file are visible. Each column reads the
top-level document field of the same name.

(couchbase-type-mapping)=
## Type mapping

:::{list-table}
:widths: 30, 70
:header-rows: 1

* - Type in definition file
  - Notes
* - `bigint`, `double`, `boolean`
  - Values of a different JSON type are returned as `NULL`.
* - `varchar`
  - Nested objects and arrays are returned as JSON text.
:::

Missing fields and JSON `null` are returned as `NULL`.

(couchbase-sql-support)=
## SQL support

The connector supports [](/sql/select), [](/sql/show-schemas),
[](/sql/show-tables), and [](/sql/describe). No predicates, projections beyond
the selected columns, or limits are pushed down, and each table is read by a
single split.
