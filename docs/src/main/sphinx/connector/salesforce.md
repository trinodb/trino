# Salesforce connector

The Salesforce connector allows querying the standard and custom objects of a
[Salesforce](https://www.salesforce.com) organization as tables. It uses the
Salesforce REST API, SOQL and Bulk API 2.0 directly, and needs no JDBC driver.

The connector is read-only.

## Requirements

To connect to Salesforce, you need:

- A Salesforce organization with API access, and its My Domain URL, such as
  `https://example.my.salesforce.com`.
- An external client app or a connected app with the OAuth 2.0 client
  credentials flow or the JWT bearer flow enabled.
- A Salesforce user for the app to run as, with the **API Enabled** permission
  and read access to the objects and fields to query.
- Network access from the Trino coordinator and workers to the My Domain URL
  on port 443.

## Configuration

Create a catalog properties file that specifies the Salesforce connector by
setting the `connector.name` to `salesforce`.

For example, to access an organization as the `example` catalog, create the
file `etc/catalog/example.properties`:

```properties
connector.name=salesforce
salesforce.instance-url=${ENV:SALESFORCE_INSTANCE_URL}
salesforce.auth-type=OAUTH2
salesforce.client-id=${ENV:SALESFORCE_CLIENT_ID}
salesforce.client-secret=${ENV:SALESFORCE_CLIENT_SECRET}
salesforce.query-mode=AUTO
```

Keep credentials out of the file with [secrets](/security/secrets).

The following table contains a list of all available configuration properties.

:::{list-table} Salesforce configuration properties
:widths: 40, 60
:header-rows: 1

* - Property name
  - Description
* - `salesforce.instance-url`
  - My Domain URL of the organization. Required. It must use `https`. For a
    sandbox, use the My Domain URL of the sandbox.
* - `salesforce.api-version`
  - Salesforce REST API version. The connector checks at the first metadata
    request that the organization offers it. Use version `50.0` or later.
    Defaults to `62.0`.
* - `salesforce.auth-type`
  - `OAUTH2` for the OAuth 2.0 client credentials flow, `JWT` for the OAuth 2.0
    JWT bearer flow, or `ACCESS_TOKEN` for a fixed access token. Defaults to
    `OAUTH2`.
* - `salesforce.client-id`
  - Consumer key of the app. Required for `OAUTH2` and `JWT`.
* - `salesforce.client-secret`
  - Consumer secret of the app. Required for `OAUTH2`.
* - `salesforce.access-token`
  - Access token for `ACCESS_TOKEN`. The connector cannot renew it, so use it
    for development only.
* - `salesforce.jwt.username`
  - Salesforce user that the JWT bearer flow requests a token for.
* - `salesforce.jwt.private-key-file`
  - PEM file with the PKCS #8 RSA private key that signs the JWT. The matching
    certificate must be uploaded to the app.
* - `salesforce.jwt.audience`
  - Audience of the JWT. Defaults to `https://login.salesforce.com`. Use
    `https://test.salesforce.com` for a sandbox.
* - `salesforce.oauth.token-url`
  - OAuth token endpoint. Defaults to `/services/oauth2/token` of the instance
    URL.
* - `salesforce.query-mode`
  - `REST`, `BULK` or `AUTO`. See [](salesforce-query-modes). Defaults to
    `AUTO`.
* - `salesforce.query-timeout`
  - Maximum [duration](prop-type-duration) of a table scan, including the wait
    for a Bulk API job. Defaults to `30m`.
* - `salesforce.max-retries`
  - Number of times a failed read request is retried. Defaults to `3`.
* - `salesforce.retry-backoff`
  - [Duration](prop-type-duration) to wait before the first retry. It doubles
    with each further retry. Defaults to `1s`.
* - `salesforce.api-usage-threshold`
  - Fraction of the daily API request allocation of the organization at which
    the connector refuses new table scans. The connector reads the usage
    again before it refuses a scan. Defaults to `1.0`.
* - `salesforce.metadata.cache-ttl`
  - [Duration](prop-type-duration) for which the list of objects and the
    object descriptions are cached. `0s` disables the cache. Defaults to `10m`.
* - `salesforce.metadata.cache-maximum-size`
  - Maximum number of cached object descriptions. Defaults to `10000`.
* - `salesforce.rest.batch-size`
  - Number of records requested per REST query response, from `200` to `2000`.
    Defaults to `2000`.
* - `salesforce.bulk.row-threshold`
  - Number of matching records above which the `AUTO` query mode uses the Bulk
    API. Defaults to `100000`.
* - `salesforce.bulk.poll-interval`
  - [Duration](prop-type-duration) between status checks of a Bulk API query
    job. Defaults to `2s`.
* - `salesforce.bulk.results-page-size`
  - Number of records requested per Bulk API result page. Defaults to `10000`.
* - `salesforce.group-by-pushdown.enabled`
  - Push down aggregations with `GROUP BY`. See
    [](salesforce-pushdown). Defaults to `false`.
:::

The connection pool and the timeouts of the HTTP client are set with the
`salesforce.http-client.` prefix, for example
`salesforce.http-client.connect-timeout`,
`salesforce.http-client.request-timeout` and
`salesforce.http-client.max-connections-per-server`.

### Authentication

Every query of a catalog runs as one Salesforce user: the **Run As** user of
the client credentials flow, the user named by `salesforce.jwt.username`, or
the owner of the access token. The object, field and record permissions of
that user decide what the catalog can read. Use a dedicated integration user
with read access to no more than the catalog needs, and control who may query
the catalog with Trino [access control](/security).

For the steps to create an external client app with the client credentials flow
and obtain the client id and secret, see the connector's `research/salesforce/org-setup.md`.

Salesforce does not state how long an access token is valid. The connector
keeps a token until Salesforce rejects it, then requests a new one and repeats
the request.

(salesforce-query-modes)=
### Query modes

REST
: Records are read with the REST API query resource, 2000 at a time. Suited to
  selective queries and previews.

BULK
: Records are read with a Bulk API 2.0 query job, which Salesforce runs
  asynchronously. Suited to reading large parts of an object. The job is
  aborted when the query is cancelled, and deleted when the scan ends.

AUTO
: The connector asks Salesforce for the number of matching records, and uses
  the Bulk API when that number exceeds `salesforce.bulk.row-threshold`. A
  query with a `LIMIT` up to the threshold uses the REST API without counting.

In every mode, the REST API is used when the Bulk API cannot run the query: an
aggregation, a sort, or a selected address or geolocation field. The Bulk API
is used for a query that is too long for a REST request, which is limited to
16384 bytes.

## Schemas and tables

The connector exposes one schema, `default`. Each object that the Salesforce
user can query is a table, including custom objects such as `invoice__c` and
objects of managed packages such as `ns__invoice__c`. Objects that Salesforce
marks as not queryable are not listed.

Table and column names are the Salesforce API names in lower case. Salesforce
API names are unique regardless of case, so the names do not collide.

`SHOW COLUMNS` shows the label of each field as the comment, with the
referenced objects and the relationship name for lookup and master-detail
fields. The `Extra` column shows whether the field is filterable, sortable and
groupable in Salesforce.

```sql
SHOW TABLES FROM example.default;
SHOW COLUMNS FROM example.default.account;
SELECT name, annualrevenue FROM example.default.account WHERE numberofemployees > 100;
```

Listing the columns of all tables, such as an unfiltered query on
`information_schema.columns`, costs one API request for each object that is
not cached. The connector sends up to eight of these requests at a time.

(salesforce-type-mapping)=
## Type mapping

The connector maps Salesforce field types to Trino types as follows. A value
that does not fit the Trino type fails the query. It is never truncated.

:::{list-table} Salesforce to Trino type mapping
:widths: 35, 25, 40
:header-rows: 1

* - Salesforce type
  - Trino type
  - Notes
* - `id`, `reference`
  - `VARCHAR(18)`
  -
* - `string`, `picklist`, `combobox`, `email`, `phone`, `url`, `textarea`,
    `encryptedstring`
  - `VARCHAR`
  - Includes long and rich text areas
* - `boolean`
  - `BOOLEAN`
  -
* - `int`
  - `INTEGER`
  -
* - `long`
  - `BIGINT`
  -
* - `double`
  - `DOUBLE`
  -
* - `currency`, `percent`
  - `DOUBLE`
  - Salesforce returns more decimal places than the field declares when they
    were stored through its API. Use `CAST(amount AS DECIMAL(18, 2))` for a
    fixed number of decimal places
* - `date`
  - `DATE`
  -
* - `datetime`
  - `TIMESTAMP(3) WITH TIME ZONE`
  - In UTC
* - `time`
  - `TIME(3)`
  -
* - `multipicklist`
  - `VARCHAR`
  - The selected values separated by `;`. Use `split(column, ';')`
* - `address`, `location`
  - `VARCHAR`
  - The compound value as JSON. Use the [JSON functions](/functions/json), or
    the component fields such as `billingcity`
* - `base64`
  - Not exposed
  - A query returns a URL of the content, not the content
* - Any other type
  - `VARCHAR`
  -
:::

Salesforce stores an empty text as `NULL`.

## SQL support

The connector provides [globally available](sql-globally-available) and
[read operation](sql-read-operations) statements to access data and metadata
in Salesforce. Write operations are not supported.

## Performance

(salesforce-pushdown)=
### Pushdown

The connector translates the following operations to SOQL, when Salesforce
evaluates them with the same result as Trino. Everything else is evaluated by
Trino. `EXPLAIN` shows what is pushed down in the table scan, for example
`Account WHERE NumberOfEmployees > 100 LIMIT 3`.

Predicates
: Comparisons, ranges, `IN`, `IS NULL` and `IS NOT NULL` on filterable boolean,
  number, date and timestamp fields, combined with `AND`, and with `OR` on the
  same field. Conditions with `OR` across different fields are evaluated by
  Trino.

  Equality and `IN` on text and ID fields are sent to Salesforce to reduce the
  records read, and applied again by Trino, because Salesforce compares text
  regardless of case. Other comparisons of text are evaluated by Trino only.

  A value that Salesforce rejects in a query is compared by Trino only. This
  applies to integers beyond 2147483647, numbers from 1e24, dates before 1700
  or after 4000, and text that is not a record ID compared with an ID field.

Limit
: [](limit-pushdown), when no predicate remains for Trino to evaluate.

Top-N
: [](topn-pushdown) for sortable number, date and timestamp fields. Salesforce
  sorts text by the locale of its user, so text is sorted by Trino.

Aggregates
: [](aggregation-pushdown) without `GROUP BY` for `count(*)`, `count(x)`,
  `count(DISTINCT x)`, `sum`, `min`, `max` and `avg`, on fields that Salesforce
  can aggregate. `count(DISTINCT x)`, `min` and `max` are not pushed down for
  text, `avg` is pushed down for `DOUBLE` only, and `sum` is not pushed down
  for `INTEGER` fields. Some objects, such as `flowdefinitionview`, cannot be
  counted by Salesforce. Trino counts their records.

  Aggregations with `GROUP BY` are pushed down when
  `salesforce.group-by-pushdown.enabled` is `true`, for grouping on boolean,
  number, date and ID fields. Salesforce does not page the result of such a
  query, and fails it when it has more than 2000 groups.

Sorting and aggregating `currency` fields is left to Trino, because Salesforce
converts the amounts in an organization with multiple currencies.

Joins are evaluated by Trino.

### API usage

Every request counts against the API request allocation of the organization.
The connector reads the usage that Salesforce reports with each response, and
exposes it together with request counts, failures, retries and latency as JMX
metrics in the `trino.plugin.salesforce` domain, named after the catalog.

Read requests that fail with HTTP status 429, 502, 503 or 504, or without a
response, are retried. The creation of a Bulk API job is not repeated after a
failure without a response, so that no second job is created. An exhausted
allocation fails the query.

A table scan is a single split. Salesforce offers no stable way to divide a
query result, so the connector does not read an object in parallel.

## Limitations

- Relationship queries are not pushed down. Join the tables in Trino.
- A REST query result expires in Salesforce after some time without being
  read. A query whose result expires fails, and must be run again.
- The Bulk API cannot return address and geolocation fields.
- Some system objects, such as `fielddefinition` and `contentdocumentlink`, can
  only be queried with a filter that Salesforce requires. The error message
  names it.
- A few system objects, such as `datatype`, return one page of records only.
  Reading more fails the query. Add a `LIMIT` of up to 2000.
