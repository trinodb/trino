# Trino Salesforce connector

Query the standard and custom objects of a Salesforce organization with SQL. The connector calls the official
Salesforce APIs directly (REST, SOQL and Bulk API 2.0). It needs no JDBC driver, and it is **read-only**.

This README explains how the connector works from end to end. For every configuration property and the full type
mapping, see the [user documentation](../../docs/src/main/sphinx/connector/salesforce.md).

- [Terms](#terms)
- [Architecture](#architecture)
- [Connect](#connect)
- [Find your tables](#find-your-tables)
- [What happens when a query runs](#what-happens-when-a-query-runs)
- [Pushdown](#pushdown)
- [REST or Bulk API](#rest-or-bulk-api)
- [Failures and API limits](#failures-and-api-limits)
- [Troubleshooting](#troubleshooting)
- [Development](#development)

## Terms

| Term | Meaning |
| --- | --- |
| Object, record, field | What Salesforce calls a table, a row and a column |
| SOQL | The query language of Salesforce. It resembles SQL, but has no general joins |
| Catalog | A named connection in Trino, configured by one properties file |
| Pushdown | Letting Salesforce do a part of the query, so that fewer records travel to Trino |
| Run As user | The Salesforce user whose permissions decide what the catalog can read |

## Architecture

```mermaid
flowchart LR
    user["SQL client or<br/>SQL workbench"] -->|SQL| coordinator

    subgraph trino["Trino"]
        coordinator["Coordinator<br/>plans the query"]
        worker["Worker<br/>reads and processes rows"]
        metadata["SalesforceMetadata<br/>tables, columns, pushdown"]
        pages["SalesforcePageSource<br/>reads records"]
        client["SalesforceClient<br/>HTTP, retries, cache"]
        auth["SalesforceAuthenticator<br/>access token"]
        coordinator --> metadata --> client
        coordinator -->|one split| worker --> pages --> client
        client --> auth
    end

    subgraph salesforce["Salesforce organization"]
        token["/services/oauth2/token"]
        describe["sobjects and describe"]
        rest["REST query"]
        bulk["Bulk API 2.0 query job"]
    end

    auth --> token
    client --> describe
    client --> rest
    client --> bulk
```

| Class | Responsibility |
| --- | --- |
| `SalesforcePlugin`, `SalesforceConnectorFactory`, `SalesforceModule` | Register the connector and wire its parts |
| `SalesforceConfig` | The `salesforce.*` catalog properties and their validation |
| `SalesforceAuthenticator` | Gets an access token, and replaces it when Salesforce rejects it |
| `SalesforceClient` | All HTTP calls, retries, the metadata cache, and API usage tracking |
| `SalesforceMetadata` | Lists tables and columns, and decides what is pushed down |
| `SalesforceTableHandle` | What was pushed down so far: filter, sort, limit and aggregation |
| `SalesforceQueryBuilder` | Turns the table handle into SOQL |
| `SalesforceSplitManager` | Creates the single split of a table scan |
| `SalesforcePageSourceProvider` | Chooses between the REST and the Bulk API |
| `SalesforcePageSource` | Reads one result page at a time, and cleans up Bulk API jobs |
| `SalesforceTypeMapping` | Maps Salesforce types and values to Trino |

## Connect

### 1. Prepare Salesforce

Create an External Client App with the OAuth 2.0 client credentials flow, and choose its Run As user. The user needs
the **API Enabled** permission, and read access to the objects and fields to query.
[Salesforce organization setup](../../research/salesforce/org-setup.md) shows every step.

You then have three values:

| Value | Where it comes from |
| --- | --- |
| Instance URL | The My Domain URL, such as `https://example.my.salesforce.com`. Not the `lightning.force.com` URL of the browser |
| Client ID | The **Consumer Key** of the app |
| Client secret | The **Consumer Secret** of the app |

### 2. Create the catalog

Create `etc/catalog/salesforce.properties` on the coordinator and on every worker. The file name is the catalog name.

```properties
connector.name=salesforce
salesforce.instance-url=${ENV:SALESFORCE_INSTANCE_URL}
salesforce.auth-type=OAUTH2
salesforce.client-id=${ENV:SALESFORCE_CLIENT_ID}
salesforce.client-secret=${ENV:SALESFORCE_CLIENT_SECRET}
```

Set the three environment variables for the Trino process and restart it. Do not write secrets into the file.

`salesforce.auth-type` can also be `JWT`, which signs in with a private key instead of a secret, or `ACCESS_TOKEN`, for
development only.

To run it locally with Docker, put the variables in `docker/cdata/.env` and run `make dev` in
[`docker/cdata`](../../docker/cdata). The SQL workbench is then at <http://localhost:8080/ui/workbench>.

### 3. Check the connection

```sql
SHOW TABLES FROM salesforce.default LIKE 'opportunity%';
```

```sql
SELECT name, industry FROM salesforce.default.account LIMIT 10;
```

## Find your tables

There is one schema, `default`. Each object that the Run As user can query is a table in it.

**Names are the Salesforce API names in lower case, and those of standard objects are singular:**

| In the Salesforce UI | Table in Trino |
| --- | --- |
| Accounts | `salesforce.default.account` |
| Contacts | `salesforce.default.contact` |
| Opportunities | `salesforce.default.opportunity` |
| Leads | `salesforce.default.lead` |
| Cases | `salesforce.default."case"` (quoted, as `case` is an SQL keyword) |
| A custom object `Invoice__c` | `salesforce.default.invoice__c` |
| `Invoice__c` of a package `ns` | `salesforce.default.ns__invoice__c` |

An organization can have more than 1000 tables, so search for them. In the SQL workbench:

1. In **Data Explorer**, expand `salesforce`, then `default`. The search covers only what was expanded before.
2. Type the singular name, such as `opportunity`, in **Search loaded objects**.

SQL works in every client:

```sql
SELECT table_name
FROM salesforce.information_schema.tables
WHERE table_schema = 'default' AND table_name LIKE '%opportunit%';
```

```sql
SHOW COLUMNS FROM salesforce.default.opportunity;
```

`SHOW COLUMNS` also shows the label of each field, the object that a lookup field refers to, and whether Salesforce
can filter, sort and group by the field.

Lookup fields join objects:

```sql
SELECT a.name AS account, o.name AS opportunity, o.stagename, o.amount
FROM salesforce.default.account a
JOIN salesforce.default.opportunity o ON o.accountid = a.id
WHERE o.closedate >= DATE '2026-01-01'
ORDER BY o.amount DESC
LIMIT 10;
```

## What happens when a query runs

```mermaid
sequenceDiagram
    actor User
    participant C as Trino coordinator
    participant W as Trino worker
    participant S as Salesforce

    User->>C: SQL query
    opt No access token yet
        C->>S: Request a token
        S-->>C: Access token
    end
    opt Not in the metadata cache
        C->>S: List objects, describe the object
        S-->>C: Names, fields, types, capabilities
    end
    Note over C: Plan the query and collect<br/>what Salesforce can do
    C->>W: One split with the table handle
    Note over W: Build the SOQL, choose REST or Bulk
    loop Until the last page
        W->>S: Request the next page
        S-->>W: Records
        Note over W: Convert values to Trino types
    end
    Note over W: Do what was not pushed down
    W-->>C: Rows
    C-->>User: Result
```

1. **Sign in.** The first request gets an access token. The coordinator and each worker keep their own until Salesforce
   rejects it, then get a new one.
2. **Resolve names.** `account` becomes the object `Account`, and its description provides the columns. Both are cached
   for 10 minutes (`salesforce.metadata.cache-ttl`), so a new object or field can take that long to appear.
3. **Plan.** Trino offers the filter, limit, sort and aggregation to the connector, one after the other. The connector
   accepts what Salesforce computes with the same result, and records it in the table handle.
4. **Build the SOQL.** Only the columns that the query needs are selected. `SELECT *` therefore costs the most.
5. **Read.** One worker reads the result page by page, and holds one page in memory. There is one split for each table
   scan, because Salesforce has no stable way to divide a result. A larger cluster does not read one object faster.
6. **Finish.** Trino does the rest: joins, remaining filters, grouping and sorting.

### Example

```sql
SELECT name
FROM salesforce.default.account
WHERE numberofemployees > 100
LIMIT 3;
```

Salesforce receives this SOQL, and returns three records with one field:

```sql
SELECT Name FROM Account WHERE NumberOfEmployees > 100 LIMIT 3
```

## Pushdown

The rule is that **a result must be the same with and without pushdown**. When Salesforce could answer differently from
Trino, Trino does the work.

| Part of the query | Done by Salesforce | Why not always |
| --- | --- | --- |
| Selected columns | Always | |
| `=`, `<`, `>`, `BETWEEN`, `IN`, `IS NULL` on numbers, dates and timestamps | Yes | The field must be filterable |
| `=` on checkboxes | Yes | |
| `=` and `IN` on text, picklists and IDs | Yes, then checked again by Trino | Salesforce ignores case: `'energy'` also matches `Energy` |
| `<`, `>`, `LIKE` and functions on text | No | Salesforce compares and sorts text by other rules |
| `AND` | Yes, for each part that qualifies | |
| `OR` on one column | Yes | |
| `OR` across columns | No | |
| `LIMIT` | Yes, when Trino has no filter left to apply | Otherwise too few rows could remain |
| `ORDER BY ... LIMIT` on numbers, dates and timestamps | Yes | Text and currency are sorted by Trino |
| `count`, `min`, `max`, `sum`, `avg` without `GROUP BY` | Mostly, see below | |
| `GROUP BY` | Off by default | Salesforce fails a grouped query with more than 2000 groups |
| `JOIN` | No | Each table is read with its own filters, then Trino joins them |

Details of aggregations:

- `count(*)` and `count(x)` are pushed down.
- `count(DISTINCT x)`, `min` and `max` are pushed down, except on text.
- `sum` is pushed down for `DOUBLE` and `BIGINT`, and `avg` for `DOUBLE` only.
- No aggregation of a `currency` field is pushed down, because Salesforce converts the amounts in an organization with
  several currencies.
- One aggregation that does not qualify keeps all of them in Trino.
- `salesforce.group-by-pushdown.enabled=true` allows `GROUP BY` on checkbox, number, date, timestamp and ID fields.
  Grouping by text, such as `industry`, stays in Trino.

### See what is pushed down

Put `EXPLAIN` before a query and look at the table scan. What follows `salesforce:` is done by Salesforce, and
`filterPredicate` is done by Trino.

```sql
EXPLAIN SELECT name FROM salesforce.default.account WHERE industry = 'Energy';
```

These lines are from real plans:

| Query on `account` | Table scan in the plan | Meaning |
| --- | --- | --- |
| `WHERE numberofemployees > 1000` | `TableScan[table = salesforce:Account WHERE NumberOfEmployees > 1000]` | Salesforce does all of it |
| `WHERE industry = 'Energy'` | `ScanFilterProject[table = salesforce:Account WHERE Industry = 'Energy', filterPredicate = (industry = varchar 'Energy')]` | Salesforce filters, Trino checks the case |
| `WHERE name LIKE 'Harbor%'` | `ScanFilter[table = salesforce:Account, filterPredicate = $like(...)]` | Trino reads every account |
| `WHERE numberofemployees > 100 LIMIT 3` | `TableScan[table = salesforce:Account WHERE NumberOfEmployees > 100 LIMIT 3]` | Three records are read |
| `ORDER BY numberofemployees DESC LIMIT 5` | `TableScan[table = salesforce:Account ORDER BY [NumberOfEmployees DESC NULLS LAST] LIMIT 5]` | Five records are read. Trino sorts them again |
| `count(*), max(numberofemployees)` | `TableScan[table = salesforce:Account GROUP BY []]` | One row is read. `GROUP BY []` is an aggregation without groups |
| `count(*) ... GROUP BY industry` | `Aggregate` above `TableScan[table = salesforce:Account]` | Trino reads every account and groups |

### Write queries that are fast

- Name the columns instead of using `SELECT *`.
- Filter on a number, date or ID, or with `=` on text.
- When you need `LIKE` or `OR` across columns, add a filter that can be pushed down, such as a date range.
- Filter both sides of a join. The connector does not use the join itself to reduce what it reads.

## REST or Bulk API

```mermaid
flowchart TD
    start["Table scan"] --> able{"Aggregation, sort, or an<br/>address or location column?"}
    able -->|yes| rest["REST API<br/>up to 2000 records a page"]
    able -->|no| long{"SOQL too long for a URL?"}
    long -->|yes| bulk["Bulk API 2.0<br/>asynchronous job, CSV pages"]
    long -->|no| mode{"salesforce.query-mode"}
    mode -->|REST| rest
    mode -->|BULK| bulk
    mode -->|AUTO| limit{"LIMIT up to 100,000?"}
    limit -->|yes| rest
    limit -->|no| count{"More than 100,000<br/>matching records?"}
    count -->|no| rest
    count -->|yes| bulk
```

`AUTO` is the default. It asks Salesforce for the number of matching records, which costs one more request. Change the
threshold with `salesforce.bulk.row-threshold`. If the count fails, the scan uses REST.

A Bulk API job is checked every 2 seconds, aborted when the query is cancelled, and deleted at the end. A scan can take
30 minutes in total (`salesforce.query-timeout`).

An aggregation, sort, address or location column whose SOQL is too long for a URL fails. Select fewer columns.

## Failures and API limits

| Situation | What the connector does |
| --- | --- |
| Token rejected (HTTP 401) | Gets a new token once and repeats the request |
| HTTP 429, 502, 503 or 504 | Retries 3 times, after 1, 2 and 4 seconds |
| No response | Retries in the same way, except when creating a Bulk API job, which could create it twice |
| Value does not fit its type | Fails the query. Values are never rounded or cut |
| Redirect to another address | Fails, so that the token is not sent to another host |

Every request counts against the daily API allocation of the organization, which other integrations share. Set
`salesforce.api-usage-threshold=0.8` to refuse new scans when 80% is used. The connector publishes usage, requests,
failures, retries and latency as JMX metrics in the `trino.plugin.salesforce` domain.

Listing the columns of all tables, such as `information_schema.columns` without a filter on `table_name`, costs one
request for each object that is not cached: more than 1000 in a large organization.

### Security

- Everyone who can query the catalog sees what the Run As user can see. Use a dedicated user with as little access as
  needed, and limit who can use the catalog with Trino access control.
- Field and object names are validated, and values are escaped, before they become part of the SOQL.
- Error messages do not contain tokens or secrets.

## Troubleshooting

| Symptom | Cause and solution |
| --- | --- |
| `accounts` or `opportunities` does not exist | Names are singular: `account`, `opportunity` |
| The workbench search finds nothing | Expand `salesforce` and `default` first. The search covers only loaded objects |
| The workbench shows fewer rows than expected | Check **Limit** at the top right. It applies in addition to the `LIMIT` of the query |
| A table is missing | The Run As user has no read access to the object, or Salesforce does not allow queries on it |
| A column is missing | The Run As user has no access to the field, the field is `base64`, or it is newer than the metadata cache |
| The catalog is missing | The plugin or its properties file is not installed on the server. See the server log |
| `SALESFORCE_AUTHENTICATION_ERROR` | Wrong client ID or secret, flow not enabled, no Run As user, or not the My Domain URL |
| `SALESFORCE_API_LIMIT_EXCEEDED` | The API allocation, or the configured threshold, is used up |
| `SALESFORCE_QUERY_TIMEOUT` | The scan took longer than `salesforce.query-timeout` |
| `INSERT`, `UPDATE` or `DELETE` fails | The connector is read-only |
| A query is slow | Use `EXPLAIN` to see which filters reach Salesforce |

## Development

Run from the root of the repository:

```bash
./mvnw -pl plugin/trino-salesforce test
```

| Test | Covers |
| --- | --- |
| `TestSalesforceConnector` | SQL queries and pushdown, against a simulated Salesforce server |
| `TestSalesforceClient` | Sign-in, retries, paging and Bulk API jobs |
| `TestSalesforceQueryBuilder` | The generated SOQL |
| `TestSalesforceTypeMapping`, `TestSalesforceConfig`, `TestSalesforcePlugin` | Types, properties and creation of the connector |
| `TestSalesforceLive` | A real organization. Skipped unless the `SALESFORCE_*` variables above are set |

`SalesforceQueryRunner` starts Trino with the Web UI on port 8080 for the organization in the same variables.

To fill a test organization, see `salesforce_mock_data.py` in [`docker/cdata/bin`](../../docker/cdata/bin). The reasons for
the design are in the [design notes](../../research/salesforce/README.md).
