# Web UI

Trino provides a web-based user interface (UI) for monitoring a Trino cluster
and managing queries. The Web UI is accessible on the coordinator via
HTTP or HTTPS, using the corresponding port number specified in the coordinator
{ref}`config-properties`. It can be configured with {doc}`/admin/properties-web-interface`.
The Web UI is available at `/ui`. The legacy Web UI remains available at
`/ui/legacy`.

The Web UI can be disabled entirely with the `web-ui.enabled` property.

(web-ui-authentication)=
## Authentication

The Web UI requires users to authenticate. If Trino is not configured to require
authentication, then any username can be used, and no password is required or
allowed. Typically, users login with the same username that they use for
running queries.

If no system access control is installed, then all users are able to view and kill
any query. This can be restricted by using {ref}`query rules <query-rules>` with the
{doc}`/security/built-in-system-access-control`. Users always have permission to view
or kill their own queries.

### Password authentication

Typically, a password-based authentication method
such as {doc}`LDAP </security/ldap>` or {doc}`password file </security/password-file>`
is used to secure both the Trino server and the Web UI. When the Trino server
is configured to use a password authenticator, the Web UI authentication type
is automatically set to `FORM`. In this case, the Web UI displays a login form
that accepts a username and password.

### Fixed user authentication

If you require the Web UI to be accessible without authentication, you can set a fixed
username that will be used for all Web UI access by setting the authentication type to
`FIXED` and setting the username with the `web-ui.user` configuration property.
If there is a system access control installed, this user must have permission to view
(and possibly to kill) queries.

### Other authentication types

The following Web UI authentication types are also supported:

- `CERTIFICATE`, see details in {doc}`/security/certificate`
- `KERBEROS`, see details in {doc}`/security/kerberos`
- `JWT`, see details in {doc}`/security/jwt`
- `OAUTH2`, see details in {doc}`/security/oauth2`

For these authentication types, the username is defined by {doc}`/security/user-mapping`.

(web-ui-overview)=
## User interface overview

The main page has a list of queries along with information like unique query ID, query text,
query state, percentage completed, username and source from which this query originated.
The currently running queries are at the top of the page, followed by the most recently
completed or failed queries.

The possible query states are as follows:

- `QUEUED` -- Query has been accepted and is awaiting execution.
- `PLANNING` -- Query is being planned.
- `STARTING` -- Query execution is being started.
- `RUNNING` -- Query has at least one running task.
- `BLOCKED` -- Query is blocked and is waiting for resources (buffer space, memory, splits, etc.).
- `FINISHING` -- Query is finishing (e.g. commit for autocommit queries).
- `FINISHED` -- Query has finished executing and all output has been consumed.
- `FAILED` -- Query execution failed.

The `BLOCKED` state is normal, but if it is persistent, it should be investigated.
It has many potential causes: insufficient memory or splits, disk or network I/O bottlenecks, data skew
(all the data goes to a few workers), a lack of parallelism (only a few workers available), or computationally
expensive stages of the query following a given stage.  Additionally, a query can be in
the `BLOCKED` state if a client is not processing the data fast enough (common with "SELECT \*" queries).

For more detailed information about a query, simply click the query ID link.
The query detail page has a summary section, graphical representation of various stages of the
query and a list of tasks. Each task ID can be clicked to get more information about that task.

The summary section has a button to kill the currently running query. There are two visualizations
available in the summary section: task execution and timeline. The full JSON document containing
information and statistics about the query is available by clicking the *JSON* link. These visualizations
and other statistics can be used to analyze where time is being spent for a query.

(web-ui-sql-workbench)=
## SQL workbench

The Web UI includes a SQL workbench at `/ui/workbench`, linked from the
navigation of the Web UI. Use it to browse catalogs, schemas, tables and
columns, and to write and run SQL statements:

* The data explorer is a searchable tree of catalogs, schemas, tables and
  columns, with table types and column data types. Each level is loaded when
  you expand its parent, using `SHOW CATALOGS`, `SHOW SCHEMAS`,
  `information_schema.tables` and `DESCRIBE`, and cached for the metadata cache
  lifetime in the settings. It works with every configured catalog. Refresh a
  single catalog, schema or table from its menu, or everything with the refresh
  button.
* Right-click a table, or use its menu button, to preview its data, describe
  it, show its DDL with `SHOW CREATE TABLE`, copy its qualified name, generate
  a `SELECT` query, or add it to the favorites. Favorite and recently used
  tables are listed above the tree. The menu of a schema sets it as the default
  catalog and schema of the active query tab.
* The explorer only shows tables you can query. When you expand a schema, it
  reads one row of each table with `SELECT 1 FROM <table> LIMIT 1`, and hides
  the tables for which this fails. This runs one statement per table, so you can
  turn it off with **Only show tables I can query** in the settings. Schemas
  with more than 500 tables are not checked.
* The editor supports multiple tabs that you can rename, duplicate and close
  from their context menu. A dot marks tabs with text that is not saved as a
  query. The editor autocompletes SQL keywords and object names, and marks the
  location of an error reported by the server. The toolbar shows the default
  catalog and schema of the tab, and the result row limit.
* Results are fetched incrementally and shown in a grid with resizable columns,
  sorting, filtering, paging, copying of cells, rows and results, and export to
  CSV, JSON and Excel. The header shows the query ID, execution time, returned
  rows, scanned data, status, and the progress of a running query. Further tabs
  show query statistics, errors and warnings, and the execution plan as stages
  and operators, produced with `EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON)`.
* The top bar shows whether the coordinator is reachable, and the number of
  active workers, running queries and queued queries.
* The sidebar and the results panel can be resized and collapsed, and the
  results can be maximized over the editor. The theme follows the system, or
  can be switched to light or dark.
* Tabs, saved queries, favorites, the searchable query history and settings are
  stored in the local storage of the browser. Credentials are never stored.

The editor uses the following keyboard shortcuts:

| Shortcut | Action |
| --- | --- |
| {kbd}`Ctrl+Enter` or {kbd}`Cmd+Enter` | Run the selected SQL, or the statement at the cursor |
| {kbd}`Ctrl+Shift+E` or {kbd}`Cmd+Shift+E` | Show the execution plan of the statement |
| {kbd}`Shift+Alt+F` | Format the SQL text |
| {kbd}`Ctrl+S` or {kbd}`Cmd+S` | Save the query |

Statements run as the user authenticated in the Web UI and are subject to the
same [access control](/security/built-in-system-access-control) as statements
from any other client. Statements that change data, metadata or privileges
require a confirmation in the workbench. This confirmation is a convenience
only, and authorization is always enforced by the server.

The workbench stops fetching results and cancels the query when a result
exceeds the row limit, result memory limit or execution time limit configured
in its settings. These limits apply in the browser only. Use
[resource groups](/admin/resource-groups) and
[query management properties](/admin/properties-query-management) to enforce
limits on the cluster.

The workbench is available whenever the Web UI is enabled, including in the
Docker image:

```text
docker run -p 8080:8080 --name trino trinodb/trino
```

Then open `http://localhost:8080/ui/workbench`.

## Configuring query history

The following configuration properties affect {doc}`how query history
is collected </admin/properties-query-management>` for display in the Web UI:

- `query.min-expire-age`
- `query.max-history`

Unrelated to the storage of queries and query history in memory, you can use an
[event listener](admin-event-listeners) to publish query events, such as
query started or query finished, to an external system.
