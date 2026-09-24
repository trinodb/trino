# Security overview

After the initial {doc}`installation </installation>` of your cluster, security
is the next major concern for successfully operating Trino. This overview
provides an introduction to different aspects of configuring security for your
Trino cluster.

## Aspects of configuring security

The default installation of Trino has no security features enabled. Security
can be enabled for different parts of the Trino architecture:

- {ref}`security-client`
- {ref}`security-inside-cluster`
- {ref}`security-data-sources`

## Suggested configuration workflow

To configure security for a new Trino cluster, follow this best practice
order of steps. Do not skip or combine steps.

1. **Enable** {doc}`TLS/HTTPS </security/tls>`

   - Work with your security team.
   - Use a {ref}`load balancer or proxy <https-load-balancer>` to terminate
     HTTPS, if possible.
   - Use a globally trusted TLS certificate.

   {ref}`Verify this step is working correctly.<verify-tls>`

2. **Configure** a {doc}`a shared secret </security/internal-communication>`

   {ref}`Verify this step is working correctly.<verify-secrets>`

3. **Enable authentication**

   - Start with {doc}`password file authentication <password-file>` to get up
     and running.
   - Then configure your preferred authentication provider, such as {doc}`LDAP
     </security/ldap>`.
   - Avoid the complexity of Kerberos for client authentication, if possible.

   {ref}`Verify this step is working correctly.<verify-authentication>`

4. **Enable authorization and access control**

   - Start with {doc}`file-based rules <file-system-access-control>`.
   - Then configure another access control method as required.

   {ref}`Verify this step is working correctly. <verify-rules>`

Configure one step at a time. Always restart the Trino server after each
change, and verify the results before proceeding.

(security-client)=
## Securing client access to the cluster

Trino {doc}`clients </client>` include the Trino {doc}`CLI </client/cli>`,
the {doc}`Web UI </admin/web-interface>`, the {doc}`JDBC driver
</client/jdbc>`, [Python, Go, or other clients](https://trino.io/resources.html), and any applications using these tools.

All access to the Trino cluster is managed by the coordinator. Thus, securing
access to the cluster means securing access to the coordinator.

There are three aspects to consider:

- {ref}`cl-access-encrypt`: protecting the integrity of client to server
  communication in transit.
- {ref}`cl-access-auth`: identifying users and user name management.
- {ref}`cl-access-control`: validating each user's access rights.

(cl-access-encrypt)=
### Encryption

The Trino server uses the standard {doc}`HTTPS protocol and TLS encryption
<tls>`, formerly known as SSL.

(cl-access-auth)=
### Authentication

Trino supports several authentication providers. When setting up a new cluster,
start with simple password file authentication before configuring another
provider.

- {doc}`Password file authentication <password-file>`
- {doc}`LDAP authentication <ldap>`
- {doc}`Salesforce authentication <salesforce>`
- {doc}`OAuth 2.0 authentication <oauth2>`
- {doc}`Certificate authentication <certificate>`
- {doc}`JSON Web Token (JWT) authentication <jwt>`
- {doc}`Kerberos authentication <kerberos>`

(user-name-management)=
#### User name management

Trino provides ways to map the user and group names from authentication
providers to Trino usernames.

- {doc}`User mapping <user-mapping>` applies to all authentication systems,
  and allows for regular expression rules to be specified that map complex 
  usernames from other systems (`alice@example.com`) to simple usernames
  (`alice`).
- {doc}`Group mapping <group-mapping>` provides ways to assign a set
  of usernames to a group name to ease access control.

(cl-access-control)=
### Authorization and access control

Trino's {doc}`default method of access control <built-in-system-access-control>`
allows all operations for all authenticated users.

To implement access control, use:

- {doc}`File-based system access control <file-system-access-control>`, where
  you configure JSON files that specify fine-grained user access restrictions at
  the catalog, schema, or table level.
- [](opa-access-control), where you use Open Policy Agent to make access control
  decisions on a fined-grained level.
- [](ranger-access-control), where you use Apache Ranger to make fine-grained
  access control decisions, apply dynamic row-filters and column-masking at
  query execution time, and generate audit logs.

In addition, Trino {doc}`provides an API </develop/system-access-control>` that
allows you to create a custom access control method, or to extend an existing
one.

Access control can limit access to columns of a table. The default behavior
of a query to all columns with a `SELECT *` statement is to show an error
denying access to any inaccessible columns.

You can change this behavior to silently hide inaccessible columns with the
global property `hide-inaccessible-columns` configured in
{ref}`config-properties`:

```properties
hide-inaccessible-columns = true
```

Row filters and column masks are visible in query plans, `EXPLAIN` output,
query statistics, and error messages. An access control implementation can
mark an expression as sensitive with `ViewExpression.Builder.sensitive(true)`.
With the global property `sensitive-expression-redaction-enabled` configured in
{ref}`config-properties`, Trino replaces sensitive expressions with
`[REDACTED]` in these details while still applying them:

```properties
sensitive-expression-redaction-enabled = true
```

Redaction preserves the plan's operator structure and ordinary expressions.
Sensitive expressions stay redacted after constant folding. The reported
statistics of a query with a sensitive expression omit value ranges, which can
reflect policy bounds through joins or set operations, and so do those of a
query that calls a user-defined function, since a policy can call it as well.
Row count and distinct value estimates are still reported. Sensitive row
filters and column masks are not pushed down to connectors beyond simple column
domains, and the engine evaluates them after reading the data. If such a domain
prunes partitions, a connector can still report the values that the remaining
partitions have in other partition columns. If a user's predicate is combined
with the constraint of a sensitive row filter on the same column, the combined
constraint is redacted because its values cannot be attributed safely to either
source. Sensitive row filters and column masks cannot contain subqueries.

Event listeners still receive the text of sensitive row filters and column
masks, the functions they call, and the columns and connector information they
read. The query plans in events are redacted.

Diagnostic messages for sensitive expressions use `DEBUG` level in
`io.trino.sql.ir.SensitiveExpressions`,
`io.trino.sql.analyzer.StatementAnalyzer`, and
`io.trino.sql.gen.columnar.ColumnarFilterCompiler`. They include exception
classes and, where available, error code and location. Exception messages are
omitted because they can contain policy text and protected values. An
administrator can investigate the full error by evaluating the policy
expression as an ordinary query in a controlled environment, with access to
the required data and without reapplying the failing policy.

(security-inside-cluster)=
## Securing inside the cluster

You can {doc}`secure the internal communication <internal-communication>`
between coordinator and workers inside the clusters.

Secrets in properties files, such as passwords in catalog files, can be secured
with {doc}`secrets management <secrets>`.

(security-data-sources)=
## Securing cluster access to data sources

Communication between the Trino cluster and data sources is configured for each
catalog. Each catalog uses a connector, which supports a variety of
security-related configurations.

More information is available with the documentation for individual
{doc}`connectors </connector>`.

{doc}`Secrets management <secrets>` can be used for the catalog properties files
content.
