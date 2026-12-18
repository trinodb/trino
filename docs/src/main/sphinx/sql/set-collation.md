# SET COLLATION

## Synopsis

```text
SET COLLATION { collation_name | string_value }
SET NO COLLATION
```

## Description

Sets the SQL-session collation, or removes it with `SET NO COLLATION`. See
{doc}`/functions/collation` for collations and how an operation chooses one.

The collation is given by its name, as in a `COLLATE` clause, or by a character string whose
value is the name, such as a literal or a parameter of a prepared statement. A string's value
is the name exactly as `SHOW COLLATIONS` lists it, without the spaces around it: it is not an
identifier, so `'unicode_ci'` names a collation, while `'UNICODE_CI'` and `'"unicode_ci"'` do
not.

Once a session collation is set, every operation that compares strings without an explicit
collation compares them under the session collation, even when the strings' own collations
agree. That includes comparisons and `IN`, joins, `GROUP BY`, `DISTINCT`, `ORDER BY`,
`PARTITION BY`, `UNION`, `INTERSECT`, and `EXCEPT`, `UNIQUE`, `JOIN ... USING`, `DISTINCT` aggregation
arguments, row pattern recognition, and functions that compare strings, such as `greatest`
and `contains`. Functions that hash strings by their collation key, such as `checksum`,
`approx_distinct`, and `make_set_digest`, hash them under the session collation too, so their
results change with it even for the same values. An explicit collation, given with `COLLATE`,
still decides, and different explicit collations still conflict. At least one of the compared strings needs a collation:
comparing, sorting, or grouping only strings without a collation, such as a `CASE` whose
results have different implicit collations, still requires `COLLATE`.

The session collation applies only to the comparisons, not to the values or their types. A
grouping column, the merged column of `JOIN ... USING`, and the result of a function such as
`greatest` keep the collations of the strings they come from, so `COLLATION FOR` reports
those, and `CREATE TABLE AS` stores them. A result without a collation, such as `greatest` of
strings of different implicit collations, has the default collation.

The session collation does not apply to:

- the keys of a map, which are looked up, compared, and grouped under their own collation.
  This includes the keys of a map a function builds, such as `histogram`, `map_agg`, or
  `multimap_agg`: values form one key when they are equal under the key type's collation, the
  collation of the values, so a key collides with no other key of the map. Under
  `SET COLLATION ucs_basic`, `histogram(x)` of a `unicode_ci` column counts `'a'` and `'A'` as
  one key, unlike `GROUP BY x`;
- a view's or materialized view's query, both when it is created and when it is read or
  refreshed, so its definition does not depend on the session that uses it;
- row filters and column masks, so a session collation does not widen a filter such as
  `owner = 'alice'` to the rows of `'ALICE'`, nor leave a value unmasked that the mask's
  comparison would otherwise match;
- the body of a SQL routine, including one defined with `WITH FUNCTION` in the query, so a
  routine means the same in every session that calls it;
- the queries Trino runs for statements such as `SHOW TABLES` and `SHOW COLUMNS`.

Some operations support only the default collation. Under another session collation, they
fail with `NOT_SUPPORTED` unless an operand has an explicit collation, such as
`COLLATE ucs_basic` to compare code points:

- `LIKE`, `position` and `strpos`, `TRIM` with characters to remove, and the other functions
  that compare strings by code point, such as `replace`, `split`, `regexp_like`, and
  `approx_set`. A collation explicitly given to one operand decides, so
  `position('a' COLLATE ucs_basic IN name)` compares code points whatever `name`'s collation;
- comparing, grouping, or sorting a `char`, which has no collation.

The `PARTITION BY` and `ORDER BY` columns of a table function argument are column
references that `COLLATE` cannot change, so the function partitions and orders by their own
collations. Under a session collation that would compare a string column otherwise, such as
`ucs_basic` for a `unicode_ci` column, the query fails with `NOT_SUPPORTED`; under one that
agrees with the column's collation, it runs.

A SQL routine or a plugin function receives its string arguments as they are passed, so the
session collation does not change the comparisons it implements itself. A plugin function
that compares values through a comparison operator it obtains from Trino, by declaring an
operator dependency on its argument type, compares them as built-in functions do: under the
session collation, which Trino determines for those arguments before it binds the function.

`GROUP BY 1` and `ORDER BY 1` both refer to the first `SELECT` item, but differently. `GROUP BY 1`
groups by the item's expression, including an explicit `COLLATE` in it. `ORDER BY 1`, like
`ORDER BY` an output column's name, sorts by the output column, whose collation is implicit,
so a session collation takes precedence over it. Write `COLLATE` in the `ORDER BY` clause to
sort under the item's collation:

```
SET COLLATION ucs_basic;

-- one group: GROUP BY 1 groups by x COLLATE unicode_ci
SELECT x COLLATE unicode_ci AS y, count(*) FROM (VALUES 'a', 'A') t(x) GROUP BY 1;

-- 'B' before 'a': ORDER BY 1 sorts the output column y under ucs_basic
SELECT x COLLATE unicode_ci AS y FROM (VALUES 'a', 'B') t(x) ORDER BY 1;

-- 'a' before 'B'
SELECT x COLLATE unicode_ci AS y FROM (VALUES 'a', 'B') t(x) ORDER BY y COLLATE unicode_ci;
```

A correlated subquery that limits, deduplicates, or groups the rows it correlates by a string,
with `ORDER BY ... LIMIT`, `FETCH FIRST`, `DISTINCT`, or `GROUP BY`, including `GROUP BY` of
another column and in `EXISTS`, is not supported under a session collation that compares the
string otherwise, because the correlation then compares relabeled copies of the strings, which
the planner cannot decorrelate. Such a query fails with `NOT_SUPPORTED`, as
the same query with `COLLATE` on the correlated string does without a session collation:

```
SELECT id, (SELECT v FROM p b WHERE b.s = a.s ORDER BY v DESC LIMIT 1)
FROM p a;            -- works without a session collation

SET COLLATION unicode_ci;

SELECT id, (SELECT v FROM p b WHERE b.s = a.s ORDER BY v DESC LIMIT 1)
FROM p a;            -- fails: Given correlated subquery is not supported
```

`COPARTITION` of columns of different collations is not supported, with or without a session
collation. `TRIM` without characters to remove removes whitespace, such as spaces and tabs, by
code point under any collation, even one under which another character equals a space.

A prepared statement keeps the session collation it is prepared in: `EXECUTE`,
`DESCRIBE INPUT`, and `DESCRIBE OUTPUT` use it, or no session collation if it was prepared
without one, whatever the session collation is when they run. `EXECUTE IMMEDIATE` prepares
and executes a statement at once, so it uses the session collation it is executed in. The
JDBC driver therefore runs a `PreparedStatement` under the session collation of its
preparation by default, and under that of each execution with `explicitPrepare=false`, which
executes statements with `EXECUTE IMMEDIATE`.

The JDBC driver runs the queries behind its `DatabaseMetaData` methods, such as `getTables`
and `getColumns`, without the session collation it set, so they match names as stored. A
query you write over `system.jdbc` or `information_schema` uses the session collation, as
any query does.

The session collation is an attribute of the SQL session, as the path is, not a session
property: `SET COLLATION` and `SET NO COLLATION` are the only statements that change it, and
any user can run them. The client keeps it and sends it with every query, so a client must
support it: `SET COLLATION` fails with a client that does not, such as a client older than
this release. The JDBC driver's `collation` parameter sets a connection's initial session
collation, as an unquoted, case-insensitive collation name, such as `unicode_ci_pad`.

The SQL standard's `SET COLLATION` takes the collation as a string value and can be limited to
character sets with a `FOR` clause. Trino also takes the collation's name, as in a `COLLATE`
clause, and has no `FOR` clause, as it has one character set.

## Examples

Compare, group, and sort names case-insensitively:

```
SET COLLATION unicode_ci;

SELECT name, count(*)
FROM customers
GROUP BY name
ORDER BY name;
```

Join on columns of different collations, here a `customers.name` of `unicode` and a
`contacts.name` of `unicode_ci`, comparing them case-insensitively:

```
SET COLLATION unicode_ci;

SELECT count(*)
FROM customers c
JOIN contacts k ON c.name = k.name;
```

Set the collation from a parameter:

```
PREPARE set_collation FROM SET COLLATION ?;
EXECUTE set_collation USING 'unicode_ci_pad';
```

Remove the session collation:

```
SET NO COLLATION;
```

## See also

- {doc}`/functions/collation`
- [](/sql/set-session)
