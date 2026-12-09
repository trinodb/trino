# SET COLLATION

## Synopsis

```text
SET COLLATION collation [ PAD SPACE | NO PAD ]
SET NO COLLATION
```

## Description

Sets the SQL-session collation, or removes it with `SET NO COLLATION`. See
{doc}`/functions/collation` for collations and how an operation chooses one.

Once a session collation is set, every operation that compares strings without an explicit
collation compares them under the session collation, even when the strings' own collations
agree. That includes comparisons and `IN`, joins, `GROUP BY`, `DISTINCT`, `ORDER BY`,
`PARTITION BY`, `UNION`, `INTERSECT`, and `EXCEPT`, `JOIN ... USING`, `DISTINCT` aggregation
arguments, row pattern recognition, and functions that compare strings, such as `greatest`
and `contains`. An explicit collation, given with `COLLATE`, still decides, and different
explicit collations still conflict. At least one of the compared strings needs a collation:
comparing, sorting, or grouping only strings without a collation, such as a `CASE` whose
results have different implicit collations, still requires `COLLATE`.

The session collation applies only to the comparisons, not to the values or their types. A
grouping column, the merged column of `JOIN ... USING`, and the result of a function such as
`greatest` keep the collations of the strings they come from, so `COLLATION FOR` reports
those, and `CREATE TABLE AS` stores them. A result without a collation, such as `greatest` of
strings of different implicit collations, has the default collation.

The session collation does not apply to:

- the keys of a map, which are looked up, compared, and grouped under their own collation;
- a view's or materialized view's query, both when it is created and when it is read or
  refreshed, so its definition does not depend on the session that uses it;
- the queries Trino runs for statements such as `SHOW TABLES` and `SHOW COLUMNS`.

Some operations support only the default collation. Under another session collation, they
fail with `NOT_SUPPORTED` unless an operand has an explicit collation, such as
`COLLATE ucs_basic` to compare code points:

- `LIKE`, `position` and `strpos`, `TRIM` with characters to remove, and the other functions
  that search strings by code point;
- comparing, grouping, or sorting a `char`, which has no collation;
- a `DISTINCT` aggregation, such as `listagg(DISTINCT ...)`, over a function declared on
  `varchar`, which compares the values without the collation;
- the `PARTITION BY` and `ORDER BY` of strings of a table function argument, which are column
  references that `COLLATE` cannot change.

`COPARTITION` of columns of different collations is not supported, with or without a session
collation.

A prepared statement keeps the session collation it is prepared in: `EXECUTE`,
`DESCRIBE INPUT`, and `DESCRIBE OUTPUT` use it, or no session collation if it was prepared
without one, whatever the session collation is when they run. `EXECUTE IMMEDIATE` prepares
and executes a statement at once, so it uses the session collation it is executed in. The
JDBC driver therefore runs a `PreparedStatement` under the session collation of its
preparation by default, and under that of each execution with `explicitPrepare=false`, which
executes statements with `EXECUTE IMMEDIATE`.

The session collation is the `session_collation` session property, so `SET COLLATION` is
equivalent to setting that property, and `SET NO COLLATION` to resetting it.

The SQL standard's `SET COLLATION` takes the collation as a string value and can be limited to
character sets with a `FOR` clause. Trino takes the collation's name, optionally followed by
its pad attribute as in a `COLLATE` clause, and has no `FOR` clause, as it has one character
set.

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

Remove the session collation:

```
SET NO COLLATION;
```

## See also

- {doc}`/functions/collation`
- [](/sql/set-session)
