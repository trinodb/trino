# Collations

Strings compare under a collation, which determines whether two strings are equal and
how they sort. See {ref}`varchar-collations` for the collation names.

(collate-operator)=
## COLLATE

```text
expression COLLATE collation
```

Gives a string expression an explicit collation, which applies to every comparison,
sort, or grouping of the value:

```sql
SELECT name FROM (VALUES 'Alice', 'ALICE', 'Bob') t(name) WHERE name COLLATE unicode_ci = 'alice';
SELECT name FROM (VALUES 'z', 'ä', 'a') t(name) ORDER BY name COLLATE unicode;
```

`COLLATE` binds tighter than `||`: `a || b COLLATE unicode` collates `b`, and
`(a || b) COLLATE unicode` collates the result. An expression takes one `COLLATE`, so
`x COLLATE unicode COLLATE unicode_ci` is an error, and
`(x COLLATE unicode) COLLATE unicode_ci` has `unicode_ci`.

`COLLATE` is the only way to change a collation. A cast cannot name one:
`CAST(x AS varchar)` has the default collation, and `CAST(x AS varchar COLLATE unicode)`
is an error.

## How an operation chooses a collation

Every string expression has a collation and a *derivation*, how the collation was
established:

- **explicit**: named by `COLLATE`;
- **implicit**: from the expression's type, such as a column's collation;
- **coercible**: a literal, which yields to any other collation;
- **none**: the combination of strings with different implicit collations, which has
  no collation.

A comparison, sort, or grouping uses the explicit collation if there is one, else the
implicit collation of its operands. A literal takes the collation it is compared with,
so `ci_column = 'abc'` compares under the column's collation. Different explicit
collations, or different implicit collations without an explicit one, are an error:

```sql
-- u_name is unicode, ci_name is unicode_ci
SELECT u_name = ci_name FROM t;                        -- error
SELECT u_name = ci_name COLLATE unicode_ci FROM t;     -- compares under unicode_ci
```

Grouping by a column with `COLLATE` groups under that collation, and the column remains a
grouping column: the query can return it, and its value in each group is one of the
group's values, of the column's own type. Which one is not specified:

```sql
-- returns one row for 'Alice' and 'ALICE', with either value as u_name
SELECT u_name, count(*) FROM t GROUP BY u_name COLLATE unicode_ci;
```

Combining values, as in `CASE`, `COALESCE`, `UNION`, or `ARRAY[...]`, combines their
collations the same way, and strings of different implicit collations combine into a
value with derivation none. Such a value can be returned or stored. In a comparison it
takes no part, so it is compared under the collation of the other operand; comparing it
only with literals or with other values of derivation none, sorting it, or grouping it
is an error until `COLLATE` chooses a collation:

```sql
-- ci_name is unicode_ci, plain_name has the default collation
SELECT (CASE WHEN flag THEN ci_name ELSE plain_name END) = plain_name FROM t;  -- ucs_basic
SELECT (CASE WHEN flag THEN ci_name ELSE plain_name END) = ci_name FROM t;     -- unicode_ci
SELECT (CASE WHEN flag THEN ci_name ELSE plain_name END) = 'Alice' FROM t;     -- error
```

`x IN (a, b)` combines the list items first, as `VALUES` does, and compares `x` with
the result. `x BETWEEN a AND b` is `x >= a AND x <= b`, so each bound is compared with
`x` under its own collation. Each `WHEN` of a simple `CASE` is a comparison of its own:

```sql
SELECT ci_name IN (u_name, plain_name) FROM t;                              -- unicode_ci
SELECT CASE plain_name WHEN 'a' COLLATE unicode_ci THEN 1 WHEN 'b' THEN 2 END FROM t;
-- the first WHEN compares under unicode_ci, the second under ucs_basic
```

An aggregate function that compares its argument, such as `max`, `histogram`, or one
with `DISTINCT`, needs a collation; `count` and `array_agg` accept a value of
derivation none. `DISTINCT` compares under the argument's collation, including in
`listagg`.

The strings inside arrays, maps, and rows keep their own collations, so
`ARRAY[ci_value] = ARRAY['a']`, where `ci_value` is a `unicode_ci` string, compares
under `unicode_ci`, and a subscript returns the element's collation. Functions that
compare values, such as `contains`, `greatest`, and `array_sort`, use the collation
of the strings they compare. A map's keys are looked up under their own collation, so a
subscript or `element_at` with an index of another collation is an error, including for
the strings inside a row key. A function that builds a map, such as `map` or `map_concat`,
finds equal keys under their collation, so keys of different collations are an error, and the
map keeps that collation: a map built from literal keys has keys of the default collation, and
comparing it with a map whose keys have another collation is an error. String
functions that transform a string, such as `upper`, `substr`, `normalize`, `url_decode`,
`concat_ws`, and `array_join`, return the combined collation of the strings they derive the
result from, keeping an explicit collation explicit; `trim(x)` and `TRIM(c FROM x)` return the
collation of `x`. A result computed only from literals yields like a
literal, so `ci_value = upper('abc')` compares under `ci_value`'s collation. A function whose
result does not derive from its arguments' text, such as `typeof`, returns the default
collation. Aggregate functions such as `max` and `listagg` return their argument's collation,
and `max_by(value, key)` returns the value's. A function that combines a value with the
results of a lambda, as `reduce` and `reduce_agg` combine their state, combines them as the
branches of a `CASE` do: a literal initial state takes the collation of the lambda's result,
and a literal result takes the state's.

Functions that search or match by code point return a string of the default collation with
implicit derivation, even when their arguments are literals or parameters: `replace`,
`regexp_replace`, `regexp_extract`, `split_part`, an element of `split`, `translate`, and
`format`. So do `JSON_VALUE` and `JSON_QUERY`, unless their `RETURNING` clause names a
collated type, such as `RETURNING varchar COLLATE unicode_ci`. Comparing such a result with a
string of another collation is an error, as for any two implicit collations. Give the result
the collation it is compared under:

```sql
SELECT count(*) FROM t WHERE ci_name = replace('ali-ce', '-', '');                       -- error
SELECT count(*) FROM t WHERE ci_name = replace('ali-ce', '-', '') COLLATE unicode_ci;    -- unicode_ci
```
A literal yields only where it is written. Any other string of the default collation
is implicit, so it conflicts with a collated string, whether it is a column of a table,
of a view, or of a subquery or `WITH` query, or a cast:

```sql
-- ci_name is unicode_ci, plain_name has the default collation
SELECT ci_name = 'Alice' FROM t;                                       -- unicode_ci
SELECT ci_name = CAST('Alice' AS varchar) FROM t;                      -- error
SELECT ci_name = plain_name FROM t;                                    -- error
WITH names AS (SELECT 'Alice' AS name)
SELECT ci_name = names.name FROM t, names;                             -- error
SELECT ci_name = (SELECT 'Alice') FROM t;                              -- error
SELECT ci_name IN (VALUES 'Alice') FROM t;                             -- error
SELECT COLLATION FOR (CASE WHEN flag THEN ci_name ELSE 'Alice' END) FROM t;  -- unicode_ci
```

An explicit collation lasts until a column is referenced by name. The rows of `UNION`,
`INTERSECT`, `EXCEPT`, and `VALUES` combine their explicit collations, which must agree, and
a scalar or `IN` subquery keeps the explicit collation of its column; a reference to a column
of a subquery or `WITH` query is implicit:

```sql
SELECT 'a' COLLATE unicode UNION ALL SELECT 'b' COLLATE unicode_ci;   -- error
SELECT ci_name = (SELECT 'Alice' COLLATE unicode) FROM t;             -- unicode
SELECT ci_name = x FROM t, (SELECT 'Alice' COLLATE unicode) s(x);     -- error
```

A parameter of a prepared statement yields like a literal, including a null string
parameter, which JDBC sends as `CAST(NULL AS varchar)`; a parameter value with `COLLATE`
keeps its collation, and a map value keeps the collation of its keys, as a map written in
the query does. Use `COLLATE` to compare under a collation in any of the forms above,
as in `ci_name = names.name COLLATE unicode_ci`.

Literals yielding is a departure from the SQL standard, which makes literals implicit
in the default collation: `ci_name = 'Alice'` would be an error, and the `CASE` above
would have derivation none.

(session-collation)=
## Session collation

{doc}`/sql/set-collation` sets the SQL-session collation. It takes precedence over the
implicit and coercible collations of compared strings, even when they agree, while an
explicit collation still decides:

```sql
SET COLLATION unicode_ci;
SELECT u_name = 'alice' FROM t;                                  -- unicode_ci
SELECT u_name = ci_name FROM t;                                  -- unicode_ci
SELECT u_name COLLATE unicode = ci_name FROM t;                  -- unicode
SELECT (CASE WHEN flag THEN ci_name ELSE plain_name END) = 'Alice' FROM t;  -- unicode_ci
SELECT plain_name FROM t GROUP BY plain_name;                    -- unicode_ci
```

It applies to sorting, grouping, and partitioning as to comparisons, but not to the values:
a grouping column or a function result such as `greatest(u_name, u_name)` keeps its
collation. So a function that binds its arguments to one type, as `reduce` binds its initial
state to the type its function returns, still needs their collations to agree:
`reduce(ARRAY[ci_name], plain_name, (s, x) -> s || x, s -> s)` fails under a session
collation as without one, while `plain_name || ci_name` compared with a string uses it. Comparing only strings of derivation none still needs `COLLATE`. Map keys, views,
and materialized views do not use it; `LIKE`, `position`, `TRIM` with characters, `char`
comparisons, and table function partitioning fail under it unless a collation is explicit;
and a prepared statement uses the session collation it was prepared in; see
{doc}`/sql/set-collation`.

(collation-for)=
## COLLATION FOR

```text
COLLATION FOR (expression)
```

Returns the name of the collation of a string expression as `varchar`, such as `unicode_ci`,
`unicode_ci_pad`, or `ucs_basic`. It is an error for an expression with derivation none.

## Limitations

A `CHAR` value has the default collation with implicit derivation, as a `varchar` column
without a collation does, so `(char_column || 'x') = ci_name` is a conflict. Comparing a
collated string directly with a `CHAR` value is an error, rather than a comparison of code
points. Cast the `CHAR` value to `varchar` to compare it under the collation:

```sql
SELECT 'a' COLLATE unicode_ci = CAST(CAST('A' AS char(1)) AS varchar);  -- true
```

`LIKE` supports only the default collation. String functions that search or compare
their arguments' contents, such as `strpos`, `starts_with`, `replace`, `split`,
`regexp_like`, `approx_set`, and `trim`, `ltrim`, and `rtrim` with characters to remove,
compare code points, as `ucs_basic` does, and fail for strings of another collation unless
an explicit `COLLATE ucs_basic` determines the comparison. Functions from plugins accept
only default-collation strings unless they declare collation parameters. A SQL routine
cannot declare a collated parameter or result type; a value it returns, or sets a variable
to, takes the declared type's collation, as a value stored in a column does, and its
`CASE` statement compares its value with each `WHEN` value as the `CASE` expression does. Use
`COLLATE ucs_basic` to compare code points:

```sql
SELECT strpos(name COLLATE ucs_basic, 'b') FROM (VALUES 'abc' COLLATE unicode_ci) t(name);
```

The anchor of a `WITH RECURSIVE` query fixes the type of each output column, including its
collation, so a recursive step must produce strings of the same collation. A literal in the
step does not yield to the anchor's collation, and the query fails with `TYPE_MISMATCH`.
Write the collation in the step:

```sql
WITH RECURSIVE t(x, n) AS (
    VALUES (CAST('a' AS varchar) COLLATE unicode_ci, 0)
    UNION ALL
    SELECT 'A' COLLATE unicode_ci, n + 1 FROM t WHERE n < 1
)
SELECT * FROM t;
```

(collation-upgrades)=
## Upgrades

The rules of `unicode` and `unicode_ci` come from the ICU version Trino includes, while
`ucs_basic` compares code points in either pad mode and does not depend on ICU. An upgrade
can change which strings are equal under an ICU collation, not only how they sort, without
any change to the column types: between ICU 72.1 and 79.1, U+1C89 and U+1C8A became equal
under `unicode_ci`. Queries and views compute under the new rules, so a filter can match
more rows and groups can merge.
Values computed from the collation keys of collated strings change too: `checksum` and
`approx_distinct` hash a collated string by its collation key, and `make_set_digest` adds the
key, so their results over the same data can differ after an upgrade.

A materialized view keeps the rows it computed under the old rules. A refresh is skipped
while the view's sources are unchanged, and an incremental refresh adds rows computed under
the new rules beside the old ones. After an upgrade that changes a collation a materialized
view uses, recreate and repopulate the view, or verify that a refresh recomputes all of its
rows.
