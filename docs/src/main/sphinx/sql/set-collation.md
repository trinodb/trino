# SET COLLATION

## Synopsis

```text
SET COLLATION collation [ PAD SPACE | NO PAD ]
SET NO COLLATION
```

## Description

Sets the SQL-session collation, or removes it with `SET NO COLLATION`. See
{doc}`/functions/collation` for collations and how an operation chooses one.

A comparison whose operands have different implicit collations, and no explicit one, is an
error. Once a session collation is set, such a comparison uses the session collation
instead, as does a comparison of a value without a collation with literals. An explicit
collation still decides, and different explicit collations still conflict. Sorting or
grouping a value without a collation still requires `COLLATE`.

A view's or materialized view's query is analyzed without the session collation, both when
it is created and when it is read or refreshed, so its definition does not depend on the
session that uses it.

The session collation is the `session_collation` session property, so `SET COLLATION` is
equivalent to setting that property, and `SET NO COLLATION` to resetting it.

## Examples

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
