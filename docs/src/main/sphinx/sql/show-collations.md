# SHOW COLLATIONS

## Synopsis

```text
SHOW COLLATIONS [ LIKE pattern [ ESCAPE 'escape_character' ] ]
```

## Description

List the collations that string types and `COLLATE` can name, with their pad attribute.
The `_pad` collations are `PAD SPACE`, and the others are `NO PAD`.

{ref}`Specify a pattern <like-operator>` in the optional `LIKE` clause to
filter the results to the desired subset. For example, the following query
lists the Unicode collations:

```
SHOW COLLATIONS LIKE 'unicode%'
```

The same list is available as the `information_schema.collations` table, with the
columns `collation_catalog`, `collation_schema`, `collation_name`, and `pad_attribute`.
The `collation_name` column of `information_schema.columns` shows the collation of each
`varchar` column, including `ucs_basic` for a column with the default collation, and is
null for other columns.

Collations are not objects in a catalog or schema, so the `collation_catalog` and
`collation_schema` columns of these tables are null. Character strings have one character
set, `UTF8`, which `information_schema.character_sets` describes along with its default
collation, `ucs_basic`. `information_schema.collation_character_set_applicability` lists
the character set each collation applies to.

## See also

{ref}`varchar-collations`
