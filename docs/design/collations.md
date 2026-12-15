# Collations

Trino compares character strings by their UTF-8 bytes, which orders them by Unicode
code point. That is correct and fast, but it is not alphabetical order in any natural
language, and it cannot express case-insensitive matching. Users work around it with
`lower(x) = lower(y)`, which defeats predicate pushdown and still mishandles characters
whose case mapping is not one-to-one.

A **collation** is a named rule for comparing strings. Trino makes the collation part
of the character string type: `varchar(10) COLLATE unicode_ci` is a different type from
`varchar(10)`. The type's equality, hashing, and ordering operators implement its
collation, so every operation that obtains operators from the type, such as joins,
grouping, sorting, set operations, `IN`, and `min`/`max`, follows the collation without
code of its own. How an expression came to have its collation is a separate property
of the expression, which the analyzer tracks.

The SQL surface is documented under [Collations](../src/main/sphinx/language/types.md#varchar-collations)
and in [Collation functions](../src/main/sphinx/functions/collation.md). This document
describes the design behind it.

## Scope

The design covers collated `varchar` types, the `COLLATE` clause in types and
expressions, `PAD SPACE` collations, `COLLATION FOR`, `SHOW COLLATIONS`,
`information_schema.collations`, and the SQL-session collation `SET COLLATION` sets. Existing queries that don't use a nondefault collation,
including through views or derived inputs, retain the existing `VARCHAR` comparison
behavior, plans, and performance: the default collation is the existing type with its
existing operators.

The design does not cover character sets other than Unicode, user-defined collations
(`CREATE COLLATION`), collations on `char`, or collation-aware pattern matching. `LIKE` and the functions that search a string's
contents reject non-default collations instead of silently comparing code points.

## Vocabulary

| Term | Meaning |
| --- | --- |
| Collation | A named, immutable comparison rule over strings, with a pad attribute (`NO PAD` or `PAD SPACE`). |
| Default collation | `ucs_basic`: code-point order and byte equality, the behavior of every existing string type. |
| Collated type | A `varchar` type whose collation is not the default. |
| Collation key | A byte string derived from a value so that comparing keys as unsigned bytes gives the collation's order, and equal values have equal keys. |
| Derivation | How an expression's collation was established: explicit, implicit, coercible, or none. An analysis fact, not part of the type. |
| Determination | Choosing the collation an operation compares with, from its operands' collations and derivations. |

## Collation catalog

The catalog is a fixed, explicitly listed set of well-known collations:

| Name | Ordering | Distinguishes |
| --- | --- | --- |
| `ucs_basic` | Unicode code points | Every code point |
| `unicode` | The Unicode Collation Algorithm with ICU's root collation, the CLDR root order, which differs slightly from the ISO/IEC 14651 common template table, at tertiary strength | Base letters, accents, and case |
| `unicode_ci` | The same, at secondary strength | Base letters and accents |

ISO/IEC 9075-2 defines `ucs_basic` and `unicode`. `unicode_ci` is the case-insensitive
comparison that remote systems commonly offer, such as MySQL's `_ci` collations. The
catalog does not follow what ICU happens to provide: it is the stable target onto
which remote collations can later be mapped, and a collation joins it by name, with its
definition in code, when a need justifies it. An unknown name fails analysis with
`COLLATION_NOT_FOUND`. Trino never falls back to another collation, because the results
would silently differ from what the user asked for.

A collation name is an identifier, canonicalized as a row field name is: unquoted, it
folds to lower case, and quoted, it is taken as written. `COLLATE UNICODE_CI` and
`COLLATE "unicode_ci"` name `unicode_ci`, and `COLLATE "UNICODE_CI"` names no collation.

`unicode` and `unicode_ci` are implemented with ICU4J in `trino-main`. The SPI exposes
collation names only, so plugins do not depend on ICU. Spaces and punctuation are
significant in every collation (ICU's non-ignorable alternate handling), so trailing
spaces are governed only by the pad attribute.

## Architecture

```text
SQL text ──parser──▶ COLLATE expressions and CollatedDataType
                          │
                          ▼
ExpressionAnalyzer ──────▶ CollationSemantics (derivation, combination, determination)
  types, coercions,                 │
  derivations                       ▼
                         collated VarcharType (SPI): names its collation only
                                    │ operators resolved by the TypeOperators asking
                                    ▼
          ┌─────────────────────────┼──────────────────────────┐
          ▼                         ▼                          ▼
   planner and optimizer     execution operators          connectors
   (guarded rewrites,        (hash, sort, compare         (capability-gated
   collation-key rules)       through type operators)      column types)
```

The **type** owns comparison behavior. The **analyzer** owns derivation: it applies the
standard's rules, relabels operands to the collation an operation uses, and reports
conflicts. The **planner** treats a collated type as a type whose equality does not
imply identity. **Connectors** opt in to storing collated columns.

## Types

### Representation

`Collation` is a final SPI value: a canonical name, with no comparison code and no SQL
rendering. Its pad attribute is a property of the engine's catalog entry.
`VarcharType.getCollation()` returns it. The type descriptor carries the collation as a
text type parameter after the length, using the new `TypeParameter.Text`:

| Descriptor | SQL spelling |
| --- | --- |
| `varchar(10)` | `varchar(10)` |
| `varchar(10,'unicode_ci')` | `varchar(10) COLLATE "unicode_ci"` |
| `varchar(10,'unicode_ci_pad')` | `varchar(10) COLLATE "unicode_ci_pad"` |
| `varchar(2147483647,'unicode')` | `varchar COLLATE "unicode"` |

The text parameter is the collation's name. The default collation is never written, so every
existing descriptor, `TypeId`, and serialized plan is unchanged, and
`varchar(10) COLLATE ucs_basic` is the same type as `varchar(10)`. The descriptor is
persisted in type ids, serialized types, and view definitions, so its format is a
compatibility commitment from the first release that includes collated types.

A type's SQL spelling is also its `TypeId`, which the engine reads back through the SQL
type parser. `TypeSyntax` therefore always quotes the collation name, as it quotes row
field names, so the spelling parses back for any name. That spelling appears in
`information_schema.columns.data_type`, `DESCRIBE`, and messages. SQL the engine formats
from the AST, such as `SHOW CREATE TABLE`, quotes the name only where needed.

### Type operators

| Operator | Default collation | Collated type |
| --- | --- | --- |
| Equal, identical | Byte equality | The comparison returns zero |
| Hash code, xxHash64 | Hash of the bytes | Hash of the collation key |
| Comparison, less than | Byte order | The collation's order |
| Read value | The stored bytes | The stored bytes |

Hash and equality must agree: strings equal under the collation must hash equally,
which is why the hash is computed from the collation key. A value is still the original
string. `GROUP BY` returns one of the equal input values as the group's value; which one
is not specified, as the standard says for character-string grouping.

A column grouped under a collation, as in `GROUP BY x COLLATE c`, is still a grouping column
(7.13 SR 1), so `SELECT x`, `HAVING`, and `ORDER BY` may refer to it (6.7 GR). The planner
produces it from the grouping key: every row of a group has an equal key, so the key's value
is one of the group's values, and relabeled to `x`'s type after the aggregation it is `x`'s
value for the group, of `x`'s own collation. Only a column reference gets this treatment,
as only a `<grouping column reference>` takes a collate clause.

A collated type names its collation only. Its operators are built for the
`TypeOperators` that asks for them, through `Type.getTypeOperatorDeclaration(TypeOperators)`,
from `TypeOperators.collationComparison(collation)`. The engine creates its type
operators with its catalog as their `CollationComparisons`. The comparison contract is
documented on `CollationComparison`: arguments are never null and may hold invalid
UTF-8, implementations are deterministic and thread-safe, `equal` holds exactly when
`compare` returns zero, and collation keys order as `compare` does.

Resolving the comparison where operators are built keeps the type a value, and keeps
plugins from supplying comparison code through a type. The cost is a rule: **collated
strings stay out of SPI and library type operators.** Type operators created without
collation comparisons, such as those behind `TupleDomain`, `ValueSet`, and
`NullableValue`, and those some file-format libraries create for themselves, can read
collated strings but fail with an error when they compare, hash, or order them. They
never fall back to comparing bytes. The planner keeps collated strings away from those
operators (see Optimizer correctness), and a connector that stores collated columns must
compare them with the engine's type operators.

### Pad attribute

The pad attribute is part of a collation, as in the standard's collation descriptor
(ISO/IEC 9075-2 4.3.6), so a `PAD SPACE` collation has its own name: `ucs_basic_pad`,
`unicode_pad`, and `unicode_ci_pad` are the `PAD SPACE` collations of `ucs_basic`,
`unicode`, and `unicode_ci`. The `_pad` suffix is a naming convention of the catalog, not a
modifier. `CREATE COLLATION ... FROM existing PAD SPACE` (11.43), the standard's way of
deriving one, is future work.

A `NO PAD` collation treats every character as significant. A `PAD SPACE` collation
compares the shorter of two strings as though it were extended with spaces to the length
of the longer (ISO/IEC 9075-2 4.3.2): `'abc  '` equals `'abc'`, and `'abc' || chr(9)`
sorts before `'abc'`, because a tab sorts below a space. Leading and inner spaces stay
significant. Collations that differ only in their pad attribute are different
collations, and combining them implicitly is a conflict.

`ucs_basic_pad` compares as `char(n)` does: the bytes past the end of the shorter
string are compared with `0x20`, and equality and hashing remove trailing spaces.

ICU collations pad collation-element weights rather than characters: at each level, the
shorter weight sequence is compared as though extended with the space's weight at that
level. Padding characters would make equality depend on the other operand's length,
because ICU gives some characters no weight, and so it would have no per-value hash or
key. Padding weights agrees with padding characters for characters that have one weight
at each level. A character the collation ignores does not count toward the padding.

The engine reads ICU's collation elements and builds its own keys, because ICU's sort
keys compress weights. A key encodes the end of a sequence as an unbounded run of pad
weights, so key order is the padded order (`PadSpaceKeys`). This relies on ICU's weight
layout, which `TestPadSpaceComparisons` cross-checks against `Collator.compare` on padded
inputs, so an ICU upgrade that changes the layout fails tests rather than results.

### Casts and coercions

Changing collation is `x COLLATE unicode`, which keeps the length and does not change
the value. A cast cannot name a collation (ISO/IEC 9075-2 6.13 SR 1b): a collate clause in
a `CAST` or `TRY_CAST` target type, at any nesting, is a syntax error, and a cast to a
character string type has the default collation with derivation implicit (6.13 SR 11).
The engine builds casts to collated types itself, which the restriction does not
affect. There is no implicit coercion between different collations, which would make
comparison operators ambiguous and hide conflicts the standard requires to be errors.
The analyzer inserts collation casts itself, after determination, and only where
determination allows. Length coercions keep the collation.

String casts are declared over default-collation types, and their implementations
operate on bytes. Cast resolution therefore matches a cast involving collated types
against the declarations as if the types had the default collation, and binds it with
the actual collated types. A stored value takes the column's collation, so store
assignment ignores collations. A SQL routine's `RETURN`, `SET`, and variable `DEFAULT`
are store assignments too (ISO/IEC 9075-2 16.2, 9.2), so their values take the declared
type's collation.
A routine's `CASE` statement with a value is analyzed and planned as the `CASE` expression
`CASE value WHEN w1 THEN 1 WHEN w2 THEN 2 ... ELSE 0 END`, whose result selects the branch
(ISO/IEC 9075-4 13.5), so the value and each `WHEN` value are compared and coerced as in that
expression, and the value is evaluated once.

### SQL syntax

The type grammar accepts `type COLLATE identifier` as a
left-recursive type suffix, as it accepts `type ARRAY`, and builds a `CollatedDataType`
node around the type it follows. ISO/IEC 9075-2 allows a collate clause only for
character string types. The grammar is generic and plugin-extensible, so it accepts the
clause after any type, and analysis rejects it except for `varchar` with `TYPE_MISMATCH`.
The clause binds before a following `ARRAY`, so `varchar COLLATE unicode_ci ARRAY` is an
array of collated strings.

The expression form, `expression COLLATE identifier`, binds tighter
than `||`. A type or an expression takes one collate clause (6.1, 6.32), so a second one
is a syntax error unless the expression is parenthesized:
`(x COLLATE unicode) COLLATE unicode_ci` has `unicode_ci`. `COLLATE`, `COLLATION`, and
`COLLATIONS` are non-reserved keywords, so existing identifiers with those names keep working.

## Derivation and determination

The rules live in `CollationSemantics`, which takes operand collations and derivations
and returns a result or an error, with no dependency on the analyzer. The expression
visitor calls it at the existing common-type and comparison sites.

### Derivation

| Expression | Derivation |
| --- | --- |
| `expr COLLATE c` | Explicit |
| A reference to a column, field, or a cast, including a column of a subquery or `WITH` query | Implicit, the type's collation |
| A scalar or `IN` subquery | Its column's derivation, except that a coercible one is implicit |
| A string literal, `NULL`, or a parameter replaced by one; a function result computed only from them | Coercible, `ucs_basic` |
| A typed literal (`varchar 'a'`) | Implicit, `ucs_basic` |
| A combination of operands | The combination rule's result |

Derivations are ordered coercible < implicit < explicit. **None** is the result of
combining implicit operands of different collations; it has no collation.

The standard makes a literal implicit in the default collation, under which
`ci_column = 'abc'` would be an error, because two implicit collations differ. That is
unusable, and other systems give literals a level below a column's: PostgreSQL's
default collation, SQL Server's coercible-default, Databricks' default. Trino adds the
**coercible** derivation, weaker than implicit, for literals and for expressions
computed only from them. This is a deliberate departure from the standard.

A literal yields only where it is written. A reference to a relation column is
implicit with its type's collation, even when the column is computed only from literals,
so the text `'Alice'` compares the same way in a subquery, a `WITH` query, a view, or a
table: `ci_name = names.name` fails for each of them, while `ci_name = 'Alice'` works.
Set operations and `VALUES` combine their operands' columns before the result is
referenced, so their literal operands still yield to the other operands.

### Combination and determination

The combination rule (ISO/IEC 9075-2 9.5) applies wherever operand types combine into
one: `CASE`, `COALESCE`, `ARRAY[...]`, string function results, and the columns of
`VALUES` and set operations. Explicit operands must agree, and their collation wins.
Otherwise implicit operands decide, and when they differ the result has derivation
none. Otherwise the operands are coercible. A value with derivation none can be returned
and stored.

Determination (9.15) chooses the collation for operations that compare: comparisons,
`BETWEEN`, `IN`, `IS DISTINCT FROM`, `NULLIF`, simple `CASE`, join criteria and `USING`,
`GROUP BY`, `DISTINCT`, `ORDER BY`, window partitioning and ordering, `MATCH_RECOGNIZE`
partitioning and ordering, set operations other than `UNION ALL`, `IN` and `UNIQUE`
subqueries, `MATCH`, quantified comparisons, and the aggregation arguments that are
compared. Following
9.15 rules 4b and 4e, it uses the collation of the explicit operands, which must agree,
else that of the implicit operands, which must agree. An operand with derivation none
has no collation and takes no part, so a `CASE` combining different implicit collations
compares under the collation of the operand it is compared with. Determination fails
with `COLLATION_MISMATCH` when the explicit or implicit collations differ, or when no
operand has a collation (rule 2). A value of derivation none compared only with literals
fails too: in the standard a literal is implicit and would decide, but a coercible
literal does not (see Departures from the standard). Operands are then relabeled to the
determined collation, and the operation uses that type's operators. A sort or grouping
key with derivation none has no other operand, so it fails.

Four forms are defined by rewriting, and determination follows the rewritten form:

- `x IN (a, b)` is `x = ANY (VALUES a, b)` (8.4 SR 2, 5). The items combine first, and the
  value is determined against the combined item, so `ci IN (u, p)` compares under
  `unicode_ci`: the items combine to derivation none, which takes no part.
- `x BETWEEN a AND b` is `x >= a AND x <= b` (8.3 SR 6), and the symmetric form the
  disjunction of both orders, so each bound is determined with `x` alone:
  `p BETWEEN 'a' COLLATE unicode_ci AND 'B'` compares the lower bound under `unicode_ci`
  and the upper under `ucs_basic`. The value is evaluated once, and the planner relabels
  it in a comparison with a bound of another collation.
- Each `WHEN` of a simple `CASE` is a comparison of its own (6.12 SR 2i), determined from
  the operand and that clause's values. The operand is evaluated once with its own
  collation, and the planner relabels it in a clause that compares under another, so
  `CASE p WHEN 'a' COLLATE unicode_ci THEN 1 WHEN 'b' THEN 2 END` compares the first
  clause under `unicode_ci` and the second under `ucs_basic`. Lengths and other type
  differences still reconcile to one operand type across the clauses.
- An aggregation compares its arguments for `DISTINCT` (10.9 SR 4), and when its signature
  declares them comparable or orderable or its implementation depends on their equality,
  hashing, or ordering, as for `max`, `max_by`, `histogram`, `map_agg` keys, and
  `approx_distinct`. Only those arguments need a collation; `count`, `array_agg`,
  `arbitrary`, and `listagg` accept a value of derivation none.

```sql
-- u: varchar COLLATE unicode; ci: varchar COLLATE unicode_ci; p: varchar
u = 'x'                                       -- unicode: the literal yields
u = ci                                        -- error: implicit collations differ
u = ci COLLATE unicode_ci                     -- unicode_ci: explicit wins
(CASE WHEN f THEN ci ELSE p END) = p          -- ucs_basic: none takes no part
(CASE WHEN f THEN ci ELSE p END) = 'x'        -- error: no operand has a collation
```

The analyzer records each relabeled operand as a coercion to the collated type, so the
existing common-type and operator resolution sees operands of one collation, and one
coercion carries both a collation change and a length change.

### SQL-session collation

`SET COLLATION {name | string}` sets the SQL-session collation (19.10), and
`SET NO COLLATION` removes it. A session has at most one, as for its one character set
(4.45 rule 14). When no operand of a determination is explicit, the determination uses the
session collation, which takes precedence over the implicit and coercible collations even
when they agree (9.15 SR 4). Some operand must still have a collation (9.15 SR 2), so the
session collation does not make up for operands all of derivation none:

```sql
SET COLLATION unicode_ci;
u = 'x'                                       -- unicode_ci: the session collation
u = ci                                        -- unicode_ci
(CASE WHEN f THEN ci ELSE p END) = 'x'        -- unicode_ci
(CASE WHEN f THEN ci ELSE p END) = (CASE WHEN f THEN u ELSE p END)  -- error: no collation
u = ci COLLATE unicode                        -- unicode: explicit wins
u COLLATE unicode = ci COLLATE ucs_basic      -- error: explicit collations differ
```

Every operation that determines a collation uses it: comparisons, `IN`, quantified
comparisons, `CASE` operands, joins and `JOIN ... USING`, the grouping of `GROUP BY`,
`DISTINCT`, set operations, `UNIQUE`, `DISTINCT` aggregation arguments, and `PARTITION BY`, the
ordering of `ORDER BY`, window, aggregation, and row pattern recognition sort keys, and
functions that compare their arguments. It changes only how values are compared, never a
value's type or derivation. Combination still gives derivation none for different implicit
collations; `COLLATION FOR` reports a value's own collation; a grouping column, the merged
column of `JOIN ... USING`, and a function result keep the collations combined from their
values. The analyzer relabels an operand to the session collation only where it is compared:
a function's arguments are bound in it and its result relabeled back to the combined
collations, and the planner groups, sorts, and partitions by relabeled copies of a query's
keys, relabeling a grouping column back after the aggregation.

The session collation does not apply to map keys, which are looked up, compared, and grouped
under their own collation only, or to the queries Trino rewrites statements such as
`SHOW TABLES` into. Where an operation can compare only code points, a non-default session
collation is rejected with `NOT_SUPPORTED` unless an operand is explicit: `LIKE`,
`position`, `TRIM` with characters, the other code-point searches, and `char` comparisons
and keys. The string partitioning and ordering columns of table function arguments, which
`COLLATE` cannot reach, are partitioned and ordered by their own collations, so a session
collation that determines another collation for one, as `ucs_basic` does for a `unicode_ci`
column, is rejected with `NOT_SUPPORTED`, and one that agrees is accepted.
`COPARTITION` of different collations is not supported.

The session collation is a SQL-session attribute, `Session.getCollation()`, as the path is,
and not a session property, so `SET COLLATION` and `SET NO COLLATION` are the only ways to
change it, without access control, as for `SET PATH`. The client carries it, as it carries the
path: the `X-Trino-Collation` request header sends its descriptor, and the
`X-Trino-Set-Collation` and `X-Trino-Reset-Collation` response headers change it. A client
declares the `COLLATION` capability to say it does, and `SET COLLATION` fails for one that does
not, so an older client cannot drop it silently. A view's, materialized view's, row filter's,
or column mask's query is analyzed in a session built for the view, without it, so a view's
analysis never uses it; creating a view or a
materialized view and refreshing one analyze the query without it too, so the stored
definition and its output collations do not depend on the creating session.

A prepared statement's collations are determined when it is prepared. The session stores a
prepared statement with the session collation it was prepared in, beside its SQL rather than
in it: clients keep a session's prepared statements and send them back verbatim, as they do
for compressed ones, so a statement prepared with a session collation is stored as
`$collation=<descriptor>;<sql>` (`StoredPreparedStatement`), and one prepared without one as
its SQL. `EXECUTE`, `DESCRIBE INPUT`, and `DESCRIBE OUTPUT` analyze the statement in that
collation, or without one. Restoring it is not access checked, since any user may set any
collation.

### Composite values and relations

A value of an array, map, or row type has a **collation shape**: the derivation of each
string it contains, mirroring its type. Combination and determination apply at each
string position, as comparing rows compares their fields pairwise, so
`ROW(1, ci_value) = ROW(1, 'a')` compares the second fields under `unicode_ci`.

A relation's output column records its derivation when it is not implicit from its type,
and keeps it through subqueries, `WITH` queries, joins, and aliases. A column combining
different implicit collations keeps derivation none. A reference to a column computed
only from literals is implicit (see Derivation). An explicitly collated value is implicit
once it is a relation column, as the standard specifies for a reference to a derived
column.

### Functions

A function's signature says how it treats collations. A string type in a signature either
names a collation variable, written `varchar(x) COLLATE c` and declared with
`@CollationParameters("c")` as a length is declared with `@LiteralParameters`, or declares
a collation; a plain `varchar` declares the default collation, `ucs_basic`. The binder
never drops a collation to find a declaration; only a cast does:

1. A collation variable binds the collation of the strings at its positions. Before
   resolution the analyzer gives them one collation: the one determined for them (9.15)
   when the variable is declared compared, as a type variable is declared comparable, and
   their combination (9.5) otherwise. Different implicit collations combine into none,
   which binds the default collation while the result keeps the derivation none. A result
   declared with the variable has the bound collation, so `upper` and `substr` keep their
   input's collation and `concat` the combined one. A function whose result is not a
   string, such as `date_parse` or `length`, gives each string its own variable, so its
   arguments need not combine, and modifiers such as `lpad`'s padding do not take part in
   the result's collation (6.33 SR 18a). Where overloads bind different variables, as
   `array_join` declares over `array(E)` and over strings, a literal or parameter still
   yields to the collation an overload binds from the other arguments.
2. A function that compares strings by code point, which is what `ucs_basic` does, declares a
   collation variable compared in `ucs_basic`:
   `@CollationParameters(value = "c", comparedIn = "ucs_basic")` over `varchar(x) COLLATE c`.
   So do `strpos`, `starts_with`, `replace` (its search string), `split`, the `regexp_*`
   functions, `approx_set`, and the two-argument `trim`, `ltrim`, and `rtrim`. The binder
   binds only `ucs_basic` to such a variable. A regular expression and the characters to
   trim are matched by code point too, so a collated string does not coerce to them
   implicitly, as it does not to `char`. The analyzer determines the strings at these
   positions together (9.15), the SQL-session collation included, and relabels them to
   `ucs_basic` when that is the collation determined for them, so
   `strpos(ci, 'a' COLLATE ucs_basic)` binds; otherwise the call fails with `NOT_SUPPORTED`,
   naming the collation and suggesting `COLLATE ucs_basic`. Such a function's string result,
   as of `replace`, `regexp_replace`, `regexp_extract`, `split_part`, `split`, `translate`, and
   `format`, is declared as a plain `varchar`: the default collation, implicit, even when all
   its arguments are literals or parameters. This is a deliberate first-version limitation,
   not a consequence of the code-point search: unlike `TRIM`, whose result keeps the source's
   derivation (6.33 SR 14d), these results do not yet derive from their source argument, so
   comparing one with a collated string needs `COLLATE`. Deriving them from the source would
   change the derivation of results combined with other strings, so it should land before
   collations are released or with a release note. `JSON_VALUE` and `JSON_QUERY` return
   `ucs_basic` likewise, unless `RETURNING` names a collated type.
3. A plain `varchar` parameter takes a default-collation string that the function does not
   compare: it is passed, as to a SQL routine or a plugin function, so no determination or
   session collation applies to it, and a collated argument does not bind to it. Plugin
   functions keep their plain `varchar` signatures, and so accept only default-collation
   strings until they declare collation variables. Functions whose result describes the
   arguments rather than deriving from their text, such as `typeof`, `to_hex`, `md5`, and
   `soundex`, declare a plain `varchar` result: the default collation, implicit.
   `TestGlobalFunctionCatalog` lists the built-in functions with plain `varchar` parameters
   and those compared in `ucs_basic`, so a new built-in is classified deliberately.
4. A declaration over a type variable, such as `max`, `element_at`, or `array_sort`,
   carries the collation in the bound type. Before resolution the analyzer relabels the
   strings bound to each variable to their combined collation, so a literal yields
   (`contains(ci_array, 'a')`). When strings of collations that combine into none are bound
   to one variable, as an array of differently collated strings and a probe, the binder
   cannot unify them; the analyzer resolves the call provisionally without collations,
   determines the strings at every type variable the function compares, and resolves it
   again with them relabeled, never keeping the provisional binding. A compared variable is
   one that is comparable or orderable, or that a comparison or hash operator dependency
   uses. Lambda parameters take the shapes of the values bound to their variables, from
   every overload that can accept the lambdas. A type variable used as the key of a map the
   function returns, as in `map_concat` and `map_zip_with`, is determined too, because
   building the map finds equal keys, and the map keeps the keys' collation: keys built from
   literals have the default collation with implicit derivation, so another map's keys do
   not relabel them. A map lookup, by subscript or `element_at`,
   determines each string of a composite key with the string at the same position of the
   index. `make_set_digest` adds a collated string's collation key, so strings equal under
   the collation count once.

A `char` has the default collation with implicit derivation, as a `varchar` without a
collation does, and no collation parameter, so a string derived from one, such as
`ch || 'x'`, is implicit `ucs_basic`. The analyzer cannot align a collated string with a
`char`; it rejects such a comparison with `COLLATION_MISMATCH`, directly or through a
function that compares a type variable, such as `greatest`.

`TRIM` with characters compares the source and the characters by code point, in the
collation determined for them, and its result is the trimmed source, with the source's
collation and derivation (6.33 SR 14d). The `trim`, `ltrim`, and `rtrim` functions with
characters are Trino extensions and return the default collation their signatures declare.
The pattern navigation functions `FIRST`, `LAST`, `PREV`, and `NEXT` return a value of
another row, with the operand's derivation, and the proper columns of the built-in
`exclude_columns` keep the derivations of the input columns they retain, as a projection
does. A prepared statement's parameter yields like a literal: a string parameter of the
default collation is coercible whatever its spelling, such as the `CAST(NULL AS varchar)`
that JDBC sends for a null string, and one with `COLLATE` keeps it. A map parameter was built
with its keys, so its keys keep their collation with implicit derivation, as for a map written
in the query. Written in a query,
`CAST(NULL AS varchar)` is implicit, as any cast is (6.13 SR 11).

## Optimizer correctness

A collated type is comparable and orderable, but equality under it does not identify a
string: under `unicode_ci`, `'Alice'` and `'ALICE'` are equal and distinguishable. Every
rewrite that replaces a value by an equal one, or derives facts about one value from an
equal one, changes results. An inner join of `'Alice'` and `'ALICE'` under `unicode_ci`
must project both strings; merging the right key's symbol into the left one projects
`'Alice'` twice.

The planner identifies these types with `Collations.hasNonDefaultCollation`, which is
true for a collated `varchar` and for any type containing one. The rewrites that check it:

| Rewrite | Behavior for collated types |
| --- | --- |
| Equality inference | Does not substitute one side of an equality for the other. |
| Join symbol aliasing (`UnaliasSymbolReferences`) | Does not merge the join keys' symbols. |
| Decorrelation (`PlanNodeDecorrelator`) | Does not let a correlated equality on collated strings substitute the inner symbol for the outer one. |
| Domain extraction (`DomainTranslator`) and `EffectivePredicateExtractor` | Produce no domain. The predicate stays a filter. |
| Dynamic filtering | Creates no dynamic filter on a collated join key. |
| Function preimages, comparison preimages, cast unwrapping | Decline. A collation does not order a value as a code-point range bounds it. |
| Filter pushdown below window, ranking, `MarkDistinct`, and aggregation nodes | Keeps a conjunct that reads a collated string above the node: it can tell apart strings of one group or partition. |
| Planner constant properties (`ActualProperties`) | Records no collated constant: constants are compared without collations, and a join would transfer one to an equal key. |
| `OptimizeDuplicateInsensitiveJoins` | Declines a join with a collated key: rows matching one probe row can hold different strings. |
| `PreAggregateCaseAggregations` | Declines a collated case operand: grouping by it merges strings the conditions tell apart. |
| `PushPartialAggregationThroughJoin` | Declines when the join filter reads a collated string of the side the aggregation would move to: the filter runs above the partial aggregation and could tell apart strings it grouped. |
| TopN, aggregation, join, and index-lookup pushdown | Declines when the connector would order, group, deduplicate, or match collated strings, unless it declares `COLLATED_OPERATIONS`; the built-in `count` of a collated column, identified by its function id, is pushed. |
| Connector expression translation | Translates an operation over a collated string only for a connector with `COLLATED_OPERATIONS`; any connector receives collated strings where they are only passed (see Connectors and clients). |

A missed guard fails in one of two ways. Where it hands collated strings to type
operators without collation comparisons, the query fails with an error. Where it
substitutes equal values, results are silently wrong, which is why every substituting
rewrite must check the type. Rewrites that rely only on hash compatibility, such as
partitioned exchanges, stay valid, because the type's hash already follows the
collation. Value sets never order a collated string by its bytes: their type operators
have no collation comparisons, so a value set of collated strings fails rather than
comparing them.

The guard is specific to collations. Every other type keeps its current treatment, so
collations add no plan changes to queries that do not use them.

## Execution cost

Comparing or hashing a collated string applies the collation. ICU compares Java strings,
so each comparison decodes both values, and a hash builds a complete collation key. For
strings of about a dozen characters, a collated comparison costs about nine times a byte
comparison and a collated hash about twenty times a byte hash, while comparing two
precomputed keys costs about the same as comparing bytes. ICU collators are used through
per-thread copies, because a shared frozen collator serializes comparisons on an
internal lock.

Grouping and sorting therefore use collation keys, through the hidden `$collation_key`
function, which returns `varbinary`:

- `GroupByCollationKey` groups an aggregation by `$collation_key(x)` and produces the
  group's value with `any_value(x)`. Equal keys identify strings equal under the
  collation, so the groups are the same, and the value is a member of its group. It
  applies to single-step aggregations with one grouping set, including `DISTINCT` and
  `count(DISTINCT x)` once they are rewritten to grouping.
- `SortByCollationKey` rewrites sorts and windows whose order or partition keys include a
  collated string, and ranking TopN and row numbering whose partition keys do. Each projects the key below the
  node, orders or partitions by it, and projects it away above the node, which still
  receives and produces the strings. A null string has a null key, so null ordering is
  unchanged. A TopN is not rewritten: it compares most rows only with its current bound,
  so a key computed for every row, including the rows it discards, costs more than the
  comparisons it saves. Over the 150,000 TPC-H customers, `ORDER BY custkey, name LIMIT 10`
  with the name collated took 30 ms comparing the strings and 43 ms ordering by keys under
  `unicode_ci`, and 30 ms and 59 ms under `unicode_ci_pad` (`BenchmarkCollatedQueries`,
  `topn` and `topn_keys`); a review measurement over 80,000 `PAD SPACE` rows found 48 ms and
  116 ms.
  Ranking TopN and windows partition by hashing every row, which a key replaces at the
  same cost, but a ranking TopN orders each partition as a TopN does, by the strings: a
  review measurement of `row_number() ... <= 10` ordered by a unique number and a collated
  name over 80,000 rows found 56 ms comparing the strings and 150 ms ordering by keys.

Over 150,000 TPC-H customer names under the same collation (`en_ci`, at the time) with and
without the rules, a `GROUP BY` took 101–110 ms against 203–207 ms, and a complete sort
89 ms against 183 ms. Every name was a group of its own, so the measurements show the cost
of comparing and hashing strings, not of groups with many rows per key; long `PAD SPACE`
strings, whose keys need a large temporary buffer, were not measured.

The rules always apply: they preserve results, so there is no setting to disable them.
Joins still compare with the collation, because a join on keys computed on both sides
measured no faster than the collated join.

## Connectors and clients

A connector stores collated columns only if it declares the `COLLATED_COLUMNS` connector
capability, which promises that it compares the column under its collation wherever it
compares values itself. Without it, a collated type fails with `NOT_SUPPORTED` wherever a
table's column types reach the connector for storage: creating a table, including with
`CREATE TABLE AS`, adding a column or field, changing a column or field type, or creating a
materialized view, before the connector maps the type, so a
connector cannot drop a collation by storing an uncollated type. The capability does not
guard other inputs: a connector's table function can receive collated input columns
without it, and its processor must then compare such values with the input type's
operators, which follow the collation, rather than by their bytes. The memory connector declares the
capability, which reports no layouts. A connector that reports partitioning, bucketing,
grouping, or ordering on a collated column guarantees it under the collation: strings equal
under it are in one partition or group. A layout computed from bytes may still be used to
schedule reads, but is not reported as a table property, so the planner keeps the exchanges
and sorts the collation needs. A materialized view stores its rows, so a collated output
column needs the capability too. Views persist column types by their SQL spelling and work
with any connector that stores views by that spelling; a view catalog that converts the
columns to a type system without collations, such as Iceberg's REST and JDBC catalogs,
rejects a collated output column rather than dropping the collation.

A view or materialized view whose query, analyzed again, produces other collations than its
stored columns, or none, is stale, and reading or refreshing it fails: the stored type is how
its users compare the column. Refreshing validates the output collations as creating does, and
compares them with the stored columns before deciding whether the view is fresh. When the
output columns are unchanged, a view's query is analyzed with its sources' current
collations, as for any other change to its sources: if a source column changes from
`varchar` to `varchar COLLATE unicode_ci`, a view counting the distinct names counts `alice`
and `ALICE` as one, without being stale.

A connector receives operations over collated strings only if it declares the
`COLLATED_OPERATIONS` capability, because a connector that ignores a type's collation would
compare, order, and group under its own rules: base-jdbc's comparison rewrite, for one, pushes
any comparison whose operands it can render. For such a connector the engine offers collated
strings wherever it offers other values: `ConnectorExpressionTranslator` translates filters,
projections, and join criteria over them as over any other string, and TopN, aggregation, join,
and index-lookup pushdown consider collated keys. The connector must apply each string's
collation, as its type carries it, or leave the operation to the engine; the capability makes
no connector do so, and no connector declares it.

Without the capability, a connector receives a collated string only where it is passed rather
than operated on: as a column or a constant, a field of a row whose other fields it reads, or
the operand of `IS NULL`. Every other expression over a collated string, a cast to or from a
collated type included, stays with the engine, and so does every TopN, aggregation, join, or
index lookup that would order, group, deduplicate, or match collated strings. The opaque
`$engine_expression` that carries the whole filter for the connector to ask Trino to evaluate
reaches every connector, as before. With or without the capability, domains never contain
collated strings: an `IS NULL` or `IS NOT NULL` restriction on a collated column, and domains
over other columns, such as `id >= 1`, accompany the expression as usual.

A connector that only prunes with such a filter returns it in the remaining expression, and
it compares under the collation with `TypeOperators.collationComparison`. An absent remaining
expression means the connector did not apply the expression, and Trino keeps the whole
filter. A connector that returns `Constant.TRUE` as the remaining expression enforces the
translated expressions exactly, under each operation's
collation, which may be a `COLLATE` override of the column's; the same applies when the
filter selects rows for a delegated `DELETE`, `UPDATE`, or `MERGE`, where no engine filter
can correct the rows written. A connector may use statistics only when they are ordered by
the comparison's collation, or are proved conservative for it: byte-order bounds are valid
for `ucs_basic` and not for `ucs_basic_pad`, under which `a` sorts after `a` followed by a
tab.

Clients parse type names, so a collated column is reported as its type without the
collation, including in nested types, wherever a client reads a type:
result columns, `DESCRIBE INPUT` and `DESCRIBE OUTPUT`, and `system.jdbc.columns.type_name`,
behind JDBC `DatabaseMetaData.getColumns`. The declaration is available through SQL, which
schema export should use: `information_schema.columns.collation_name` and
`COLLATION FOR (expr)` report the collation, and `DESCRIBE`, `SHOW CREATE TABLE`, and
`information_schema.columns.data_type` show the SQL spelling with `COLLATE`.

A prepared statement's parameter yields like a literal (see Functions), so `name = ?` with
`setString(i, null)` or `setNull(i, Types.VARCHAR)` compares to `NULL` on a collated column
instead of failing, in both of the JDBC driver's prepare modes. `DESCRIBE INPUT` describes an
unbound parameter of `COLLATION FOR (?)` as `varchar`.

## Compatibility

- Existing queries that don't use a nondefault collation, including through views or
  derived inputs, retain the existing `VARCHAR` comparison behavior, plans, and
  performance. A query can use a nondefault collation without writing `COLLATE` or
  returning a collated column, as through a view that filters with `COLLATE`.
- The metadata changes are intentional: `information_schema.columns` gains the
  `collation_catalog`, `collation_schema`, and `collation_name` columns, and
  `information_schema.collations`, `character_sets`, and
  `collation_character_set_applicability` are new tables. A query that lists all columns of
  `information_schema.columns` sees the new columns.
- `COLLATE`, `COLLATION`, `COLLATIONS`, `PAD`, and `SPACE` become non-reserved keywords,
  so existing identifiers with those names keep working.
- Existing type descriptors and plans are unchanged, except that a type name can no longer
  start with an apostrophe, which now starts a text parameter: `array('custom')` is `array`
  with the text parameter `custom`. A coordinator and its workers must run the same version, as
  for any type change.
- A view that uses a collation is not readable by an older version, even when it returns
  only ordinary types, such as a `bigint` count filtered with `COLLATE`; rolling back
  requires recreating such views. The same holds for stored SQL routines and materialized
  views whose definitions use `COLLATE`: an older version cannot parse them, even when the
  routine returns an ordinary type or the materialized view stores only ordinary types. Rows
  already stored in a materialized view may still be readable, but refreshing it, or
  anything that analyzes its definition again, fails.
- An ICU upgrade can change a collation's equality, not only its order, with no change to
  the type: between ICU 72.1 and 79.1, U+1C89 and U+1C8A became equal under `unicode_ci`,
  and collation keys and hashes of unchanged equalities changed. Queries and views recompute
  under the new rules, so a filter can match more rows and groups can merge. A materialized
  view keeps results computed under the old rules: a refresh is skipped while its source
  snapshot is unchanged, and an incremental refresh adds rows computed under the new rules
  beside the old ones. Recreate and repopulate an affected materialized view, or verify that
  a refresh recomputes all of its rows. A connector must not
  report a collated layout or ordering, or reuse stored collation keys, hashes, or bounds,
  unless it verifies they were produced under the version Trino runs.
- Release notes call out the metadata changes and the view rollback limitation, and link
  to the public guidance on upgrades in the collation documentation, which covers equality
  changes and rebuilding materialized views.

## Departures from the standard

The implementation follows ISO/IEC 9075-2:2023 except as listed here.

| Area | Standard | Trino |
| --- | --- | --- |
| Literal derivation | A character string literal is implicit (5.3 SR 19). | A string literal, `NULL`, and a prepared statement's parameter are coercible, and yield to an implicit or explicit operand. A typed literal (`varchar 'a'`) is implicit. Expressions carry the derivation forward as the standard specifies for their operands: `upper` keeps its operand's (6.33 SR 9) and `\|\|` combines its operands' (6.32 SR 3), so `upper('alice')` and `'AL' \|\| 'ICE'` yield to a column's collation while `upper('a' COLLATE ucs_basic)` is explicit; `CASE`, `COALESCE`, `IF`, `NULLIF`, arrays, and functions over a type variable combine theirs. A reference to a relation column is implicit even when the column is computed only from literals, so `x IN ('a')` compares under `x`'s collation while `x IN (VALUES 'a')`, which the standard defines as the same, fails. |
| Comparing a value of derivation none with literals | The literal is implicit and decides. | It fails, because no operand has a collation of its own. |
| `WITH` query columns | A string column of a `WITH` query must have a collation (7.17 SR 3d). | A column of derivation none is accepted; comparing it still fails. A view's column must have one. |
| Pad attribute | A collation with another pad attribute is defined with `CREATE COLLATION` (11.43). | No `CREATE COLLATION`; the predefined `_pad` collations are the `PAD SPACE` collations. |
| `SET COLLATION` | `SET COLLATION <value specification> [FOR character set list]` (19.10): a string names the collation. | Also a collation name, as an identifier. `FOR` is not supported: `varchar` has one character set. |
| SQL-session collation scope | Every determination uses it (9.15 SR 4). | Map keys, views, materialized views, SQL routine bodies, the JDBC driver's metadata calls, and the queries of statements such as `SHOW TABLES` do not use it. Code-point operations (`LIKE`, `position`, `TRIM` characters, `char`) reject a non-default one unless a collation is explicit; table function partitioning and ordering reject one that differs from the column's collation. |
| Collation names | Regular identifiers fold to upper case; the names are `UCS_BASIC` and `UNICODE`. | Unquoted names fold to lower case, and a quoted name must be lower case. |
| `NO PAD` and ignorable characters | The shorter value is less (4.3.2). | ICU collations follow ISO/IEC 14651, under which a completely ignorable character, such as a zero-width space, has no weight: `'a'` equals `'a' \|\| chr(8203)`. |
| `PAD SPACE` under ICU | The shorter value is extended with spaces (4.3.2). | Weights are padded, not characters (see Pad attribute). |
| Spaces and punctuation | ISO/IEC 14651's table makes them variable. | `unicode` and `unicode_ci` treat them as non-ignorable, so that trailing spaces are governed only by the pad attribute. |
| `information_schema` | Collations and character sets are identified by catalog, schema, and name, and every string column has a collation (ISO/IEC 9075-11). | Collations and the one character set, `UTF8`, are not schema objects, so their catalog and schema are null. Every `varchar` column reports its collation, `ucs_basic` by default; `char` reports none. |

Implementation-defined choices: the character set of `varchar` is an implementation-defined
Unicode character set, so its default collation and that collation's pad attribute are
implementation-defined (10.5 GR 3). The default collation is `ucs_basic` with `NO PAD`,
the existing comparison. The default collation of a standard character set such as `UTF8`
would be `PAD SPACE` (10.5 GR 2).

Not supported: the client-module collation (9.15 SR 4d), `CREATE` and
`DROP COLLATION` and the `USAGE` privilege (11.43, 11.44), schema-qualified collation names,
character sets other than Unicode, collations on `char`, a column-level collate clause after
column constraints (11.4), a collate clause in a `ROLLUP`, `CUBE`, or `GROUPING SETS` list,
which take only column references in Trino (7.13), and a collate clause on
a `MATCH_RECOGNIZE` partitioning column (7.7).

## Limitations

- `PAD SPACE` under ICU collations pads weights, not characters, which differs from the
  standard for characters with no weight or several weights at a level.
- Grouping or sorting an array, map, or row that contains collated strings compares with
  the collation, without collation keys.
- `LIKE` supports only the default collation.
- Joins, `IN` lists, and comparisons apply the collation per comparison and are several
  times slower than byte comparisons.
- Predicates on collated columns produce no collated value-comparison domains (an `IS NULL`
  or `IS NOT NULL` restriction is still a domain), and operations over collated strings reach
  as native expressions only connectors with `COLLATED_OPERATIONS`; the opaque
  `$engine_expression` reaches every connector. The strings equal to a value under a
  collation form an equivalence class, not a code-point range. Collated domains would need
  domains that compare under the collation, and values that mean equal rather than
  identical.
