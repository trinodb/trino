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
expressions, the `PAD SPACE` pad attribute, `COLLATION FOR`, `SHOW COLLATIONS`, and
`information_schema.collations`. Existing queries that don't use a nondefault collation,
including through views or derived inputs, retain the existing `VARCHAR` comparison
behavior, plans, and performance: the default collation is the existing type with its
existing operators.

The design does not cover character sets other than Unicode, user-defined collations
(`CREATE COLLATION`), collations on `char`, or collation-aware pattern matching. `LIKE` and the functions that search a string's
contents reject non-default collations instead of silently comparing code points.

## Vocabulary

| Term | Meaning |
| --- | --- |
| Collation | A named, immutable comparison rule over strings, with a pad attribute. |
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
| `unicode` | The Unicode Collation Algorithm with the root ordering (ISO/IEC 14651), tertiary strength | Base letters, accents, and case |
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

`Collation` is a final SPI value: a canonical name and a pad attribute, with no
comparison code and no SQL rendering. `VarcharType.getCollation()` returns it. The type
descriptor carries the collation as a text type parameter after the length, using the
new `TypeParameter.Text`:

| Descriptor | SQL spelling |
| --- | --- |
| `varchar(10)` | `varchar(10)` |
| `varchar(10,'unicode_ci')` | `varchar(10) COLLATE "unicode_ci"` |
| `varchar(10,'unicode_ci pad space')` | `varchar(10) COLLATE "unicode_ci" PAD SPACE` |
| `varchar(2147483647,'unicode')` | `varchar COLLATE "unicode"` |

The text parameter is the collation's **descriptor**: its name, followed by
` pad space` for a `PAD SPACE` collation. The default collation is never written, so every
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

A `NO PAD` collation treats every character as significant. A `PAD SPACE` collation
compares the shorter of two strings as though it were extended with spaces to the length
of the longer (ISO/IEC 9075-2 4.3.2): `'abc  '` equals `'abc'`, and `'abc' || chr(9)`
sorts before `'abc'`, because a tab sorts below a space. Leading and inner spaces stay
significant. Collations that differ only in their pad attribute are different
collations, and combining them implicitly is a conflict.

`ucs_basic PAD SPACE` compares as `char(n)` does: the bytes past the end of the shorter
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
assignment ignores collations.

### SQL syntax

The type grammar accepts `type COLLATE identifier [PAD SPACE | NO PAD]` as a
left-recursive type suffix, as it accepts `type ARRAY`, and builds a `CollatedDataType`
node around the type it follows. ISO/IEC 9075-2 allows a collate clause only for
character string types. The grammar is generic and plugin-extensible, so it accepts the
clause after any type, and analysis rejects it except for `varchar` with `TYPE_MISMATCH`.
The clause binds before a following `ARRAY`, so `varchar COLLATE unicode_ci ARRAY` is an
array of collated strings.

The expression form, `expression COLLATE identifier [PAD SPACE | NO PAD]`, binds tighter
than `||`. A type or an expression takes one collate clause (6.1, 6.32), so a second one
is a syntax error unless the expression is parenthesized:
`(x COLLATE unicode) COLLATE unicode_ci` has `unicode_ci`. `COLLATE`, `COLLATION`, `COLLATIONS`, `PAD`, and `SPACE` are non-reserved
keywords, so existing identifiers with those names keep working.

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
| A string literal, `NULL`, `CAST(NULL AS varchar)`, or a parameter replaced by one; a function result computed only from them | Coercible, `ucs_basic` |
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

`SET COLLATION name [PAD SPACE | NO PAD]` sets the SQL-session collation (19.10), and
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
`DISTINCT`, set operations, `DISTINCT` aggregation arguments, and `PARTITION BY`, the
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
`position`, `TRIM` with characters, the other code-point searches, `char` comparisons and
keys, `DISTINCT` aggregations over `varchar`-declared functions, and the string partitioning
and ordering columns of table function arguments, which `COLLATE` cannot reach.
`COPARTITION` of different collations is not supported.

The session collation is the `session_collation` system session property, by its
descriptor, so clients keep it as they keep any session property, and `SET SESSION` and
`RESET SESSION` set and remove it as well, under the same access control. A view's,
materialized view's, row filter's, or column mask's query is analyzed in a session without
system session properties, so a view's analysis never uses it; creating a view or a
materialized view and refreshing one analyze the query without it too, so the stored
definition and its output collations do not depend on the creating session.

A prepared statement's collations are determined when it is prepared. The session stores a
prepared statement with the session collation it was prepared in, beside its SQL rather than
in it: clients keep a session's prepared statements and send them back verbatim, as they do
for compressed ones, so a statement prepared with a session collation is stored as
`$collation=<descriptor>;<sql>` (`StoredPreparedStatement`), and one prepared without one as
its SQL. `EXECUTE`, `DESCRIBE INPUT`, and `DESCRIBE OUTPUT` analyze the statement in that
collation, or without one. Restoring the collation the session already has is not access
checked, so a collation an administrator configures applies; a different one is checked as
setting the property, since a client sends it.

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

String functions are declared over default-collation types, and the engine handles
collated arguments without per-function annotations:

1. Binding first uses the collated argument types, so a declaration over a type
   variable, such as `max`, `element_at`, or `array_sort`, carries the collation.
2. When no declaration accepts the collated arguments, the binder binds them again as
   default-collation strings, including strings nested in arrays, maps, and rows. This is
   how `upper(x)` binds `upper(varchar(x))` and `concat_ws(',', array)` binds
   `concat_ws(varchar, array(varchar))`.
3. A string result of a function with collated string arguments takes their combined
   collation, so `upper` and `substr` keep their input's collation. Aggregate and
   window functions that return strings, such as `max` and `listagg`, return their
   argument's collation.

The second step is safe only because the analyzer aligns the operands of every
comparison to one collation before resolving the comparison. A `char` has no collation,
so the analyzer cannot align a collated string with one; it rejects such a comparison
with `COLLATION_MISMATCH`, directly or through a function that compares a type variable,
such as `greatest`. Without that check, the second step would bind the comparison as a
comparison of uncollated strings and compare code points. For functions over type
variables, before resolution the analyzer relabels the strings bound to each variable to
their combined collation, so a literal yields (`contains(ci_array, 'a')`). After
resolution it determines the strings at every type variable the function compares: one
that is comparable or orderable, or that a comparison or hash operator dependency uses.
Lambda parameters take the shapes of the values bound to their variables, from every
overload that can accept the lambdas. A type variable used as the key of a map the function
returns, as in `map_concat` and `map_zip_with`, is determined too, because building the map
finds equal keys. A map lookup, by subscript or `element_at`, determines each string of a
composite key with the string at the same position of the index. `DISTINCT` compares an
aggregation's arguments as bound, so a collated argument that binding relabels to a
default-collation parameter, as `listagg` declares, fails with `NOT_SUPPORTED`.

A string function's result takes the combined collation of the arguments it derives from:
all string arguments, or for `trim`, `ltrim`, `rtrim`, `lpad`, `rpad`, and `normalize` the
first, which is the transformed string (6.33 SR 14d, 18a). Functions whose result describes
the arguments rather than deriving from their text, such as `typeof`, `to_hex`, `md5`, and
`soundex`, return the default collation, implicit. The pattern navigation functions `FIRST`,
`LAST`, `PREV`, and `NEXT` return a value of another row, with the operand's derivation, and
the proper columns of the built-in `exclude_columns` keep the derivations of the input columns
they retain, as a projection does. A prepared statement's parameter yields like a literal: a
string parameter of the default collation is coercible whatever its spelling, such as the
`CAST(NULL AS varchar)` that JDBC sends for a null string, and one with `COLLATE` keeps it.
Written in a query, `CAST(NULL AS varchar)` is implicit, as any cast is (6.13 SR 11).

Built-in functions that search or compare their arguments' contents by code point, such
as `strpos`, `starts_with`, `replace`, `split`, the `regexp_*` functions, `approx_set`,
`make_set_digest`, and the two-argument `trim`, `ltrim`, and `rtrim`, whose second argument
lists characters to remove, fail with `NOT_SUPPORTED` for a collated argument. The check matches the
resolved built-in function, so a plugin function of the same name is unaffected.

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
| TopN, aggregation, join, and index-lookup pushdown | Declines when the connector would order, group, deduplicate, or match collated strings; `count` of a collated column is pushed. |
| Connector expression translation | Does not translate, except a bare column, which compares nothing, and comparisons for a connector with `COLLATED_PREDICATES` (see Connectors and clients). |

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
  `unicode_ci`, and 30 ms and 59 ms under `unicode_ci PAD SPACE` (`BenchmarkCollatedQueries`,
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
column type reaches the connector, before the connector maps the type, so a connector
cannot drop a collation by storing an uncollated type. The memory connector declares the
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

A connector receives native typed comparison expressions over collated strings only if it
declares the `COLLATED_PREDICATES` capability, because a connector that ignores a type's collation would
compare under its own rules: base-jdbc's comparison rewrite, for one, pushes any comparison
whose operands it can render. For such a connector, `PushPredicateIntoTableScan` translates
the comparisons (`=`, `<>`, `<`, `<=`, `>`, `>=`, `IS DISTINCT FROM`), `IN`, and `BETWEEN` of a
filter into `ConnectorExpression`s. After determination both operands of each comparison have
its collated type, and each operand is a column, a constant, or a cast to that type, which
is how `COLLATE` and the relabeling of a `BETWEEN` value or a simple `CASE` operand appear.
A cast's source must itself be a column, a constant, or a cast, so a computation such as
`lower(c) COLLATE unicode_ci = 'a'` is not translated. Any other expression over a collated
string, and every domain for a value comparison under a nondefault collation, stays with the
engine; an `IS NULL` or `IS NOT NULL` restriction on a collated column, and domains over other
columns, such as `id >= 1`, accompany the expression as usual. The capability governs the translation into
comparison calls only: the opaque `$engine_expression` that carries the whole filter for the
connector to ask Trino to evaluate reaches every connector, as before. Join criteria are not
offered, so `COLLATED_PREDICATES` does not make a join with a collated comparison eligible for
join pushdown, nor is field selection from a row that contains a collated string (a
first-version limitation).

A connector that only prunes with such a filter returns it in the remaining expression, and
it compares under the collation with `TypeOperators.collationComparison`. An absent remaining
expression means the connector did not apply the expression, and Trino keeps the whole
filter. A connector that returns `Constant.TRUE` as the remaining expression enforces the
translated comparisons exactly, under the comparison's
collation, which may be a `COLLATE` override of the column's; the same applies when the
filter selects rows for a delegated `DELETE`, `UPDATE`, or `MERGE`, where no engine filter
can correct the rows written. A connector may use statistics only when they are ordered by
the comparison's collation including its pad attribute, or are proved conservative for it:
byte-order bounds are valid for `ucs_basic` `NO PAD` and not for `ucs_basic PAD SPACE`, under
which `a` sorts after `a` followed by a tab.

Clients parse type names, so a collated column is reported as its type without the
collation, including in nested types and for `PAD SPACE`, wherever a client reads a type:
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
- The metadata changes are intentional: `information_schema.columns` gains a
  `collation_name` column, and `information_schema.collations` is a new table. A query
  that lists all columns of `information_schema.columns` sees the new column.
- `COLLATE`, `COLLATION`, `COLLATIONS`, `PAD`, and `SPACE` become non-reserved keywords,
  so existing identifiers with those names keep working.
- Existing type descriptors and plans are unchanged, except that a type name can no longer
  start with an apostrophe, which now starts a text parameter: `array('custom')` is `array`
  with the text parameter `custom`. A coordinator and its workers must run the same version, as
  for any type change.
- A view that uses a collation is not readable by an older version, even when it returns
  only ordinary types, such as a `bigint` count filtered with `COLLATE`; rolling back
  requires recreating such views.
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
| Collate clause | `COLLATE name` (10.7); the pad attribute belongs to `CREATE COLLATION` (11.43). | `COLLATE name PAD SPACE` and `COLLATE name NO PAD`. `COLLATION FOR` and `information_schema.columns.collation_name` report `unicode_ci PAD SPACE`, which `information_schema.collations` does not list. |
| `SET COLLATION` | `SET COLLATION <value specification> [FOR character set list]` (19.10): a string names the collation. | A collation name, which a pad attribute may follow as in a collate clause. `FOR` is not supported: `varchar` has one character set. |
| SQL-session collation scope | Every determination uses it (9.15 SR 4). | Map keys, views, materialized views, and the queries of statements such as `SHOW TABLES` do not use it. Code-point operations (`LIKE`, `position`, `TRIM` characters, `char`), `DISTINCT` over `varchar`-declared aggregations, and table function partitioning and ordering reject a non-default one unless a collation is explicit. |
| Collation names | Regular identifiers fold to upper case; the names are `UCS_BASIC` and `UNICODE`. | Unquoted names fold to lower case, and a quoted name must be lower case. |
| `NO PAD` and ignorable characters | The shorter value is less (4.3.2). | ICU collations follow ISO/IEC 14651, under which a completely ignorable character, such as a zero-width space, has no weight: `'a'` equals `'a' \|\| chr(8203)`. |
| `PAD SPACE` under ICU | The shorter value is extended with spaces (4.3.2). | Weights are padded, not characters (see Pad attribute). |
| Spaces and punctuation | ISO/IEC 14651's table makes them variable. | `unicode` and `unicode_ci` treat them as non-ignorable, so that trailing spaces are governed only by the pad attribute. |
| `information_schema` | Collations are identified by catalog, schema, and name, and every string column has one (ISO/IEC 9075-11). | Only the name is reported, and `collation_name` is null for a column of the default collation and for `char`. |

Implementation-defined choices: the character set of `varchar` is an implementation-defined
Unicode character set, so its default collation and that collation's pad attribute are
implementation-defined (10.5 GR 3). The default collation is `ucs_basic` with `NO PAD`,
the existing comparison. The default collation of a standard character set such as `UTF8`
would be `PAD SPACE` (10.5 GR 2).

Not supported: the client-module collation (9.15 SR 4d), `CREATE` and
`DROP COLLATION` and the `USAGE` privilege (11.43, 11.44), schema-qualified collation names,
character sets other than Unicode, collations on `char`, a column-level collate clause after
column constraints (11.4), `GROUP BY x COLLATE c` with `SELECT x`, and a collate clause on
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
  or `IS NOT NULL` restriction is still a domain), and reach as native typed comparison
  expressions only connectors with `COLLATED_PREDICATES`; the opaque `$engine_expression`
  reaches every connector. The strings equal to a value under a
  collation form an equivalence class, not a code-point range. Collated domains would need
  domains that compare under the collation, and values that mean equal rather than
  identical.
