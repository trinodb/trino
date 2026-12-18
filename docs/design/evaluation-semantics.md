# Evaluation semantics for optimizations

An optimizer rule changes how a query is evaluated: it reorders, removes, or moves
expressions, and it prunes rows before expressions see them. Evaluation order is not
observable for expressions that cannot fail, but a failure shows which expressions were
evaluated on which rows. This document states which failures a rewrite may drop and
which it must preserve, so that a rule can be checked against one contract instead of
repeating its own version of it.

## Failures are part of the result

For a query, SQL allows a set of outcomes across all permitted evaluation orders. Each
outcome is either a result or an error. A rewrite is valid only if every outcome of the
rewritten plan is an outcome of the original plan. A rewrite may therefore drop an error
only when the original plan could also produce a result, and that result must be the
one the original plan produces. It must never add an error, and it must never turn an
error the original plan always raises into a result.

When several errors are possible, any of them may be reported, except where SQL dictates
an order: in a `CASE`, the first failing `WHEN` condition precedes later clauses, which
are not evaluated.

## What SQL permits

ISO/IEC 9075-1:2023, Subclause 6.3.3.3, makes the order of evaluation
implementation-dependent in general. A part of an expression or search condition is
*inessential* when the result of that expression or search condition does not depend on
it, that is, when the result is the same for every value the part could take. If
evaluating an inessential part would raise an exception, it is implementation-dependent
whether the exception is raised. A part is inessential by the structure of the expression
alone; no other part has to be evaluated for it. Whether an invocation of a
nondeterministic routine is essential is implementation-defined. For example, with
`x = 0`:

| Expression | Is `10 / x` inessential? | Must its error be raised? |
|---|---|---|
| `10 / x + 1` | No | Yes |
| `x <> 0 AND 10 / x > 1` | Yes: `FALSE AND` anything is `FALSE` | No |
| `NULL AND 10 / x > 1` | No: the result is `NULL` or `FALSE` depending on it | Yes |
| `NULL + 10 / x` | Yes: the result is `NULL` regardless | No |
| `ROW(10 / x) IS NULL` | Yes: a row value is never null, so the result is `FALSE` | No |
| `10 / x = 0` | No: the result is `TRUE` or `FALSE` depending on it | Yes |

`AND` and `OR` therefore impose no order on their operands. Conditional constructs do.
`CASE` evaluates its `WHEN` conditions in order and only the selected result, and
`COALESCE` evaluates an operand only if the previous ones are null. `NULLIF(V1, V2)` is
defined as `CASE WHEN V1 = V2 THEN NULL ELSE V1 END`, so it evaluates both operands. The
standard relies on this ordering: `PERCENT_RANK` is defined with a `CASE` that avoids
dividing by zero. Trino's `IF`, `TRY`, and lambda bodies, which SQL does not define,
likewise evaluate only what their semantics select.

Clauses fix the rows on which expressions are evaluated. The select list sees only the
rows that `WHERE` keeps, a join condition is not evaluated for null-extended rows, and
an aggregate's arguments are evaluated only on the rows its `FILTER` admits. Evaluating
an expression on any other row is not an evaluation SQL performs, so its errors are
never allowed. Within those rows, SQL evaluates every essential part of every
expression: a derived table evaluates its select list on every row of its source, even
rows that an enclosing query discards later.

## Unobservable evaluations

Trino allows more than SQL does. In

```sql
SELECT * FROM (SELECT 1 / x AS z, y FROM t) WHERE y = 5
```

SQL evaluates `1 / x` on every row of `t`, because the derived table is evaluated
before the outer `WHERE`. Pushing `y = 5` into the scan skips `1 / x` on the rows where
`y <> 5`, so a row with `x = 0` and `y = 7` no longer fails the query. Trino accepts this
deliberately: an evaluation whose value cannot affect the result of the statement is
*unobservable*, and its error is optional, like an inessential one. For the row above,
`y = 5` is false, so the outer query removes the row whatever `1 / x` would produce.
Pruning unused projections, `count(*)` over a projection, `LIMIT` without `ORDER BY`, and
removing rows that a join removes anyway rely on the same extension.

The extension has a boundary. An evaluation is unobservable, like an inessential part,
only if the result of the statement is the same for every value it could take. In the
derived-table example, a separate predicate, `y = 5`, rules the row out. A predicate
cannot rule out its own row, because its result is what decides the row. In

```sql
SELECT * FROM t WHERE 1 / x = 0
```

a rewrite could derive the values of `x` for which `1 / x = 0` holds and filter `t` to
them, treating `x = 0` as unconstrained because the division fails there. That rewrite
is invalid. For a row with `x = 0`, the comparison is `TRUE` or `FALSE` depending on the
value of the division, so the division is essential and its failure must be reported.

## Rules for rewrites

These rules follow from the contract above:

1. Skip an evaluation only when the result is the same for every value it could take:
   the evaluation is inessential, or another predicate removes its row. A rewrite may
   use the structure of an expression for this, for example by folding `e IS NULL` to
   `FALSE` when `e` cannot be null. Whether a rule does so is a choice; skipping an
   inessential evaluation is never required.
2. Do not evaluate an expression on rows or branches where SQL does not evaluate it,
   unless the expression cannot fail there. Moving an expression below a join or out of
   a `CASE` branch evaluates it in more places.
3. Replace an expression only with one that produces the same value wherever the
   original succeeds, and fails wherever the original fails and its failure is
   observable.
4. Remove a function from a comparison, or prune rows by a domain derived through it,
   only when the function cannot fail on the inputs that reach it. Otherwise keep the
   function: prune with a domain that also admits the inputs on which it fails, and keep
   the original comparison as a residual.
5. Do not duplicate or merge evaluations of a nondeterministic expression.
6. Do not move an expression into a `TRY` handler, which would suppress a failure, or
   out of one, which would add a failure.

## Where the engine applies the rules

[Function preimages](function-preimages.md) remove functions and casts from comparisons
and project domains through them. A provider reports the inputs on which its function
is defined, and the engine uses that set to apply rule 4. The legacy unwrap rules,
legacy domain extraction, and legacy dynamic-filter coercion, selected when function
preimages are disabled, decline coercions that can fail. Neither implementation drops the
input of a function when the input may fail, even when no value of the input could satisfy
the comparison: the input decides the comparison where it fails.

`CoercionFailures` records which implicit coercions cannot fail, and treats every other
coercion as fallible. Most implicit coercions widen their input, but `DATE` to
`TIMESTAMP`, `DATE` or `TIMESTAMP` to `TIMESTAMP WITH TIME ZONE`, decimal coercions that
lose integer digits at the maximum precision, string coercions to patterns, and map
coercions can fail. `IrExpressions.mayFail` consults it for implicit coercions.

The `allow_unsafe_pushdown` session property knowingly relaxes rule 2 in exchange for
pushdown: predicate pushdown moves potentially failing conjuncts below inner joins. It
also lets domain extraction prune through `CAST(varchar AS date)`, whose provider cannot
report defined inputs, so a malformed string may be pruned instead of raising an error.
It does not remove a function that may fail from an expression, and it does not affect
`TRY` or `TRY_CAST`.
