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

ISO/IEC 9075-1, Subclause 6.3.3.3, makes the order of evaluation implementation-dependent
in general. A part of an expression or search condition is *inessential* when the result
of that expression or search condition does not depend on it. If evaluating an
inessential part would raise an exception, it is implementation-dependent whether the
exception is raised. For example, with `x = 0`:

| Expression | Is `10 / x` inessential? | Must its error be raised? |
|---|---|---|
| `10 / x + 1` | No | Yes |
| `x <> 0 AND 10 / x > 1` | Yes: `FALSE AND` anything is `FALSE` | No |
| `NULL AND 10 / x > 1` | No: the result is `NULL` or `FALSE` depending on it | Yes |
| `NULL + 10 / x` | Yes: the result is `NULL` regardless | No |

`AND` and `OR` therefore impose no order on their operands. Conditional constructs do.
`CASE` evaluates its `WHEN` conditions in order and only the selected result.
`COALESCE` evaluates an operand only if the previous ones are null, and `NULLIF`, `IF`,
`TRY`, and lambda bodies evaluate only what their semantics select. The standard relies
on this: `PERCENT_RANK` is defined with a `CASE` that avoids dividing by zero.

Clauses fix the rows on which expressions are evaluated. The select list sees only the
rows that `WHERE` keeps, a join condition is not evaluated for null-extended rows, and
an aggregate's arguments are evaluated only on the rows its `FILTER` admits. Evaluating
an expression on any other row is not an evaluation SQL performs, so its errors are
never allowed. Within those rows, SQL evaluates every expression: a derived table
evaluates its select list on every row of its source, even rows that an enclosing query
discards later.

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

The extension has a boundary. An evaluation is unobservable only if another evaluation
that actually takes place settles the result without it. A failing evaluation cannot
settle the result, so it cannot make itself unobservable. In

```sql
SELECT * FROM t WHERE 1 / x = 0
```

a rewrite could derive the values of `x` for which `1 / x = 0` holds and filter `t` to
them, treating `x = 0` as unconstrained because the division fails there. That rewrite
is invalid. For a row with `x = 0`, nothing other than the division decides whether the
row is part of the result, so the division by zero must be reported.

## Rules for rewrites

These rules follow from the contract above:

1. Skip an evaluation only when something else that is evaluated successfully settles
   the result regardless of its value.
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
preimages are disabled, decline coercions that can fail.

`CoercionFailures` records which implicit coercions can fail. Most widen their input
and cannot, but `DATE` to `TIMESTAMP`, `DATE` or `TIMESTAMP` to a `TIMESTAMP WITH TIME
ZONE` with a precision of at most 3, and map coercions can.

The `allow_unsafe_pushdown` session property knowingly relaxes these rules in exchange
for pushdown. Predicate pushdown then moves potentially failing conjuncts below inner
joins, violating rule 2, and function preimages treat every function as defined on every
input, violating rule 4.
