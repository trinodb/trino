# Function preimages

Trino rewrites comparisons over selected scalar functions into predicates over the
functions' inputs. For example, `year(order_date) = 2025` becomes a range over
`order_date`, and `CAST(small_value AS bigint) < 10` becomes a comparison directly
over `small_value`. The resulting predicates expose columns and simple ranges to
predicate inference, domain extraction, and connector pushdown, and they avoid
evaluating the function for every input row.

Scalar functions and coercions have an optional **domain preimage** contract. The
comparison rewrite uses exact results from that contract to move a comparison from a
function result to its distinguished input. Domain extraction and dynamic filtering
use the same contract and may additionally consume a conservative superset while
retaining the original predicate. When a consumer cannot obtain a result with the
exactness it requires, it leaves the expression unchanged.

The provider contract is defined in the developer documentation under
[Domain preimages](../src/main/sphinx/develop/functions.md#domain-preimages), and the
value-set, NaN, and connector rules in
[Value domains](../src/main/sphinx/develop/value-domains.md). This document describes
how the engine consumes that contract. Which failures a rewrite may drop is described
in [Evaluation semantics for optimizations](evaluation-semantics.md).

## Scope

The design covers scalar comparisons and null checks (`IS NULL`, `IS NOT NULL`) in
expression-bearing plan nodes. It supports ordinary equality and ordering comparisons,
`IDENTICAL`, `BETWEEN`, bounded `IN` lists, and their negations when a function supplies
the required metadata. It covers explicit casts, `TRY_CAST`, and implicit coercions
because they resolve to registered functions.

The design does not attempt algebraic inversion of arbitrary expressions. It does
not infer monotonicity from Java code, sample function results, or function names.
It does not cover structurally unrelated rules such as unwrapping row subscripts.

## Vocabulary

For a function `f` and a set of output values `Y`, the **preimage** of `Y` is the set
of inputs whose output belongs to `Y`:

```text
preimage(f, Y) = { x | f(x) is in Y }
```

The preimage is a set even when `f` has no inverse function. For example, the
preimage of `{2025}` through `year(date)` is the entire interval from the beginning
to the end of 2025. It may be a point, an interval, a union of ranges, all values, or
no values.

Preimages are represented as a `Domain`: a set of non-null values plus a separate
null allowance. Providers and consumers share this model with ordinary predicate
extraction and runtime filtering; there is no separate preimage representation.

A **result constraint** is a `Domain` of function results selected by a consumer.
For the true result of `f(x) < 10`, its non-null values are those below 10. For the
true result of `f(x) = 10`, they contain only 10. The domain's null allowance records
whether the null function result belongs to that set; it does not describe an
unknown Boolean result of the predicate.

**Truth domains** describe a predicate over a function result using two disjoint
result constraints: the values for which the predicate is true and the values for
which it is false. Values in neither domain produce unknown. An expression rewrite
needs both classifications, while a filtering consumer needs only the true domain
of the complete predicate.

The **projected argument** is the function argument exposed by the rewrite. Other
arguments are **parameters** and must be plan-time constants. In
`date_trunc('month', timestamp_value)`, `timestamp_value` is the projected argument
and `'month'` is a parameter.

A **projection provider** is the implementation registered with function metadata
that computes a preimage for a resolved function or coercion signature. An exact
projection equals the true preimage; a conservative projection is a superset, useful
only to consumers that preserve a residual check.

## Architecture

The function registry owns whether a function supports projection and how its
preimage is calculated. The optimizer owns comparison syntax, evaluation rules, and
generation of replacement expressions. Types own ordering, ranges, and native
representations. Providers return domains or typed constants, never planner
expressions, so they do not reimplement null handling, operand binding, or Boolean
expression construction.

## Function metadata contract

A function declares a projection through its `FunctionMetadata`, either with the
`@FunctionPreimage` annotation or programmatically through the metadata builder.
The metadata is the canonical contract. Casts use the same contract; the projection
is associated with the resolved coercion's function identity, so cast support does
not depend on recognizing an implementation class or treating every cast as safe.

The provider interface is `DomainPreimage`; its javadoc and the
[developer documentation](../src/main/sphinx/develop/functions.md#domain-preimages)
define the call context, `PreimageResult`, and the meaning of each exactness. In
summary:

- An `EXACT` result contains precisely the inputs whose result belongs to the result
  constraint, among inputs on which the original function succeeds.
- A `CONSERVATIVE` result is a proven superset of those inputs, never a subset.
- An empty result means unsupported; `Domain.none` means a proven empty preimage.

Consumers that replace expressions require `EXACT`. Domain extraction and dynamic
filtering accept `CONSERVATIVE`; extraction keeps the original predicate as a
residual, and dynamic filtering relies on the join to verify matches.

Each invocation projects one set; the consumer owns its meaning as a true or false
domain.

### Defined inputs

A comparison over a function decides a row by the function's result alone. When the
function fails on a row, nothing else settles the result, so the failure must be raised:
a rewrite that turns it into true or false produces a result that no evaluation of the
original query produces. For example, with `d` of type `decimal(5, 0)`, `CAST(d AS
decimal(5, 2)) = 1.00` fails for `d = 99999`. Rewriting it to `d = 1` would make that
row false and the query succeed.

A provider is free to include or exclude inputs on which the function fails, so its
answers alone cannot tell the engine where the function fails. A provider whose
function can fail therefore also reports the function's **defined inputs**: the exact
set of non-null inputs on which it succeeds, given the parameters. A function declared
`neverFails` is defined on every input without asking the provider. `FunctionPreimages`
binds a call only when its defined inputs are known, and then:

- limits exact answers to defined inputs, so that a failing input is neither a match
  nor a non-match;
- adds every input outside the defined inputs to conservative answers, so that domain
  extraction and dynamic filtering never prune a row on which the function fails;
- uses comparison identities and comparison constant mapping only when the function is
  defined on every input, because both remove the function.

The comparison rewrite declines a call whose function may fail. Domain extraction still
prunes through it with a conservative domain, keeping the original comparison as a
residual that raises the failure. For example, `CAST(date_column AS timestamp(0)) =
TIMESTAMP '2020-01-01 00:00:00'` extracts a domain containing `DATE '2020-01-01'` and
the dates beyond the range of `timestamp(0)`, and keeps the comparison.

The `allow_unsafe_pushdown` session property opts out of this protection. With it,
`FunctionPreimages` treats every function as defined on every input, so failures of a
projected function may be replaced with results in exchange for full pushdown. It also
enables providers that cannot report defined inputs. The property is hidden and
temporary. It can be removed once tables propagate the domain of the values they can
hold and the preimage framework can prove that a function does not fail on any of
them.

The defined inputs come from the arithmetic of the cast where it is known, for example
for decimal casts that increase the scale. Where the boundary depends on the session
time zone or on truncation at the minimum of a type, as for casts to a
`TIMESTAMP WITH TIME ZONE` with a precision of at most 3 and for `date_trunc`, the
provider finds it by evaluating the function on constants. `CoercionFailures` records
which implicit coercions can fail.

### Candidate inference and provider admission

Registration does not specify an argument position. After constant folding, the
consumer nominates the call's sole nonconstant SQL argument, which may be any
expression; the others must be non-null constants. Calls with multiple nonconstant
arguments or null parameters decline.

Every provider entry point admits or declines the nominated candidate before reading
parameters. For example, the date-truncation provider supports argument 1 of
`date_trunc('month', ts)` and declines argument 0 of `date_trunc(unit, constant_ts)`.

### Native comparison constant mapping

Array, row, and map comparisons can return unknown for non-null operands, so their
truth sets cannot in general be represented as domains. A provider can instead map
a comparison constant to an input constant such that every supported native
comparison against the mapped constant has the same result, including unknown, on
every successful original evaluation. The rewrite then keeps the native comparison
over the projected argument. For `IN`, every item must map. Mapping declines when
any nested value cannot round-trip exactly.

A provider can also declare that a validated call is a comparison identity: input
and result compare identically, so the call can be removed even when the other
comparison operand varies. `at_timezone` with a valid constant zone is an example.

### Eligibility requirements

For the bound call and accepted parameters, the provider must establish:

1. Rewriting a comparison through its truth domains requires argument and result
   types whose comparison truth sets can be represented as a `Domain`. Exact constant
   mapping covers native comparisons that return unknown for non-null values.
2. All arguments are non-nullable, so a null input always produces a null result.
   For a function with a nullable return, non-null inputs that evaluate to null
   belong to an exact preimage if and only if `resultDomain.isNullAllowed()` is
   true, and must be included in a conservative preimage when
   `resultDomain.isNullAllowed()` is true.
3. For every input on which the original expression succeeds, the replacement
   succeeds with the same result. A rewrite must never introduce a failure into a
   successful query, and must never replace a failure of the projected function with a
   result. Providers report defined inputs so that the engine can enforce the latter.
4. Every exact result is exact under Trino's comparison operators, including
   type-specific ordering and representation rules. Every conservative result is a
   proven superset under those same rules.
5. Projection depends on nothing beyond the values in the call context.

Known value-conversion failures while calculating boundaries make the provider
decline, leaving the original expression for runtime evaluation. Providers do not
reinterpret arbitrary exceptions as unsupported input; cancellation, resource
exhaustion, and internal errors propagate.

### `TRY_CAST` preimages

Inputs on which `CAST` fails evaluate to `NULL` under `TRY_CAST` rather than
throwing. `TryCastPreimage` handles `TRY_CAST` generically through
`CoercionPreimage`. For every `TRY_CAST`, `Domain.none` and `Domain.all` map
directly to `Domain.none` and `Domain.all` as exact. For other result domains:

- **Infallible casts:** When `CoercionPreimage.definedInputs()` is all values
  (for example, equal types, coercions declared `neverFails`, or structural
  `ARRAY`/`ROW` coercions whose nested coercions cannot fail), `TRY_CAST` has
  identical semantics to `CAST` and delegates `preimage` and `comparisonConstant`
  directly.
- **Fallible casts with known defined inputs:** When `CoercionPreimage.definedInputs()`
  is known (for example, narrowing integral casts, fallible integral-to-decimal
  casts, non-rounding decimal-to-decimal casts, `DATE -> TIMESTAMP`, short
  `TIMESTAMP WITH TIME ZONE` casts, and `varchar(0) -> date` whose defined set is
  empty), the engine limits the cast's preimage to those defined inputs.
  `TryCastPreimage` therefore takes the cast's preimage and, whenever
  `resultDomain.isNullAllowed()` is true, unions it with the complement of
  `definedInputs` (so exact casts yield exact preimages for comparisons as well
  as `IS NULL` and `IS NOT NULL`).
- **Other fallible casts (conservative non-null path):** When `definedInputs` is
  not representable (such as `varchar -> date`), `TryCastPreimage` declines exact
  rewrites and null-allowing constraints. For non-null result domains, failing
  inputs produce `NULL` and cannot match, so delegating conservatively to the
  underlying cast preimage remains a valid superset (and an empty conservative
  result proves `Domain.none` exact).

## SQL null and evaluation semantics

The comparison rewrite owns three-valued expression behavior. A single `Domain` can
identify inputs that make a condition true, but cannot distinguish false from unknown
among the others. For example, a null item in an `IN` list makes nonmatching non-null
inputs produce unknown, which a null allowance cannot represent. The rewrite
therefore projects both truth domains and produces an expression equivalent to:

```text
CASE
    WHEN belongs(input, trueDomain) THEN TRUE
    WHEN belongs(input, falseDomain) THEN FALSE
    ELSE NULL
END
```

where `belongs` is two-valued set membership honoring the domain's null allowance.
The rewrite emits a simpler form only when it is equivalent. It never treats the
complement of a true domain as the false domain without accounting for unknown
values.

Truth domains compose according to SQL's truth tables: `NOT` swaps them, `AND`
intersects true domains and unions false domains, and `OR` does the reverse.
`IS NULL` has true domain `Domain.onlyNull` and false domain `Domain.notNull`;
`IS NOT NULL` swaps them through `NOT`.
`BETWEEN` composes as `AND` and `IN` as `OR`, so `y BETWEEN NULL AND 6` is false for
values above 6 and unknown otherwise, and `y IN (1, 2, NULL)` is never false.

For example, in `date_trunc('month', ts) = TIMESTAMP '2025-03-01'` the true domain
`{2025-03-01 00:00:00}` maps to `[2025-03-01 00:00:00, 2025-04-01 00:00:00)` over `ts`.
For `date_trunc('month', ts) = TIMESTAMP '2025-03-15'` no input truncates to March 15,
so the preimage is empty and the rewrite yields a null-preserving false.

Input expressions can be nondeterministic or fail. The rewrite evaluates the
projected argument at most once, binding it when the replacement refers to it more
than once, and never moves evaluation into a branch that originally succeeded without
it. It removes the projected function only when the function is defined on every
input.

## Rule ownership and optimizer integration

The comparison rewrite runs wherever comparison unwrapping operates, after
expression canonicalization and constant folding expose parameters and comparison
constants. Its output is ordinary IR, so Boolean simplification, domain extraction,
predicate inference, and connector pushdown need no knowledge of projection
metadata. Nested eligible calls are projected one layer at a time, and each layer
must independently produce an exact preimage.

Compound Boolean predicates (`AND`, `OR`, and `NOT`) are attempted top-down before
descending into their children. Rewriting the enclosing compound expression lets
truth domains compose over a single function call (for example,
`NOT (TRY_CAST(x AS tinyint) = 5)` or
`TRY_CAST(x AS tinyint) > 1 AND TRY_CAST(x AS tinyint) < 5`) instead of leaving an
unrewritten outer negation or duplicating `CASE` guards around each child comparison.
If the compound attempt declines, the rule descends into children and avoids
re-running the failed compound attempt when children are unchanged. In filtering
contexts (`FilterNode` via `SimplifyFilterPredicate` and pushed-down predicates in
`PredicatePushDown`), `UNKNOWN` is equivalent to `FALSE`, so a top-level `CASE` or
`Let`-bound `CASE` conjunct produced for three-valued nullable-return semantics
simplifies to a direct range predicate over the input.

Metadata lookup uses resolved function identity, never a display or canonical name.
An unrelated function named `year`, including one provided by a connector, does not
acquire built-in semantics, and overloads of one name can make different eligibility
decisions. Connector-provided functions can declare a projection in the
`FunctionMetadata` their catalog returns. SQL language functions decline projection.

Within one unit of work, such as an optimizer pass or one dynamic-filter
translation, projection lookups, implementations, casts, and comparators are
resolved once per shape and reused.

## Function-registration validation

`FunctionMetadata` rejects a malformed declaration at registration:

- a projection may be attached only to a deterministic scalar function or cast;
- the signature must have a nonempty, fixed-arity argument list with non-nullable
  arguments (the return value may be nullable);
- a function can declare at most one projection.

Type agreement is validated on each call: the result constraint must use the bound
result type, and a provider result must use the projected argument's type and honor
null propagation for null inputs.

Providers are trusted semantic implementations, like cast and comparison operators:
an incorrect provider can produce wrong query results. A catalog cannot replace the
metadata of a different function identity.

## Relationship with domain translation

Domain extraction consumes a Boolean expression in a filtering context and returns a
tuple domain together with a remaining expression. It requests the true result
domain of the complete predicate, including negation, and accepts conservative
results. The remaining expression is `TRUE` only when every projection in a nested
chain is exact; otherwise the original predicate is retained. A conservative
preimage is never complemented, because the complement of a superset is a subset.

The comparison rewrite instead produces an equivalent expression usable in any plan
context, has no residual, and accepts only exact preimages. In a filter, its output
is then extracted as an ordinary range over the input.

| Concern | Comparison rewrite | Domain extraction |
|---|---|---|
| Input | Predicate over an eligible function or cast | Any filtering predicate |
| Output | Equivalent expression | Tuple domain plus residual expression |
| Exactness | Exact only | Exact, or conservative with residual |
| SQL null result | Preserved | Only true admits a row |

Domain extraction uses providers as the authority for cast extraction. The
`CAST(varchar AS char)` cases and `CAST(char AS varchar)` ordering under the standard
unpadded policy are conservative. The only exact `CAST(varchar AS char)` case is
equality to a value at least as long as a bounded varchar type.

`CAST(varchar AS date)` is conservative, and its provider cannot report defined inputs:
strings that are not dates make the cast fail, and any range of strings that excludes
the spellings of other dates also excludes such strings. It is therefore used only when
the session allows unsafe pushdown. The provider declines ranges unbounded on either
side, because string order does not follow year order across year lengths.

## Runtime domains and cast preimages

A dynamic filter collected in a join comparison type is translated to the probe
column's type through the preimage of the probe-side cast. Comparison semantics are
applied to the collected domain first, then a conservative cast preimage is
requested. Because the join verifies matches, a superset is sufficient, and a
declined projection performs no pruning. The superset includes the probe values on
which the cast fails, so that their failure is raised when the cast is evaluated.
With function preimages enabled, dynamic-filter planning admits a cast only when it
has a registered preimage. Runtime projection does not render expressions and remains
subject to dynamic filtering's existing size limits.

## Compatibility and observability

The boolean configuration option `optimizer.function-preimages-enabled`, default
`true`, and the session property `function_preimages_enabled`, which overrides it,
select between function preimages and the legacy implementations: the per-function
unwrap rules, the legacy domain extraction for casts, and the saturated-floor
dynamic-filter coercion. The legacy implementations are retained as an operational
fallback and for same-revision performance comparison. They follow the same rule for
failures: they do not remove, extract through, or project dynamic filters through an
implicit coercion that can fail, and there is no legacy rule for `date_trunc`, which
fails when truncation falls below the minimum of its type. Unlike function preimages,
they do not relax this under `allow_unsafe_pushdown`.

Only the selected implementation runs for a session; old and new comparison rules
never both act on one session, including predicate pushdown through projections. The
selector is an implementation choice, not a fallback after a provider declines.
Unsupported preimage cases keep their original expression or conservative residual
and do not fall through to legacy rewriting. Session properties that change function
or coercion semantics, such as the char/varchar coercion policy, remain inputs to
eligibility in either implementation.

A provider decline is normal and produces no warning. Connectors remain responsible
for matching remote comparison semantics or retaining the engine predicate, as
described in [Value domains](../src/main/sphinx/develop/value-domains.md).

## Limitations

The comparison rewrite declines a function that may fail, even when the inputs on
which it fails are few and far from ordinary values, such as dates beyond the range of
`TIMESTAMP` or the first unit above the minimum of a type for `date_trunc`. Such
comparisons keep the original comparison as a residual on every row. A future rewrite
could replace the function on its defined inputs and keep the original comparison only
for the inputs outside them.

The contract supports one projected argument with constant parameters. A function
such as addition with two varying operands needs a relational constraint, not a
one-dimensional domain, and is unsupported.

Domain-based rewrites require preimages representable as bounded-size value sets. A
preimage with many disconnected regions may be rejected to protect planning time and
plan size.
