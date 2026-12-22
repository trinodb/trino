# Functions

## Plugin implementation

The function framework is used to implement SQL functions. Trino includes a
number of built-in functions. In order to implement new functions, you can
write a plugin that returns one or more functions from `getFunctions()`:

```java
public class ExampleFunctionsPlugin
        implements Plugin
{
    @Override
    public Set<Class<?>> getFunctions()
    {
        return ImmutableSet.<Class<?>>builder()
                .add(ExampleNullFunction.class)
                .add(IsNullFunction.class)
                .add(IsEqualOrNullFunction.class)
                .add(ExampleStringFunction.class)
                .add(ExampleAverageFunction.class)
                .build();
    }
}
```

Note that the `ImmutableSet` class is a utility class from Guava.
The `getFunctions()` method contains all of the classes for the functions
that we will implement below in this tutorial.

For a full example in the codebase, see the `trino-teradata-functions` module
for Teradata-compatible functions in the `plugin` directory of the Trino
source.

## Scalar function implementation

The function framework uses annotations to indicate relevant information
about functions, including name, description, return type and parameter
types. Below is a sample function which implements `is_null`:

```java
public class ExampleNullFunction
{
    @ScalarFunction("is_null", deterministic = true)
    @Description("Returns TRUE if the argument is NULL")
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isNull(
            @SqlNullable @SqlType(StandardTypes.VARCHAR) Slice string)
    {
        return (string == null);
    }
}
```

The function `is_null` takes a single `VARCHAR` argument and returns a
`BOOLEAN` indicating if the argument was `NULL`. Note that the argument to
the function is of type `Slice`. `VARCHAR` uses `Slice`, which is essentially
a wrapper around `byte[]`, rather than `String` for its native container type.

The `deterministic` argument indicates that a function has no side effects and,
for subsequent calls with the same argument(s), the function returns the exact
same value(s).

In Trino, deterministic functions don't rely on any changing external state
and don't modify any shared or observable state (mutable per-instance scratch
state is allowed as long as results depend only on the arguments). The
`deterministic` flag is optional and defaults to `true`.

For example, the function {func}`shuffle` is non-deterministic, since it uses random
values. On the other hand, {func}`now` is deterministic, because subsequent calls in a
single query return the same timestamp.

Any function with non-deterministic behavior is required to set `deterministic = false`
to avoid unexpected results.

- `@SqlType`:

  The `@SqlType` annotation is used to declare the return type and the argument
  types. Note that the return type and arguments of the Java code must match
  the native container types of the corresponding annotations.

- `@SqlNullable`:

  The `@SqlNullable` annotation indicates that the argument may be `NULL`. Without
  this annotation the framework assumes that all functions return `NULL` if
  any of their arguments are `NULL`. When working with a `Type` that has a
  primitive native container type, such as `BigintType`, use the object wrapper for the
  native container type when using `@SqlNullable`. The method must be annotated with
  `@SqlNullable` if it can return `NULL` when the arguments are non-null.

- `@Name`:

  The `@Name` annotation declares the SQL-visible parameter name for an
  argument. With a declared name the function is invocable using the
  named-argument form `f(name => value)` in addition to the positional form.
  Functions without `@Name` annotations on their parameters can only be called
  positionally. For example:

  ```java
  @ScalarFunction("clamp")
  @SqlType(StandardTypes.BIGINT)
  public static long clamp(
          @Name("value") @SqlType(StandardTypes.BIGINT) long value,
          @Name("lo") @SqlType(StandardTypes.BIGINT) long lo,
          @Name("hi") @SqlType(StandardTypes.BIGINT) long hi)
  {
      return Math.max(lo, Math.min(hi, value));
  }
  ```

  After registration the function is callable both ways:

  ```sql
  SELECT clamp(7, 0, 5);
  SELECT clamp(value => 7, hi => 5, lo => 0);
  ```

## Parametric scalar functions

Scalar functions that have type parameters have some additional complexity.
To make our previous example work with any type we need the following:

```java
@ScalarFunction(name = "is_null")
@Description("Returns TRUE if the argument is NULL")
public final class IsNullFunction
{
    @TypeParameter("T")
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isNullSlice(@SqlNullable @SqlType("T") Slice value)
    {
        return (value == null);
    }

    @TypeParameter("T")
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isNullLong(@SqlNullable @SqlType("T") Long value)
    {
        return (value == null);
    }

    @TypeParameter("T")
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isNullDouble(@SqlNullable @SqlType("T") Double value)
    {
        return (value == null);
    }

    // ...and so on for each native container type
}
```

- `@TypeParameter`:

  The `@TypeParameter` annotation is used to declare a type parameter which can
  be used in the argument types `@SqlType` annotation, or return type of the function.
  It can also be used to annotate a parameter of type `Type`. At runtime, the engine
  will bind the concrete type to this parameter. `@OperatorDependency` may be used
  to declare that an additional function for operating on the given type parameter is needed.
  For example, the following function will only bind to types which have an equals function
  defined:

```java
@ScalarFunction(name = "is_equal_or_null")
@Description("Returns TRUE if arguments are equal or both NULL")
public final class IsEqualOrNullFunction
{
    @TypeParameter("T")
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isEqualOrNullSlice(
            @OperatorDependency(
                    operator = OperatorType.EQUAL,
                    returnType = StandardTypes.BOOLEAN,
                    argumentTypes = {"T", "T"}) MethodHandle equals,
            @SqlNullable @SqlType("T") Slice value1,
            @SqlNullable @SqlType("T") Slice value2)
    {
        if (value1 == null && value2 == null) {
            return true;
        }
        if (value1 == null || value2 == null) {
            return false;
        }
        return (boolean) equals.invokeExact(value1, value2);
    }

    // ...and so on for each native container type
}
```

## Columnar scalar implementations

A scalar function can provide an optional implementation that evaluates a
whole column at once. Add one only when the function can operate directly on
the structure of its input blocks, such as projecting fields or rearranging
nested values, or when it avoids work the generated row loop does for each
value, such as allocating a slice for each result, copying each result to a
block builder, or copying values that the function returns unchanged. For
other value computation, the generated row loop is normally simpler and faster
than a handwritten column loop, so measure a columnar implementation against it
before adding one.

The engine uses the columnar implementation when the function call or `CAST`
is a top-level projection and every argument is a direct input column or a
constant. Constants are supplied as run-length encoded blocks. When these
conditions are not met, or when a specializer returns empty, the normal scalar
implementation is used.

The input blocks are not restricted to the positions being evaluated, so the
implementation can reuse their structure instead of copying the selected
values. A `SelectedPositions` parameter identifies the positions that must be
evaluated, either as a contiguous range or as a list of positions. The
implementation may read the other positions, but they must not raise failures
or affect the result. The result contains one position for each selected
position, in the order of the selected positions. An implementation that
computes its result over all input positions can select the result positions
with `SelectedPositions.select()`, which does not copy the values. The array of
a list of positions belongs to the engine and is only valid during the call, so
the result must not retain it, for example as the ids of a dictionary block.

Use `@ColumnarScalar` when applicability can be expressed by the
normal SQL signature and specialization annotations:

```java
@ScalarFunction("map_keys")
public final class MapKeys
{
    @TypeParameter("K")
    @TypeParameter("V")
    @SqlType("array(K)")
    public static Block getKeys(
            @TypeParameter("K") Type keyType,
            @SqlType("map(K,V)") SqlMap map)
    {
        return map.getRawKeyBlock().getRegion(map.getRawOffset(), map.getSize());
    }

    @ColumnarScalar
    @TypeParameter("K")
    @TypeParameter("V")
    @SqlType("array(K)")
    public static Block getKeysColumnar(
            SelectedPositions selectedPositions,
            @SqlType("map(K,V)") Block mapColumn)
    {
        // map_keys never fails, so it can project every position and select the result
        ColumnarMap map = ColumnarMap.toColumnarMap(mapColumn);
        return selectedPositions.select(map.toArrayBlock(map.getKeysBlock()));
    }
}
```

A directly annotated method must be `public static`, return `Block`, and have
the same SQL signature as the scalar function. Each SQL argument is declared
with `@SqlType` and represented by a `Block`, regardless of the type's normal
Java container. The method must receive `SelectedPositions`, which must
follow any other non-SQL parameters and precede the SQL arguments. A function
that never fails can evaluate every input position, but it must still return
only the selected positions. The method can also receive `ConnectorSession`
and the same injected type, literal, function, operator, and cast dependencies
supported by ordinary scalar implementations.

The columnar method owns the function's null and failure semantics. It cannot
use `@SqlNullable`, block-position annotations, scalar invocation conventions,
or function-valued SQL arguments. Zero-argument columnar methods are not
supported because no input column supplies the selected position count.

Use `@ColumnarScalarSpecializer` when applicability depends on the complete
bound signature and cannot be described cleanly with the normal specialization
annotations:

```java
@ColumnarScalarSpecializer
public static Optional<ColumnarScalarFunction> specializeColumnar(
        BoundSignature signature,
        FunctionDependencies dependencies)
{
    if (!isNestedType(signature.getReturnType())) {
        return Optional.empty();
    }
    return Optional.of((session, arguments, selectedPositions) ->
            selectNestedValues(arguments, selectedPositions));
}
```

The specializer method must be `public static` and have exactly the signature
shown above. The `SourcePage` channels of the returned implementation correspond
to SQL arguments in order, and the same rules for selected positions apply. The
implementation must not call `SourcePage.selectPositions()`.

In a function-set class, annotate a columnar method or specializer with the
same `@ScalarFunction` or `@ScalarOperator` annotation as the scalar overloads
to associate them. A function cannot mix direct columnar methods and a
columnar specializer for the same SQL signature.

Similarly, `@BlockPosition` overloads in a function-set class pair with their
matching plain scalar overload by function identity and specialized signature,
inheriting the plain overload's header attributes (`@Description`, aliases,
`hidden`, `deterministic`, `neverFails`, `@FunctionPreimage`, and
`@Deprecated`). Each `@BlockPosition` parameter must declare
`nativeContainerType` equal to the unwrapped Java container type of the plain
overload's parameter (for example, `long.class` for a `@SqlNullable Long`
parameter) and be followed by an `@BlockIndex int` parameter:

```java
@ScalarFunction("example")
@LiteralParameters("x")
@SqlType(StandardTypes.BIGINT)
public static long example(@SqlType("varchar(x)") Slice value)
{
    return value.length();
}

@ScalarFunction("example")
@LiteralParameters("x")
@SqlType(StandardTypes.BIGINT)
public static long example(
        @BlockPosition @SqlType(value = "varchar(x)", nativeContainerType = Slice.class) VariableWidthBlock block,
        @BlockIndex int position)
{
    return block.getSliceLength(position);
}
```

For generic `@TypeParameter` arguments, `@BlockPosition` parameters do not infer
the type parameter's Java specialization from `nativeContainerType`, so a
specialized overload requires a specialized return type, another plain `T`
argument, or an explicit `@TypeParameterSpecialization` to pair with the plain
overload.

## Partially evaluated scalar functions

A deterministic scalar function can optionally participate in partial evaluation
when one or more call arguments are constants. During expression optimization, a
function can reduce to an input argument (identity) or bind constant arguments
into a partially evaluated function with precomputed state and refined failure
semantics (allowing redundant `TRY(...)` wrappers to be removed). Both
interpreted and compiled execution use the precomputed state, and compiled
bytecode templates can be shared across different constant values. When a
function also provides a `@ColumnarScalar` implementation, top-level columnar
projections still use the columnar implementation (with bound constants
interleaved as constant columns), while nested expressions, filters, lambdas,
and interpreted evaluation use the partially evaluated scalar implementation.

The regular `@ScalarFunction` method(s) that handle dynamic arguments (the
*canonical implementation*) remain required. Add one or more nested
`public static` classes or records annotated with `@PartialEvaluation` whose
constructors receive constant SQL arguments via `@ConstantArgument(...)`
(zero-based index in the canonical signature) and whose methods implement the
remaining signature:

```java
@ScalarFunction("matches_pattern")
public final class MatchesPatternFunction
{
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean matches(
            @SqlType(StandardTypes.VARCHAR) Slice value,
            @SqlType(StandardTypes.VARCHAR) Slice pattern)
    {
        return compilePattern(pattern).matches(value);
    }

    @PartialEvaluation(neverFails = true)
    public record ConstantPattern(CompiledPattern pattern)
    {
        public ConstantPattern(@ConstantArgument(1) Slice pattern)
        {
            this(compilePattern(pattern));
        }

        @SqlType(StandardTypes.BOOLEAN)
        public boolean matches(@SqlType(StandardTypes.VARCHAR) Slice value)
        {
            return pattern.matches(value);
        }
    }
}
```

In a function-set class, annotate the nested `@PartialEvaluation` class or
record with the same `@ScalarFunction` or `@ScalarOperator` annotation as the
canonical overload.

By default, a `@PartialEvaluation` instance is stored in compiled class data and
reused across queries on a worker, so it must be immutable, thread-safe, and
free of adaptive or query-specific state. Set
`@PartialEvaluation(perInstance = true)` if the implementation holds mutable
per-instance state: Trino constructs a fresh instance per projection batch,
filter, or join filter, per accumulator in aggregate lambdas, and per call site
in interpreted evaluation (while planning builds and discards a validation
instance to validate the constants). Set `neverFails = true` when the partially
evaluated call cannot fail for any remaining input values once its constant
arguments have been validated.

To express algebraic reductions such as `date_add('day', 0, x) -> x`, add a
`public static` method annotated with `@PartialEvaluator` taking one or more
`@ConstantArgument` parameters (and optionally `BoundSignature`) and returning
`Optional<PartialEvaluationResult.Identity>` (`Optional.of(new PartialEvaluationResult.Identity(index))`
or `Optional.empty()`), either on the function definition class or inside a
nested `@PartialEvaluation` class. An `Identity` reduction must hold for all
values of the remaining arguments, including `NULL`.

```java
@PartialEvaluator
public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(
        @ConstantArgument(0) Slice unit,
        @ConstantArgument(1) long value)
{
    if (value == 0) {
        validateUnit(unit);
        return Optional.of(new PartialEvaluationResult.Identity(2));
    }
    return Optional.empty();
}
```

`PartialEvaluationResult` has two variants: `Identity(argumentIndex)` to replace
the call with an input argument, and
`PartiallyEvaluated(constantPositions, state, neverFails)` to bind constant
arguments with precomputed state and refined failure semantics (used by direct
`FunctionProvider` implementations; annotated functions express stateful partial
evaluation via nested `@PartialEvaluation` classes).

During expression optimization, Trino tries every matching `@PartialEvaluator`
method first, then matching `@PartialEvaluation` classes ordered by the largest
number of bound constants. If a `@PartialEvaluator` method or `@PartialEvaluation`
constructor throws an exception other than `FUNCTION_IMPLEMENTATION_ERROR` (or
an `Error`), Trino logs it at debug level and tries the remaining candidates
before falling back to the canonical implementation (so invalid constants fail
only when a row is evaluated); `FUNCTION_IMPLEMENTATION_ERROR` and `Error`
propagate immediately. Constructor dependencies must precede `@ConstantArgument`
parameters. A `@PartialEvaluation` constructor parameter for a nullable
canonical argument must use a boxed container type. On `@PartialEvaluator`,
annotate a parameter with `@SqlNullable` (with a boxed type) to receive `NULL`
constants; without `@SqlNullable`, a primitive parameter skips the evaluator
when that constant is `NULL`.

Direct implementations must override `FunctionProvider.supportsPartialEvaluation`
(which defaults to `false`) and `FunctionProvider.partiallyEvaluate`, and must
also override `FunctionProvider.getPartiallyEvaluatedScalarFunctionImplementation`
if `partiallyEvaluate` can return `PartialEvaluationResult.PartiallyEvaluated`,
using `PartialEvaluationContext` and `PartialEvaluationResult`.

## Another scalar function example

The `lowercaser` function takes a single `VARCHAR` argument and returns a
`VARCHAR`, which is the argument converted to lower case:

```java
public class ExampleStringFunction
{
    @ScalarFunction("lowercaser")
    @Description("Converts the string to alternating case")
    @SqlType(StandardTypes.VARCHAR)
    public static Slice lowercaser(@SqlType(StandardTypes.VARCHAR) Slice slice)
    {
        String argument = slice.toStringUtf8();
        return Slices.utf8Slice(argument.toLowerCase());
    }
}
```

Note that for most common string functions, including converting a string to
lower case, the Slice library also provides implementations that work directly
on the underlying `byte[]`, which have much better performance. This function
has no `@SqlNullable` annotations, meaning that if the argument is `NULL`,
the result will automatically be `NULL` (the function will not be called).

## Domain preimages

A scalar function can declare how a set of its results maps back to a set of its
inputs. The optimizer uses this *preimage* to expose columns and ranges to predicate
pushdown. For example, the preimage of `2025` through `year(date)` is the range from
the beginning of 2025 to the beginning of 2026.

Attach `@FunctionPreimage(Provider.class)` to the same
method or class as the scalar function declaration. Cast operators use the same
annotation. The provider implements `DomainPreimage` and has a public
no-argument constructor. Programmatic declarations use
`FunctionMetadata.Builder.domainProjection(new DomainProjection(provider))`.
The registry associates this metadata with the function identity, including its
aliases; unrelated functions with the same name do not acquire the projection.

The contract requires a deterministic scalar function of fixed arity, a
non-nullable return, and null-propagating arguments. The resolved signature must
preserve the result of every successful original evaluation. A rewrite may
eliminate an original failure, but must never introduce one. Projection does not
require a `neverFails` declaration. Known failures of planning-time boundary
conversions cause the provider to decline the rewrite. All arguments other than the projected argument must be
non-null constants. For such a call the function result is null if and only if the
projected argument is null. Unsupported signatures and parameters retain the
original expression.

Registration does not specify an argument position. After constant folding, the
consumer nominates the call's sole nonconstant SQL argument. It declines calls with
multiple nonconstant arguments or null parameters; all-constant calls use ordinary
constant folding. The candidate can be an arbitrary expression and retains the
usual single-evaluation guarantees.

Every provider entry point must validate `context.inputArgument()` before
reading constant parameters or computing results. For example, the date-truncation
provider accepts argument 1 and declines a varying unit at argument 0. Unsupported
candidates return an empty optional, or false from `isComparisonIdentity`. A provider
may support different argument positions depending on the bound call. The inferred
index belongs to the per-call context; no argument annotation is required.

The provider receives a `DomainPreimage.Context` describing the function call and a
`Domain` describing the requested result values. The context supplies the
session, concrete SQL argument and result types, fixed argument values, the
`inputArgument` index, and the required exactness. Its function helpers evaluate
the same function on constants, supply casts and result ordering, and check implicit
coercions. Only the selected input has no constant value. Providers are registered
against function metadata, so they do not need a separate function identifier. The provider returns an optional `PreimageResult`:

- `EXACT` means precisely the inputs whose function result belongs to the result
  domain, among inputs on which the original function succeeds.
- `CONSERVATIVE` means a proven superset of those inputs. Subsets are never valid.
- An empty optional means unsupported. `Domain.none(inputType)` means a proven
  empty preimage.

The returned domain must use the projected argument type. Null allowance describes
membership of the null value, independently of SQL's unknown Boolean result.
The shared [value-domain model](value-domains.md) represents NaN membership explicitly
for `REAL`, `DOUBLE`, and `NUMBER`; providers use the same `Domain` set operations
as predicate extraction and runtime filtering. Providers processing ordered ranges
must handle NaN separately through `FloatingPointValueSet`.
Providers are trusted semantic implementations; incorrect results can produce
incorrect query answers. They must not reinterpret arbitrary exceptions as
unsupported input.

Failing inputs do not constrain an exact projection. If independently projected
true and false domains overlap, expression rewriting declines the pair; domain
extraction can still consume a single projection. The large-`IN` shortcut also
declines projected NaN singletons, which SQL equality cannot match.

The dependency helper supplies a native comparator for non-null function results,
with unordered values sorted last. Providers use it when comparing constants and
calculating boundaries.

Providers return domains or typed constants, never planner expressions.

A provider returns `isComparisonIdentity(context) == true` only when a validated
call preserves comparisons with arbitrary expressions of the same type, so the call
can be removed even when neither comparison operand is constant.

For comparisons that can return null for non-null operands, a provider may implement
`comparisonConstant(context, constant)`. The mapped input constant must preserve
every supported native comparison operator, including unknown results, for every
successful original evaluation. This contract does not imply that domain extraction
can represent the comparison's truth sets.

## Aggregation function implementation

Aggregation functions use a similar framework to scalar functions, but are
a bit more complex.

- `AccumulatorState`:

  All aggregation functions accumulate input rows into a state object; this
  object must implement `AccumulatorState`. For simple aggregations, just
  extend `AccumulatorState` into a new interface with the getters and setters
  you want, and the framework will generate all the implementations and
  serializers for you. If you need a more complex state object, you will need
  to implement `AccumulatorStateFactory` and `AccumulatorStateSerializer`
  and provide these via the `AccumulatorStateMetadata` annotation.

The following code implements the aggregation function `avg_double` which computes the
average of a `DOUBLE` column:

```java
@AggregationFunction("avg_double")
public class AverageAggregation
{
    @InputFunction
    public static void input(
            LongAndDoubleState state,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        state.setLong(state.getLong() + 1);
        state.setDouble(state.getDouble() + value);
    }

    @CombineFunction
    public static void combine(
            LongAndDoubleState state,
            LongAndDoubleState otherState)
    {
        state.setLong(state.getLong() + otherState.getLong());
        state.setDouble(state.getDouble() + otherState.getDouble());
    }

    @OutputFunction(StandardTypes.DOUBLE)
    public static void output(LongAndDoubleState state, BlockBuilder out)
    {
        long count = state.getLong();
        if (count == 0) {
            out.appendNull();
        }
        else {
            double value = state.getDouble();
            DOUBLE.writeDouble(out, value / count);
        }
    }
}
```

The average has two parts: the sum of the `DOUBLE` in each row of the column
and the `LONG` count of the number of rows seen. `LongAndDoubleState` is an interface
which extends `AccumulatorState`:

```java
public interface LongAndDoubleState
        extends AccumulatorState
{
    long getLong();

    void setLong(long value);

    double getDouble();

    void setDouble(double value);
}
```

As stated above, for simple `AccumulatorState` objects, it is sufficient to
just define the interface with the getters and setters, and the framework
will generate the implementation for you.

An in-depth look at the various annotations relevant to writing an aggregation
function follows:

- `@InputFunction`:

  The `@InputFunction` annotation declares the function which accepts input
  rows and stores them in the `AccumulatorState`. Similar to scalar functions
  you must annotate the arguments with `@SqlType`.  Note that, unlike in the above
  scalar example where `Slice` is used to hold `VARCHAR`, the primitive
  `double` type is used for the argument to input. In this example, the input
  function simply keeps track of the running count of rows (via `setLong()`)
  and the running sum (via `setDouble()`).

- `@CombineFunction`:

  The `@CombineFunction` annotation declares the function used to combine two
  state objects. This function is used to merge all the partial aggregation states.
  It takes two state objects, and merges the results into the first one (in the
  above example, just by adding them together).

- `@OutputFunction`:

  The `@OutputFunction` is the last function called when computing an
  aggregation. It takes the final state object (the result of merging all
  partial states) and writes the result to a `BlockBuilder`.

- Where does serialization happen, and what is `GroupedAccumulatorState`?

  The `@InputFunction` is usually run on a different worker from the
  `@CombineFunction`, so the state objects are serialized and transported
  between these workers by the aggregation framework. `GroupedAccumulatorState`
  is used when performing a `GROUP BY` aggregation, and an implementation
  will be automatically generated for you, if you don't specify a
  `AccumulatorStateFactory`

## Deprecated function

The `@Deprecated` annotation has to be used on any function that should no longer be
used. The annotation causes Trino to generate a warning whenever SQL statements
use a deprecated function. When a function is deprecated, the `@Description`
needs to be replaced with a note about the deprecation and the replacement function:

```java
public class ExampleDeprecatedFunction
{
    @Deprecated
    @ScalarFunction("bad_function")
    @Description("(DEPRECATED) Use good_function() instead")
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean bad_function()
    {
        return false;
    }
}
```
