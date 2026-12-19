/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.sql.planner;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.metadata.FunctionPreimages;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.function.DomainPreimage;
import io.trino.spi.function.DomainPreimage.Context;
import io.trino.spi.function.DomainProjection;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.FunctionPreimage;
import io.trino.spi.function.PreimageFunctionDependencies;
import io.trino.spi.function.PreimageResult;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.Signature;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeId;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrExpressionEvaluator;
import io.trino.testing.services.junit.SequentialMethods;
import io.trino.type.CoercionFailures;
import io.trino.type.DateTimes;
import io.trino.type.JsonType;
import io.trino.type.SqlJsonPathType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SystemSessionProperties.ALLOW_UNSAFE_PUSHDOWN;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.scalar.TryCastFunction.TRY_CAST_FUNCTION_NAME;
import static io.trino.operator.scalar.TryFunction.TRY_FUNCTION_NAME;
import static io.trino.operator.scalar.json.JsonValueFunction.JSON_VALUE_FUNCTION_NAME;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.block.MapHashTables.HashBuildMode.DUPLICATE_NOT_CHECKED;
import static io.trino.spi.block.MapHashTables.HashBuildMode.STRICT_NOT_DISTINCT_FROM;
import static io.trino.spi.function.PreimageResult.Exactness.CONSERVATIVE;
import static io.trino.spi.function.PreimageResult.Exactness.EXACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.NULL_BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.IrExpressions.between;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.Logical.and;
import static io.trino.sql.ir.Logical.or;
import static io.trino.sql.planner.DomainTranslator.getExtractionResult;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.sql.planner.iterative.rule.UnwrapFunctionInComparison.unwrap;
import static io.trino.testing.TestingSession.testSession;
import static java.lang.Float.floatToRawIntBits;
import static java.util.Arrays.asList;
import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SequentialMethods
public class TestComparisonPreimages
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution(InternalFunctionBundle.builder().functions(TestFunctions.class).build());
    private static final Session SESSION = testSession();
    private static final Reference DATE_INPUT = new Reference(DATE, "value");
    private static final Reference SMALLINT_INPUT = new Reference(SMALLINT, "value");
    private static final Reference BIGINT_INPUT = new Reference(BIGINT, "value");
    private static final AtomicInteger EVALUATIONS = new AtomicInteger();
    private static final List<Long> DATES = List.of(
            (long) Integer.MIN_VALUE,
            (long) Integer.MIN_VALUE + 1,
            date("-0001-12-31"),
            date("0000-01-01"),
            date("0000-12-31"),
            date("0001-01-01"),
            date("1969-12-31"),
            date("1970-01-01"),
            date("2024-12-31"),
            date("2025-01-01"),
            date("2025-12-31"),
            date("2026-01-01"),
            (long) Integer.MAX_VALUE - 1,
            (long) Integer.MAX_VALUE);

    private final ComparisonPreimages preimages = new ComparisonPreimages(FUNCTIONS.getPlannerContext());
    private final FunctionPreimages functionPreimages = preimages.newFunctionPreimages();
    private final IrExpressionEvaluator evaluator = new IrExpressionEvaluator(FUNCTIONS.getPlannerContext());

    @Test
    void testMetadataRegistration()
    {
        Call year = year(DATE_INPUT);
        assertThat(year.function().neverFails()).isTrue();
        assertThat(FUNCTIONS.getMetadata().getDomainProjection(SESSION, year.function())).isPresent();
        assertThat(preimages.hasProjection(SESSION, functionPreimages, year)).isTrue();
        assertThat(preimages.hasProjection(SESSION, functionPreimages, new Cast(SMALLINT_INPUT, BIGINT))).isTrue();
    }

    @Test
    void testYearComparisons()
    {
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            for (long year : List.of(Long.MIN_VALUE, -6_000_000L, (long) LocalDate.ofEpochDay(Integer.MIN_VALUE).getYear(), -1L, 0L, 1L, 1970L, 2025L, (long) LocalDate.ofEpochDay(Integer.MAX_VALUE).getYear(), 6_000_000L, Long.MAX_VALUE)) {
                Expression original = compare(operator, year(DATE_INPUT), new Constant(BIGINT, year));
                assertEquivalent(original, DATES);
                assertEquivalent(compare(operator.flip(), new Constant(BIGINT, year), year(DATE_INPUT)), DATES);
            }
            assertEquivalent(compare(operator, year(DATE_INPUT), new Constant(BIGINT, null)), DATES);
        }
        var result = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, compare(EQUAL, year(DATE_INPUT), new Constant(BIGINT, 2025L)));
        assertThat(result.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(Map.of(
                Symbol.from(DATE_INPUT), Domain.create(ValueSet.ofRanges(Range.range(DATE, date("2025-01-01"), true, date("2026-01-01"), false)), false))));
        assertThat(result.remainingExpression()).isEqualTo(TRUE);
    }

    @Test
    void testIsNullOverPreimageFunctions()
    {
        assertEquivalent(new IsNull(year(DATE_INPUT)), DATES);
        assertEquivalent(negate(new IsNull(year(DATE_INPUT))), DATES);
        assertEquivalent(new IsNull(new Cast(SMALLINT_INPUT, BIGINT)), List.of(-1L, 0L, 1L));
        assertEquivalent(negate(new IsNull(new Cast(SMALLINT_INPUT, BIGINT))), List.of(-1L, 0L, 1L));

        assertExactExtraction(new IsNull(year(DATE_INPUT)), DATE_INPUT, Domain.onlyNull(DATE));
        assertExactExtraction(negate(new IsNull(year(DATE_INPUT))), DATE_INPUT, Domain.notNull(DATE));

        // Non-orderable return type (HyperLogLog -> AllOrNoneValueSet) works in IS NULL and AND/OR without throwing
        Call hllCall = call("preimage_hll", BIGINT_INPUT);
        assertEquivalent(new IsNull(hllCall), List.of(-1L, 0L, 1L));
        assertEquivalent(negate(new IsNull(hllCall)), List.of(-1L, 0L, 1L));
        assertEquivalent(or(new IsNull(hllCall), new IsNull(hllCall)), List.of(-1L, 0L, 1L));
        assertEquivalent(and(new IsNull(hllCall), negate(new IsNull(hllCall))), List.of(-1L, 0L, 1L));
        Expression hllOrFlag = or(new IsNull(hllCall), new Reference(BOOLEAN, "flag"));
        assertThat(preimages.rewrite(SESSION, functionPreimages, hllOrFlag, emptySymbolAllocator())).isEmpty();
        assertThat(rewrite(hllOrFlag)).isEqualTo(or(new IsNull(BIGINT_INPUT), new Reference(BOOLEAN, "flag")));
    }

    @Test
    void testSkipsErrorCatchingLambdaBodies()
    {
        Expression bareIsNull = new IsNull(year(DATE_INPUT));
        assertThat(rewrite(bareIsNull)).isEqualTo(new IsNull(DATE_INPUT));

        Expression bareComparison = compare(EQUAL, year(DATE_INPUT), new Constant(BIGINT, 2025L));
        assertThat(rewrite(bareComparison)).isNotEqualTo(bareComparison);

        Symbol captured = new Symbol(DATE, "captured");
        Bind isNullBind = new Bind(
                List.of(DATE_INPUT),
                new Lambda(List.of(captured), new IsNull(year(captured.toSymbolReference()))));
        Call tryIsNull = new Call(
                FUNCTIONS.resolveFunction(TRY_FUNCTION_NAME, fromTypes(new FunctionType(List.of(), BOOLEAN))),
                List.of(isNullBind));
        assertThat(unwrap(FUNCTIONS.getPlannerContext(), preimages, functionPreimages, SESSION, emptySymbolAllocator(), tryIsNull)).isEqualTo(tryIsNull);

        Bind comparisonBind = new Bind(
                List.of(DATE_INPUT),
                new Lambda(List.of(captured), compare(EQUAL, year(captured.toSymbolReference()), new Constant(BIGINT, 2025L))));
        Call tryComparison = new Call(
                FUNCTIONS.resolveFunction(TRY_FUNCTION_NAME, fromTypes(new FunctionType(List.of(), BOOLEAN))),
                List.of(comparisonBind));
        assertThat(unwrap(FUNCTIONS.getPlannerContext(), preimages, functionPreimages, SESSION, emptySymbolAllocator(), tryComparison)).isEqualTo(tryComparison);

        // Bind values are evaluated outside $try and can still be rewritten
        Symbol capturedBoolean = new Symbol(BOOLEAN, "captured_flag");
        Bind outerBind = new Bind(
                List.of(new IsNull(year(DATE_INPUT))),
                new Lambda(List.of(capturedBoolean), capturedBoolean.toSymbolReference()));
        Call tryOuter = new Call(
                FUNCTIONS.resolveFunction(TRY_FUNCTION_NAME, fromTypes(new FunctionType(List.of(), BOOLEAN))),
                List.of(outerBind));
        assertThat(rewrite(tryOuter)).isEqualTo(new Call(
                tryOuter.function(),
                List.of(new Bind(List.of(new IsNull(DATE_INPUT)), outerBind.function()))));

        // JSON_VALUE evaluates DEFAULT ... ON EMPTY inside a lambda whose failures cascade to ON ERROR
        Type parametersRowType = RowType.anonymous(List.of(BOOLEAN));
        Type jsonPathType = FUNCTIONS.getPlannerContext().getTypeManager().getType(TypeId.of(SqlJsonPathType.NAME));
        FunctionType booleanLambda = new FunctionType(List.of(), BOOLEAN);
        ResolvedFunction jsonValueFunction = FUNCTIONS.resolveFunction(
                JSON_VALUE_FUNCTION_NAME,
                fromTypes(JsonType.JSON, jsonPathType, parametersRowType, BOOLEAN, TINYINT, booleanLambda, TINYINT, booleanLambda));
        Expression emptyDefault = new Bind(
                List.of(DATE_INPUT, new IsNull(year(DATE_INPUT))),
                new Lambda(List.of(captured, capturedBoolean), compare(EQUAL, year(captured.toSymbolReference()), new Constant(BIGINT, 2025L))));
        Expression errorDefault = new Lambda(List.of(), new IsNull(year(DATE_INPUT)));
        Call jsonValueCall = new Call(
                jsonValueFunction,
                List.of(
                        new Constant(JsonType.JSON, null),
                        new Constant(jsonPathType, null),
                        new Constant(parametersRowType, null),
                        new Constant(BOOLEAN, null),
                        new Constant(TINYINT, 2L),
                        emptyDefault,
                        new Constant(TINYINT, 0L),
                        errorDefault));
        Call rewrittenJsonValue = (Call) unwrap(FUNCTIONS.getPlannerContext(), preimages, functionPreimages, SESSION, emptySymbolAllocator(), jsonValueCall);
        assertThat(rewrittenJsonValue.arguments().get(5)).isEqualTo(new Bind(
                List.of(DATE_INPUT, new IsNull(DATE_INPUT)),
                ((Bind) emptyDefault).function()));
        assertThat(rewrittenJsonValue.arguments().get(7)).isEqualTo(new Lambda(List.of(), new IsNull(DATE_INPUT)));
    }

    @Test
    void testUnwrapComposesCompoundPredicatesTopDown()
    {
        Expression inWithNull = new In(year(DATE_INPUT), List.of(new Constant(BIGINT, 2025L), new Constant(BIGINT, null)));
        Expression expectedRange = and(
                compare(GREATER_THAN_OR_EQUAL, DATE_INPUT, new Constant(DATE, date("2025-01-01"))),
                compare(LESS_THAN, DATE_INPUT, new Constant(DATE, date("2026-01-01"))));

        // Top-down NOT composes truth domains directly instead of wrapping an inner CASE in NOT(...)
        assertThat(rewrite(negate(inWithNull)))
                .isEqualTo(ifExpression(and(negate(new IsNull(DATE_INPUT)), expectedRange), FALSE, NULL_BOOLEAN));

        // Top-down AND composes truth domains into one range instead of (CASE ...) AND (...)
        assertThat(rewrite(and(inWithNull, compare(EQUAL, year(DATE_INPUT), new Constant(BIGINT, 2025L)))))
                .isEqualTo(expectedRange);
    }

    @Test
    void testWideningIntegralComparisons()
    {
        List<Type> types = List.of(TINYINT, SMALLINT, INTEGER, BIGINT);
        for (int source = 0; source < types.size() - 1; source++) {
            Type sourceType = types.get(source);
            Type.Range bounds = sourceType.getRange().orElseThrow();
            long min = (long) bounds.getMin();
            long max = (long) bounds.getMax();
            List<Long> inputs = List.of(min, min + 1, -1L, 0L, 1L, max - 1, max);
            for (int target = source + 1; target < types.size(); target++) {
                Type targetType = types.get(target);
                for (ComparisonOperator operator : ComparisonOperator.values()) {
                    for (long value : List.of(min - 1, min, min + 1, -1L, 0L, 1L, max - 1, max, max + 1)) {
                        assertEquivalent(compare(operator, new Cast(new Reference(sourceType, "value"), targetType), new Constant(targetType, value)), inputs);
                    }
                    assertEquivalent(compare(operator, new Cast(new Reference(sourceType, "value"), targetType), new Constant(targetType, null)), inputs);
                }
            }
        }
    }

    @Test
    void testTinyintExhaustive()
    {
        List<Long> values = LongStream.rangeClosed(Byte.MIN_VALUE, Byte.MAX_VALUE).boxed().toList();
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            assertEquivalent(compare(operator, new Cast(new Reference(TINYINT, "value"), BIGINT), new Constant(BIGINT, 7L)), values);
        }
    }

    @Test
    void testInAndNotIn()
    {
        for (List<Expression> items : List.of(
                List.<Expression>of(new Constant(BIGINT, 2025L)),
                List.<Expression>of(new Constant(BIGINT, 2025L), new Constant(BIGINT, 2026L)),
                List.<Expression>of(new Constant(BIGINT, 2025L), new Constant(BIGINT, null)),
                List.<Expression>of(new Constant(BIGINT, null)))) {
            Expression predicate = new In(year(DATE_INPUT), items);
            assertEquivalent(predicate, DATES);
            assertEquivalent(negate(predicate), DATES);
        }
        Expression nullBearing = new In(year(DATE_INPUT), List.of(new Constant(BIGINT, 2025L), new Constant(BIGINT, null)));
        var extracted = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, negate(nullBearing));
        assertThat(extracted.tupleDomain().isNone()).isTrue();
        assertThat(extracted.remainingExpression()).isEqualTo(TRUE);
    }

    @Test
    void testBetweenAndNotBetween()
    {
        for (Constant low : List.of(new Constant(BIGINT, 2025L), new Constant(BIGINT, null))) {
            for (Constant high : List.of(new Constant(BIGINT, 2025L), new Constant(BIGINT, null))) {
                Expression predicate = between(FUNCTIONS.getMetadata(), getCharVarcharCoercion(SESSION), emptySymbolAllocator(), year(DATE_INPUT), low, high);
                assertEquivalent(predicate, DATES);
                assertEquivalent(negate(predicate), DATES);
            }
        }
    }

    @Test
    void testNontrivialInputIsEvaluatedOnce()
    {
        Expression counter = call("preimage_counter_date");
        Expression original = new In(year(counter), List.of(new Constant(BIGINT, 2025L), new Constant(BIGINT, 2026L), new Constant(BIGINT, null)));
        Expression rewritten = rewrite(original);
        assertThat(rewritten).isInstanceOf(Let.class);
        EVALUATIONS.set(0);
        assertThat(evaluator.evaluate(rewritten, SESSION, Map.of("value", 0L))).isEqualTo(true);
        assertThat(EVALUATIONS.get()).isEqualTo(1);

        Expression range = between(FUNCTIONS.getMetadata(), getCharVarcharCoercion(SESSION), emptySymbolAllocator(), year(counter), new Constant(BIGINT, 2025L), new Constant(BIGINT, 2025L));
        Expression rewrittenRange = rewrite(range);
        EVALUATIONS.set(0);
        assertThat(evaluator.evaluate(rewrittenRange, SESSION, Map.of("value", 0L))).isEqualTo(true);
        assertThat(EVALUATIONS.get()).isEqualTo(1);
    }

    @Test
    void testRewriteMayEliminateFailure()
    {
        Expression input = call("preimage_fail_date", DATE_INPUT);
        Expression unknown = new In(year(input), List.of(new Constant(BIGINT, null)));
        assertThat(preimages.rewrite(SESSION, functionPreimages, unknown, emptySymbolAllocator())).contains(new Constant(BOOLEAN, null));
        Expression rewritten = rewrite(compare(EQUAL, year(input), new Constant(BIGINT, Long.MAX_VALUE)));
        assertThatThrownBy(() -> evaluator.evaluate(rewritten, SESSION, Map.of("value", 0L)))
                .isInstanceOf(TrinoException.class)
                .hasMessage("expected failure");
    }

    @Test
    void testConservativeProjection()
    {
        Expression predicate = compare(EQUAL, call("preimage_conservative", BIGINT_INPUT), new Constant(BIGINT, 1L));
        assertThat(preimages.rewrite(SESSION, functionPreimages, predicate, emptySymbolAllocator())).isEmpty();
        var extracted = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, predicate);
        assertThat(extracted.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(Map.of(Symbol.from(BIGINT_INPUT), Domain.multipleValues(BIGINT, List.of(1L, 7L)))));
        assertThat(extracted.remainingExpression()).isEqualTo(predicate);
        assertThat(getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, negate(predicate)).remainingExpression()).isEqualTo(negate(predicate));

        Expression nested = compare(EQUAL, call("preimage_conservative", new Cast(SMALLINT_INPUT, BIGINT)), new Constant(BIGINT, 1L));
        var nestedExtraction = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, nested);
        assertThat(nestedExtraction.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(Map.of(Symbol.from(SMALLINT_INPUT), Domain.multipleValues(SMALLINT, List.of(1L, 7L)))));
        assertThat(nestedExtraction.remainingExpression()).isEqualTo(nested);
    }

    @Test
    void testExactNaNDomainExtraction()
    {
        Reference input = new Reference(DOUBLE, "value");
        Expression function = call("preimage_nan_to_one", input);
        Expression predicate = new In(function, List.of(new Constant(DOUBLE, 1.0), new Constant(DOUBLE, 3.0)));
        Domain expected = Domain.multipleValues(DOUBLE, List.of(Double.NaN, 3.0));
        var extraction = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, predicate);
        assertThat(extraction.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(Map.of(Symbol.from(input), expected)));
        assertThat(extraction.remainingExpression()).isEqualTo(TRUE);
        extraction = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, negate(predicate));
        assertThat(extraction.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(Map.of(Symbol.from(input), Domain.create(expected.getValues().complement(), false))));
        assertThat(extraction.remainingExpression()).isEqualTo(TRUE);

        Reference realInput = new Reference(REAL, "value");
        Expression cast = new Cast(realInput, DOUBLE);
        extraction = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, compare(NOT_EQUAL, cast, new Constant(DOUBLE, 1.0)));
        assertThat(extraction.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(Map.of(Symbol.from(realInput), Domain.create(ValueSet.of(REAL, (long) floatToRawIntBits(1.0f)).complement(), false))));
        assertThat(extraction.remainingExpression()).isEqualTo(TRUE);
        extraction = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, compare(IDENTICAL, cast, new Constant(DOUBLE, Double.NaN)));
        assertThat(extraction.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(Map.of(Symbol.from(realInput), Domain.singleValue(REAL, (long) floatToRawIntBits(Float.NaN)))));
        assertThat(extraction.remainingExpression()).isEqualTo(TRUE);
    }

    @Test
    void testNestedExactProjection()
    {
        Expression predicate = compare(EQUAL, call("preimage_identity", new Cast(SMALLINT_INPUT, BIGINT)), new Constant(BIGINT, 1L));
        Expression first = rewrite(predicate);
        Expression second = rewrite(first);
        assertThat(second).isEqualTo(compare(EQUAL, SMALLINT_INPUT, new Constant(SMALLINT, 1L)));
        var extracted = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, predicate);
        assertThat(extracted.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(Map.of(Symbol.from(SMALLINT_INPUT), Domain.singleValue(SMALLINT, 1L))));
        assertThat(extracted.remainingExpression()).isEqualTo(TRUE);
    }

    @Test
    void testNullableInputComparisonsAreUnsupported()
    {
        Reference input = new Reference(RowType.anonymous(List.of(BIGINT)), "value");
        Call function = call("preimage_row", input);
        assertThat(FUNCTIONS.getMetadata().getDomainProjection(SESSION, function.function())).isPresent();
        assertThat(preimages.hasProjection(SESSION, functionPreimages, function)).isFalse();
        assertThat(preimages.rewrite(SESSION, functionPreimages, compare(EQUAL, function, new Constant(BIGINT, 1L)), emptySymbolAllocator())).isEmpty();
    }

    @Test
    void testParametersAndFunctionIdentity()
    {
        assertEquivalent(compare(EQUAL, call("preimage_parameter", BIGINT_INPUT, new Constant(BIGINT, 42L)), new Constant(BIGINT, 1L)), List.of(0L, 1L, 2L));
        for (Expression parameter : List.of(new Constant(BIGINT, 41L), new Constant(BIGINT, null), BIGINT_INPUT)) {
            Expression predicate = compare(EQUAL, call("preimage_parameter", BIGINT_INPUT, parameter), new Constant(BIGINT, 1L));
            assertThat(preimages.rewrite(SESSION, functionPreimages, predicate, emptySymbolAllocator())).isEmpty();
        }
        assertThat(preimages.hasProjection(SESSION, functionPreimages, call("preimage_identity_alias", BIGINT_INPUT))).isTrue();
        assertThat(preimages.hasProjection(SESSION, functionPreimages, call("year", BIGINT_INPUT))).isFalse();
        Expression unrelated = compare(EQUAL, call("year", BIGINT_INPUT), new Constant(BIGINT, 1L));
        assertThat(preimages.rewrite(SESSION, functionPreimages, unrelated, emptySymbolAllocator())).isEmpty();
    }

    @Test
    void testProviderAdmitsInferredArgument()
    {
        // Both arguments have the same type, but this provider only projects the first.
        Expression unsupported = compare(EQUAL, call("preimage_parameter", new Constant(BIGINT, 1L), BIGINT_INPUT), new Constant(BIGINT, 1L));
        assertThat(preimages.rewrite(SESSION, functionPreimages, unsupported, emptySymbolAllocator())).isEmpty();
        assertThat(preimages.extract(SESSION, functionPreimages, unsupported, false)).isEmpty();
        assertThat(preimages.extract(SESSION, functionPreimages, unsupported, true)).isEmpty();
        var extracted = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, unsupported);
        assertThat(extracted.tupleDomain()).isEqualTo(TupleDomain.all());
        assertThat(extracted.remainingExpression()).isEqualTo(unsupported);
        // Fold parameter expressions before deciding which argument is nonconstant.
        Expression parameter = call("bitwise_xor", new Constant(BIGINT, 40L), new Constant(BIGINT, 2L));
        assertEquivalent(compare(EQUAL, call("preimage_parameter", BIGINT_INPUT, parameter), new Constant(BIGINT, 1L)), List.of(0L, 1L, 2L));
    }

    @Test
    void testProviderCanAdmitEitherArgument()
    {
        for (Call function : List.of(
                call("preimage_xor", BIGINT_INPUT, new Constant(BIGINT, 0L)),
                call("preimage_xor", new Constant(BIGINT, 0L), BIGINT_INPUT))) {
            for (ComparisonOperator operator : ComparisonOperator.values()) {
                assertEquivalent(compare(operator, function, new Constant(BIGINT, 1L)), List.of(Long.MIN_VALUE, -1L, 0L, 1L, 2L, Long.MAX_VALUE));
            }
            Expression predicate = compare(EQUAL, function, new Constant(BIGINT, 1L));
            var extracted = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, predicate);
            assertThat(extracted.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(Map.of(Symbol.from(BIGINT_INPUT), Domain.singleValue(BIGINT, 1L))));
            assertThat(extracted.remainingExpression()).isEqualTo(TRUE);
        }
        for (Call function : List.of(
                call("preimage_xor", BIGINT_INPUT, BIGINT_INPUT),
                call("preimage_xor", BIGINT_INPUT, new Constant(BIGINT, null)),
                call("preimage_xor", new Constant(BIGINT, 0L), new Constant(BIGINT, 1L)))) {
            assertThat(preimages.hasProjection(SESSION, functionPreimages, function)).isFalse();
        }
        assertThat(rewrite(call("preimage_xor", new Constant(BIGINT, 0L), new Constant(BIGINT, 1L)))).isEqualTo(new Constant(BIGINT, 1L));
    }

    @Test
    void testTemporalProvidersDeclineParameterCandidate()
    {
        Constant date = new Constant(DATE, date("2025-01-01"));
        Reference parameter = new Reference(VarcharType.VARCHAR, "value");
        Expression truncated = compare(EQUAL, call("date_trunc", parameter, date), date);
        var zonedType = TimestampWithTimeZoneType.createTimestampWithTimeZoneType(3);
        Constant timestamp = new Constant(zonedType, DateTimes.parseTimestampWithTimeZone(3, "2025-01-01 00:00:00.000 UTC"));
        Expression atTimeZone = compare(EQUAL, call("at_timezone", timestamp, parameter), timestamp);
        for (Expression predicate : List.of(truncated, atTimeZone)) {
            assertThat(preimages.rewrite(SESSION, functionPreimages, predicate, emptySymbolAllocator())).isEmpty();
            assertThat(preimages.extract(SESSION, functionPreimages, predicate, false)).isEmpty();
            assertThat(preimages.extract(SESSION, functionPreimages, predicate, true)).isEmpty();
        }
        assertThat(evaluator.evaluate(truncated, SESSION, Map.of("value", utf8Slice("month")))).isEqualTo(true);
        assertThat(evaluator.evaluate(atTimeZone, SESSION, Map.of("value", utf8Slice("UTC")))).isEqualTo(true);
    }

    @Test
    void testInferredNontrivialInputIsEvaluatedOnce()
    {
        Expression year = call("year", call("preimage_counter_date"));
        Expression rewritten = rewrite(compare(EQUAL, year, new Constant(BIGINT, 2025L)));
        EVALUATIONS.set(0);
        assertThat(evaluator.evaluate(rewritten, SESSION, singletonMap("value", null))).isEqualTo(true);
        assertThat(EVALUATIONS.get()).isEqualTo(1);
    }

    @Test
    void testExpansionLimit()
    {
        List<Expression> items = LongStream.range(2000, 2011).mapToObj(value -> (Expression) new Constant(BIGINT, value)).toList();
        Expression predicate = new In(year(DATE_INPUT), items);
        assertThat(preimages.rewrite(SESSION, functionPreimages, predicate, emptySymbolAllocator())).isEmpty();
        var extracted = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, predicate);
        assertThat(extracted.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(Map.of(Symbol.from(DATE_INPUT), Domain.create(ValueSet.ofRanges(Range.range(DATE, date("2000-01-01"), true, date("2011-01-01"), false)), false))));
        assertThat(extracted.remainingExpression()).isEqualTo(TRUE);
    }

    @Test
    void testProviderResultsAreValidated()
    {
        Call identity = call("preimage_identity", BIGINT_INPUT);
        Context context = new Context(SESSION.toConnectorSession(), identity.function().signature(), 0, List.of(Optional.empty()), EXACT, new PreimageFunctionDependencies()
        {
            @Override
            public Object invoke(List<Object> arguments)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public Optional<Function<Object, Object>> coercion(Type source, Type target)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public Optional<CoercionPreimage> coercionPreimage(Type source, Type target)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public Comparator<Object> resultComparator()
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean canCoerce(Type source, Type target)
            {
                throw new UnsupportedOperationException();
            }
        });
        assertThat(new DomainProjection((_, _) -> Optional.empty()).preimage(context, Domain.none(BIGINT))).isEmpty();
        assertThat(new DomainProjection(new IdentityPreimage()).preimage(context, Domain.none(BIGINT)))
                .contains(new PreimageResult(Domain.none(BIGINT), EXACT));
        assertThatThrownBy(() -> new DomainProjection((_, _) -> Optional.of(new PreimageResult(Domain.none(DATE), EXACT)))
                .preimage(context, Domain.none(BIGINT))).hasMessageContaining("preimage type");
        assertThatThrownBy(() -> new DomainProjection((_, _) -> Optional.of(new PreimageResult(Domain.all(BIGINT), EXACT)))
                .preimage(context, Domain.notNull(BIGINT))).hasMessageContaining("must agree on whether null is allowed");
        assertThatThrownBy(() -> new DomainProjection((_, _) -> Optional.of(new PreimageResult(Domain.none(BIGINT), CONSERVATIVE)))
                .preimage(context, Domain.onlyNull(BIGINT))).hasMessageContaining("excludes a matching null");
        assertThatThrownBy(() -> new DomainProjection(new DomainPreimage()
        {
            @Override
            public Optional<PreimageResult> preimage(Context requestContext, Domain resultDomain)
            {
                return Optional.empty();
            }

            @Override
            public Optional<ValueSet> definedInputs(Context requestContext)
            {
                return Optional.of(ValueSet.all(DATE));
            }
        }).definedInputs(context)).hasMessageContaining("defined inputs must match");

        Call parameterCall = call("preimage_parameter", BIGINT_INPUT, new Constant(BIGINT, 42L));
        assertThatThrownBy(() -> new Context(
                SESSION.toConnectorSession(),
                parameterCall.function().signature(),
                0,
                List.of(Optional.empty(), Optional.of(NullableValue.asNull(BIGINT))),
                EXACT,
                context.functions())).hasMessageContaining("non-null constants");
    }

    @Test
    void testNullableReturnFunction()
    {
        List<Long> inputs = List.of(-5L, -1L, 0L, 1L, 2L, 5L);
        Call function = call("preimage_positive_or_null", BIGINT_INPUT);
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            for (Long constant : new Long[] {-1L, 0L, 1L, 2L, 5L, null}) {
                Expression predicate = compare(operator, function, new Constant(BIGINT, constant));
                assertEquivalent(predicate, inputs);
                assertEquivalent(negate(predicate), inputs);
            }
        }
        assertEquivalent(new IsNull(function), inputs);
        assertEquivalent(negate(new IsNull(function)), inputs);
        assertEquivalent(new In(function, List.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 5L))), inputs);
        assertEquivalent(new In(function, List.of(new Constant(BIGINT, 1L), new Constant(BIGINT, null))), inputs);
        assertEquivalent(negate(new In(function, List.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 5L)))), inputs);

        assertExactExtraction(new IsNull(function), BIGINT_INPUT, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 0L)), true));
        assertExactExtraction(negate(new IsNull(function)), BIGINT_INPUT, Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 0L)), false));
    }

    @Test
    void testNullableReturnInvocation()
    {
        var positiveBound = functionPreimages.bind(SESSION, call("preimage_positive_or_null", BIGINT_INPUT).function(), 0, List.of(Optional.empty()), EXACT).orElseThrow();
        assertThat(positiveBound.context().functions().invoke(List.of(5L))).isEqualTo(5L);
        assertThat(positiveBound.context().functions().invoke(List.of(-1L))).isNull();
    }

    @Test
    void testTryCastIntegralNarrowing()
    {
        List<Type> types = List.of(TINYINT, SMALLINT, INTEGER, BIGINT);
        for (int sourceIndex = 1; sourceIndex < types.size(); sourceIndex++) {
            Type sourceType = types.get(sourceIndex);
            Type.Range sourceBounds = sourceType.getRange().orElseThrow();
            long sourceMin = (long) sourceBounds.getMin();
            long sourceMax = (long) sourceBounds.getMax();
            for (int targetIndex = 0; targetIndex < sourceIndex; targetIndex++) {
                Type targetType = types.get(targetIndex);
                Type.Range targetBounds = targetType.getRange().orElseThrow();
                long targetMin = (long) targetBounds.getMin();
                long targetMax = (long) targetBounds.getMax();
                List<Long> inputs = List.of(sourceMin, targetMin - 1, targetMin, targetMin + 1, -5L, -1L, 0L, 1L, 5L, 10L, targetMax - 1, targetMax, targetMax + 1, sourceMax);
                Reference input = new Reference(sourceType, "value");
                Call tryCast = tryCast(input, targetType);
                for (ComparisonOperator operator : ComparisonOperator.values()) {
                    for (Long value : new Long[] {targetMin, targetMin + 1, 0L, 5L, targetMax - 1, targetMax, null}) {
                        Expression predicate = compare(operator, tryCast, new Constant(targetType, value));
                        assertEquivalent(predicate, inputs);
                        assertEquivalent(negate(predicate), inputs);
                    }
                }
                assertEquivalent(new IsNull(tryCast), inputs);
                assertEquivalent(negate(new IsNull(tryCast)), inputs);
                assertEquivalent(new In(tryCast, List.of(new Constant(targetType, targetMin), new Constant(targetType, 5L))), inputs);
                assertEquivalent(new In(tryCast, List.of(new Constant(targetType, 5L), new Constant(targetType, null))), inputs);
                assertEquivalent(negate(new In(tryCast, List.of(new Constant(targetType, 5L), new Constant(targetType, 10L)))), inputs);
                assertEquivalent(between(FUNCTIONS.getMetadata(), getCharVarcharCoercion(SESSION), emptySymbolAllocator(), tryCast, new Constant(targetType, -5L), new Constant(targetType, 5L)), inputs);
            }
        }

        Call tryCastTinyint = tryCast(BIGINT_INPUT, TINYINT);
        assertExactExtraction(compare(EQUAL, tryCastTinyint, new Constant(TINYINT, 5L)), BIGINT_INPUT, Domain.singleValue(BIGINT, 5L));
        assertExactExtraction(
                negate(compare(EQUAL, tryCastTinyint, new Constant(TINYINT, 5L))),
                BIGINT_INPUT,
                Domain.create(ValueSet.ofRanges(Range.range(BIGINT, -128L, true, 5L, false), Range.range(BIGINT, 5L, false, 127L, true)), false));
        assertExactExtraction(
                new IsNull(tryCastTinyint),
                BIGINT_INPUT,
                Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, -128L), Range.greaterThan(BIGINT, 127L)), true));
        assertExactExtraction(
                negate(new IsNull(tryCastTinyint)),
                BIGINT_INPUT,
                Domain.create(ValueSet.ofRanges(Range.range(BIGINT, -128L, true, 127L, true)), false));
    }

    @Test
    void testTryCastIntegralAndDecimalToDecimal()
    {
        // BIGINT -> DECIMAL(5, 2): succeeding inputs are [-999, 999]
        DecimalType decimal52 = DecimalType.createDecimalType(5, 2);
        Call bigintToDecimal = tryCast(BIGINT_INPUT, decimal52);
        List<Long> bigintInputs = List.of(Long.MIN_VALUE, -1000L, -999L, -13L, -12L, -1L, 0L, 1L, 12L, 13L, 999L, 1000L, Long.MAX_VALUE);
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            for (Long value : new Long[] {-99999L, -99900L, -1250L, -1200L, 0L, 1200L, 1250L, 99900L, 99999L, null}) {
                Expression predicate = compare(operator, bigintToDecimal, new Constant(decimal52, value));
                assertEquivalent(predicate, bigintInputs);
                assertEquivalent(negate(predicate), bigintInputs);
            }
        }
        assertEquivalent(new IsNull(bigintToDecimal), bigintInputs);
        assertEquivalent(negate(new IsNull(bigintToDecimal)), bigintInputs);

        // INTEGER -> DECIMAL(2, 2): only 0 succeeds
        DecimalType decimal22 = DecimalType.createDecimalType(2, 2);
        Reference integerInput = new Reference(INTEGER, "value");
        Call integerToDecimal22 = tryCast(integerInput, decimal22);
        List<Long> integerInputs = List.of((long) Integer.MIN_VALUE, -1L, 0L, 1L, (long) Integer.MAX_VALUE);
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            for (Long value : new Long[] {-50L, 0L, 50L, null}) {
                Expression predicate = compare(operator, integerToDecimal22, new Constant(decimal22, value));
                assertEquivalent(predicate, integerInputs);
                assertEquivalent(negate(predicate), integerInputs);
            }
        }
        assertEquivalent(new IsNull(integerToDecimal22), integerInputs);
        assertEquivalent(negate(new IsNull(integerToDecimal22)), integerInputs);

        // DECIMAL(6, 1) -> DECIMAL(5, 2): succeeding inputs are [-999.9, 999.9], tested against
        // comparison constants including 999.99 and -999.95 outside the range of succeeding values
        DecimalType sourceDecimal = DecimalType.createDecimalType(6, 1);
        Reference sourceDecimalInput = new Reference(sourceDecimal, "value");
        Call decimal61To52 = tryCast(sourceDecimalInput, decimal52);
        List<Long> sourceDecimalInputs = List.of(-999999L, -10000L, -9999L, -9998L, -124L, -123L, 0L, 123L, 124L, 9998L, 9999L, 10000L, 999999L);
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            for (Long value : new Long[] {-99999L, -99995L, -99990L, -1235L, -1230L, 0L, 1230L, 1235L, 99990L, 99995L, 99999L, null}) {
                Expression predicate = compare(operator, decimal61To52, new Constant(decimal52, value));
                assertEquivalent(predicate, sourceDecimalInputs);
                assertEquivalent(negate(predicate), sourceDecimalInputs);
            }
        }
        assertEquivalent(new IsNull(decimal61To52), sourceDecimalInputs);
        assertEquivalent(negate(new IsNull(decimal61To52)), sourceDecimalInputs);

        // Long decimal narrowing: DECIMAL(22, 2) -> DECIMAL(20, 2)
        DecimalType sourceLongDecimal = DecimalType.createDecimalType(22, 2);
        DecimalType targetLongDecimal = DecimalType.createDecimalType(20, 2);
        Reference sourceLongDecimalInput = new Reference(sourceLongDecimal, "value");
        Call longDecimalNarrow = tryCast(sourceLongDecimalInput, targetLongDecimal);
        List<Int128> longDecimalInputs = List.of(
                Int128.valueOf("-100000000000000000000"),
                Int128.valueOf("-99999999999999999999"),
                Int128.valueOf(-100L),
                Int128.ZERO,
                Int128.valueOf(100L),
                Int128.valueOf("99999999999999999999"),
                Int128.valueOf("100000000000000000000"));
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            for (Int128 constant : new Int128[] {Int128.valueOf("-99999999999999999999"), Int128.ZERO, Int128.valueOf(100L), Int128.valueOf("99999999999999999999"), null}) {
                Expression predicate = compare(operator, longDecimalNarrow, new Constant(targetLongDecimal, constant));
                assertEquivalent(predicate, longDecimalInputs);
                assertEquivalent(negate(predicate), longDecimalInputs);
            }
        }
        assertEquivalent(new IsNull(longDecimalNarrow), longDecimalInputs);
        assertEquivalent(negate(new IsNull(longDecimalNarrow)), longDecimalInputs);

        // Scale-reducing DECIMAL(6, 2) -> DECIMAL(5, 1) rounds and declines EXACT for all comparison operators and IS NULL
        DecimalType decimal62 = DecimalType.createDecimalType(6, 2);
        DecimalType decimal51 = DecimalType.createDecimalType(5, 1);
        Call roundingCast = tryCast(new Reference(decimal62, "value"), decimal51);
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            assertThat(preimages.rewrite(SESSION, functionPreimages, compare(operator, roundingCast, new Constant(decimal51, 10L)), emptySymbolAllocator())).isEmpty();
        }
        assertThat(preimages.rewrite(SESSION, functionPreimages, new IsNull(roundingCast), emptySymbolAllocator())).isEmpty();
    }

    @Test
    void testTryCastStructural()
    {
        // Infallible ARRAY(INTEGER) -> ARRAY(BIGINT) delegates comparisonConstant
        ArrayType intArray = new ArrayType(INTEGER);
        ArrayType bigintArray = new ArrayType(BIGINT);
        Reference arrayInput = new Reference(intArray, "value");
        assertEquivalent(
                compare(EQUAL, tryCast(arrayInput, bigintArray), new Constant(bigintArray, array(BIGINT, 1L, null))),
                List.of(array(INTEGER, 1L, null), array(INTEGER, 1L, 2L), array(INTEGER, 2L, null)));

        // Fallible ARRAY(BIGINT) -> ARRAY(TINYINT) declines comparisonConstant
        ArrayType tinyintArray = new ArrayType(TINYINT);
        Reference bigintArrayInput = new Reference(bigintArray, "value");
        assertThat(preimages.rewrite(SESSION, functionPreimages, compare(EQUAL, tryCast(bigintArrayInput, tinyintArray), new Constant(tinyintArray, array(TINYINT, 1L))), emptySymbolAllocator())).isEmpty();

        // Infallible ROW(INTEGER, SMALLINT) -> ROW(BIGINT, INTEGER) delegates comparisonConstant; fallible ROW declines
        RowType narrowRow = RowType.anonymous(List.of(INTEGER, SMALLINT));
        RowType wideRow = RowType.anonymous(List.of(BIGINT, INTEGER));
        Reference narrowRowInput = new Reference(narrowRow, "value");
        assertEquivalent(
                compare(EQUAL, tryCast(narrowRowInput, wideRow), new Constant(wideRow, row(wideRow, 1L, 2L))),
                List.of(row(narrowRow, 1L, 2L), row(narrowRow, 1L, null), row(narrowRow, 2L, 2L)));
        Reference wideRowInput = new Reference(wideRow, "value");
        assertThat(preimages.rewrite(SESSION, functionPreimages, compare(EQUAL, tryCast(wideRowInput, narrowRow), new Constant(narrowRow, row(narrowRow, 1L, 2L))), emptySymbolAllocator())).isEmpty();

        // MAP -> MAP casts are fallible even with identical key types because duplicate keys fail on rebuild
        var typeOperators = FUNCTIONS.getPlannerContext().getTypeOperators();
        MapType intToIntMap = new MapType(INTEGER, INTEGER, typeOperators);
        MapType intToBigintMap = new MapType(INTEGER, BIGINT, typeOperators);
        MapType bigintToBigintMap = new MapType(BIGINT, BIGINT, typeOperators);
        Reference mapInput = new Reference(intToIntMap, "value");
        SqlMap intToBigintTwoKeys = new SqlMap(intToBigintMap, STRICT_NOT_DISTINCT_FROM, array(INTEGER, 1L, 2L), array(BIGINT, 10L, 20L));
        SqlMap duplicateKeyMap = new SqlMap(intToIntMap, DUPLICATE_NOT_CHECKED, array(INTEGER, 1L, 1L), array(INTEGER, 10L, 10L));
        Expression sameKeyMapEqual = compare(EQUAL, tryCast(mapInput, intToBigintMap), new Constant(intToBigintMap, intToBigintTwoKeys));
        assertThat(preimages.rewrite(SESSION, functionPreimages, sameKeyMapEqual, emptySymbolAllocator())).isEmpty();
        assertThat(evaluator.evaluate(sameKeyMapEqual, SESSION, Map.of("value", duplicateKeyMap))).isNull();

        SqlMap bigintToBigintValue = new SqlMap(bigintToBigintMap, STRICT_NOT_DISTINCT_FROM, array(BIGINT, 1L), array(BIGINT, 2L));
        assertThat(preimages.rewrite(SESSION, functionPreimages, compare(EQUAL, tryCast(mapInput, bigintToBigintMap), new Constant(bigintToBigintMap, bigintToBigintValue)), emptySymbolAllocator())).isEmpty();

        // Implicitly coercible ARRAY/ROW containing a fallible MAP element must also decline TRY_CAST delegation
        ArrayType arrayOfIntMap = new ArrayType(intToIntMap);
        ArrayType arrayOfBigintMap = new ArrayType(intToBigintMap);
        Reference arrayOfMapInput = new Reference(arrayOfIntMap, "value");
        Block arrayOfBigintMapValue = array(intToBigintMap, intToBigintTwoKeys);
        assertThat(preimages.rewrite(SESSION, functionPreimages, compare(EQUAL, tryCast(arrayOfMapInput, arrayOfBigintMap), new Constant(arrayOfBigintMap, arrayOfBigintMapValue)), emptySymbolAllocator())).isEmpty();

        RowType rowOfIntMap = RowType.anonymous(List.of(intToIntMap));
        RowType rowOfBigintMap = RowType.anonymous(List.of(intToBigintMap));
        Reference rowOfMapInput = new Reference(rowOfIntMap, "value");
        assertThat(preimages.rewrite(SESSION, functionPreimages, compare(EQUAL, tryCast(rowOfMapInput, rowOfBigintMap), new Constant(rowOfBigintMap, row(rowOfBigintMap, intToBigintTwoKeys))), emptySymbolAllocator())).isEmpty();
    }

    @Test
    void testTryCastInfallibleAndConservative()
    {
        // Infallible widening TRY_CAST delegates directly
        assertEquivalent(compare(EQUAL, tryCast(SMALLINT_INPUT, BIGINT), new Constant(BIGINT, 7L)), List.of(-1L, 0L, 7L, 100L));

        // Fallible VARCHAR -> DATE: EXACT rewrite declines, CONSERVATIVE extraction succeeds with residual
        Reference varcharInput = new Reference(VarcharType.VARCHAR, "value");
        Call tryCastDate = tryCast(varcharInput, DATE);
        Expression equalDate = compare(EQUAL, tryCastDate, new Constant(DATE, date("2025-03-15")));
        assertThat(preimages.rewrite(SESSION, functionPreimages, equalDate, emptySymbolAllocator())).isEmpty();
        var extracted = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, equalDate);
        Domain extractedDomain = extracted.tupleDomain().getDomains().orElseThrow().get(Symbol.from(varcharInput));
        assertThat(extractedDomain.isAll()).isFalse();
        assertThat(extractedDomain.includesNullableValue(utf8Slice("2025-03-15"))).isTrue();
        assertThat(extractedDomain.includesNullableValue(utf8Slice("2024-03-15"))).isFalse();
        assertThat(extracted.remainingExpression()).isEqualTo(equalDate);

        // Nested year(TRY_CAST(varchar AS date)) = 2025 extracts a conservative varchar range
        Expression yearOfTryCast = compare(EQUAL, year(tryCastDate), new Constant(BIGINT, 2025L));
        var yearExtracted = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, yearOfTryCast);
        Domain yearDomain = yearExtracted.tupleDomain().getDomains().orElseThrow().get(Symbol.from(varcharInput));
        assertThat(yearDomain.isAll()).isFalse();
        assertThat(yearDomain.includesNullableValue(utf8Slice("2025-06-01"))).isTrue();
        assertThat(yearDomain.includesNullableValue(utf8Slice("2024-06-01"))).isFalse();
        assertThat(yearExtracted.remainingExpression()).isEqualTo(yearOfTryCast);

        // TRY_CAST(varchar AS date) IS NULL must not extract onlyNull because invalid strings also produce NULL
        Expression isNullDate = new IsNull(tryCastDate);
        assertThat(preimages.rewrite(SESSION, functionPreimages, isNullDate, emptySymbolAllocator())).isEmpty();
        var isNullExtracted = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, isNullDate);
        assertThat(isNullExtracted.tupleDomain()).isEqualTo(TupleDomain.all());
        assertThat(isNullExtracted.remainingExpression()).isEqualTo(isNullDate);

        // varchar(0) -> DATE: '' always fails, so the succeeding set is known to be empty: = date is unsatisfiable (EXACT none), and IS NULL is always true
        Reference varchar0Input = new Reference(VarcharType.createVarcharType(0), "value");
        Call tryCastVarchar0 = tryCast(varchar0Input, DATE);
        var varchar0Equal = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, compare(EQUAL, tryCastVarchar0, new Constant(DATE, date("2025-03-15"))));
        assertThat(varchar0Equal.tupleDomain()).isEqualTo(TupleDomain.none());
        assertThat(varchar0Equal.remainingExpression()).isEqualTo(TRUE);
        var varchar0IsNull = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, new IsNull(tryCastVarchar0));
        assertThat(varchar0IsNull.tupleDomain()).isEqualTo(TupleDomain.all());
        assertThat(varchar0IsNull.remainingExpression()).isEqualTo(TRUE);
        assertEquivalent(new IsNull(tryCastVarchar0), List.of(utf8Slice("")));
        assertEquivalent(negate(new IsNull(tryCastVarchar0)), List.of(utf8Slice("")));

        // Cast definedInputs reports the exact non-null domain where the cast succeeds
        assertThat(functionPreimages.bindCast(SESSION, BIGINT, TINYINT, EXACT).orElseThrow().definedInputs())
                .isEqualTo(ValueSet.ofRanges(Range.range(BIGINT, -128L, true, 127L, true)));
        assertThat(functionPreimages.bindCast(SESSION, BIGINT, DecimalType.createDecimalType(5, 2), EXACT).orElseThrow().definedInputs())
                .isEqualTo(ValueSet.ofRanges(Range.range(BIGINT, -999L, true, 999L, true)));
        assertThat(functionPreimages.bindCast(SESSION, VarcharType.createVarcharType(0), DATE, EXACT).orElseThrow().definedInputs())
                .isEqualTo(ValueSet.none(VarcharType.createVarcharType(0)));
        assertThat(functionPreimages.bindCast(SESSION, VarcharType.VARCHAR, DATE, EXACT))
                .isEmpty();

        // allow_unsafe_pushdown must not treat fallible casts as infallible under TRY_CAST,
        // because TRY_CAST returns NULL on failing inputs rather than throwing
        Session unsafePushdown = Session.builder(SESSION)
                .setSystemProperty(ALLOW_UNSAFE_PUSHDOWN, "true")
                .build();
        Expression tryCastBigintToTinyint = tryCast(BIGINT_INPUT, TINYINT);
        var unsafeIsNull = getExtractionResult(FUNCTIONS.getPlannerContext(), unsafePushdown, new IsNull(tryCastBigintToTinyint));
        assertThat(unsafeIsNull.remainingExpression()).isEqualTo(TRUE);
        assertThat(unsafeIsNull.tupleDomain().getDomains().orElseThrow().get(Symbol.from(BIGINT_INPUT)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, -128L), Range.greaterThan(BIGINT, 127L)), true));
    }

    @Test
    void testInvalidRegistration()
    {
        DomainProjection projection = new DomainProjection(new IdentityPreimage());
        assertThatThrownBy(() -> builder().nondeterministic().domainProjection(projection).build()).hasMessageContaining("deterministic scalar");
        assertThatThrownBy(() -> FunctionMetadata.scalarBuilder("test_preimage").signature(Signature.builder().returnType(BIGINT).build()).description("").domainProjection(projection).build())
                .hasMessageContaining("nonempty fixed-arity signature");
        assertThatThrownBy(() -> builder().argumentNullability(true).domainProjection(projection).build())
                .hasMessageContaining("non-nullable arguments");
        assertThatThrownBy(() -> builder().domainProjection(projection).domainProjection(projection)).hasMessageContaining("already declared");
        assertThat(builder().domainProjection(projection).build().getDomainProjection()).contains(projection);
        assertThat(builder().nullable().domainProjection(projection).build().getDomainProjection()).contains(projection);
    }

    private static FunctionMetadata.Builder builder()
    {
        return FunctionMetadata.scalarBuilder("test_preimage").signature(Signature.builder().returnType(BIGINT).argumentType(BIGINT).build()).description("").neverFails();
    }

    @Test
    void testTimestampPrecisionCast()
    {
        TimestampType source = TimestampType.createTimestampType(0);
        TimestampType target = TimestampType.createTimestampType(3);
        Reference input = new Reference(source, "value");
        List<Long> values = List.of(-2_000_000L, -1_000_000L, 0L, 1_000_000L, 2_000_000L);
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            for (long value : List.of(-1_500_000L, -1_000L, 0L, 1_000L, 500_000L, 1_000_000L)) {
                Expression original = compare(operator, new Cast(input, target), new Constant(target, value));
                // assertEquivalent also accepts an unchanged expression, so check that the cast is removed
                assertThat(rewrite(original)).isNotEqualTo(original);
                assertEquivalent(original, values);
            }
        }
    }

    /// A function that fails on some inputs is not removed. Domain extraction keeps the comparison and
    /// admits every input that matches or on which the function fails, because its failure must be raised.
    private void assertPrunedWithResidual(Expression original, Reference input, List<?> inputs)
    {
        assertThat(unwrap(FUNCTIONS.getPlannerContext(), SESSION, emptySymbolAllocator(), original)).isEqualTo(original);
        var extracted = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, original);
        assertThat(extracted.remainingExpression()).isEqualTo(original);
        for (Object value : inputs) {
            boolean admitted = extracted.tupleDomain().getDomains()
                    .map(domains -> !domains.containsKey(Symbol.from(input)) || domains.get(Symbol.from(input)).includesNullableValue(value))
                    .orElse(false);
            Object result;
            try {
                result = evaluator.evaluate(original, SESSION, Map.of("value", value));
            }
            catch (RuntimeException e) {
                assertThat(admitted).describedAs("%s fails for %s", original, value).isTrue();
                continue;
            }
            if (Boolean.TRUE.equals(result)) {
                assertThat(admitted).describedAs("%s matches %s", original, value).isTrue();
            }
        }
    }

    private void assertEquivalent(Expression original, List<?> inputs)
    {
        Expression rewritten = rewrite(original);
        Expression different = negate(compare(IDENTICAL, original, rewritten));
        for (Object input : inputs) {
            assertThat(evaluator.evaluate(different, SESSION, Map.of("value", input)))
                    .describedAs("%s versus %s for %s", original, rewritten, input)
                    .isEqualTo(false);
        }
        assertThat(evaluator.evaluate(different, SESSION, singletonMap("value", null)))
                .describedAs("%s versus %s for null", original, rewritten)
                .isEqualTo(false);
    }

    @Test
    void testNumberNaNPreimages()
    {
        Reference input = new Reference(NUMBER, "value");
        Expression function = call("preimage_number", input);
        Object nan = FloatingPointValueSet.nanValue(NUMBER);
        List<Object> values = List.of(
                TrinoNumber.from(BigDecimal.ZERO),
                TrinoNumber.from(BigDecimal.ONE),
                TrinoNumber.from(BigDecimal.ONE.negate()),
                TrinoNumber.from(new TrinoNumber.Infinity(true)),
                TrinoNumber.from(new TrinoNumber.Infinity(false)),
                nan);
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            for (Object constant : List.of(nan, TrinoNumber.from(BigDecimal.ZERO))) {
                assertEquivalent(compare(operator, function, new Constant(NUMBER, constant)), values);
            }
        }
        Expression identical = compare(IDENTICAL, function, new Constant(NUMBER, nan));
        var distinct = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, negate(identical));
        assertThat(distinct.remainingExpression()).isEqualTo(TRUE);
        assertThat(distinct.tupleDomain().getDomains().orElseThrow().get(Symbol.from(input)).includesNullableValue(nan)).isFalse();
        assertThat(distinct.tupleDomain().getDomains().orElseThrow().get(Symbol.from(input)).includesNullableValue(null)).isTrue();
        var nanOnly = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, identical);
        assertThat(nanOnly.remainingExpression()).isEqualTo(TRUE);
        assertThat(nanOnly.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(Map.of(Symbol.from(input), Domain.singleValue(NUMBER, nan))));
    }

    @Test
    void testFoldedComparisonConstant()
    {
        Expression constant = call("bitwise_xor", new Constant(BIGINT, 3L), new Constant(BIGINT, 2L));
        Expression operand = call("preimage_identity", BIGINT_INPUT);
        for (Expression original : List.of(compare(EQUAL, operand, constant), compare(EQUAL, constant, operand))) {
            assertEquivalent(original, List.of(0L, 1L, 2L));
        }
    }

    @Test
    void testLargeInTruthDomains()
    {
        for (boolean withNull : List.of(false, true)) {
            List<Expression> values = new ArrayList<>();
            for (long value = 0; value < 100; value++) {
                values.add(new Constant(BIGINT, value / 2));
            }
            if (withNull) {
                values.add(new Constant(BIGINT, null));
            }
            Expression original = new In(call("preimage_identity", BIGINT_INPUT), values);
            assertThat(preimages.rewrite(SESSION, functionPreimages, original, emptySymbolAllocator())).hasValueSatisfying(rewritten -> {
                assertThat(rewritten).isInstanceOf(In.class);
                assertThat(((In) rewritten).valueList()).hasSizeLessThanOrEqualTo(values.size());
            });
            assertEquivalent(original, List.of(-1L, 0L, 25L, 49L, 50L));
            assertEquivalent(negate(original), List.of(-1L, 0L, 25L, 49L, 50L));
            assertThat(preimages.rewrite(SESSION, functionPreimages, new In(call("preimage_nonnegative", BIGINT_INPUT), values), emptySymbolAllocator())).isEmpty();
        }
    }

    @Test
    void testDateTruncExtremeBoundaries()
    {
        for (String unit : List.of("day", "week", "month", "quarter", "year")) {
            Expression function = call("date_trunc", new Constant(VarcharType.VARCHAR, utf8Slice(unit)), DATE_INPUT);
            for (long boundary : List.of((long) Integer.MIN_VALUE, (long) Integer.MIN_VALUE + 7, (long) Integer.MAX_VALUE - 7, (long) Integer.MAX_VALUE)) {
                for (ComparisonOperator operator : ComparisonOperator.values()) {
                    Expression predicate = compare(operator, function, new Constant(DATE, boundary));
                    Expression rewritten = unwrap(FUNCTIONS.getPlannerContext(), SESSION, emptySymbolAllocator(), predicate);
                    for (long input : List.of(0L, (long) Integer.MIN_VALUE + 366, (long) Integer.MAX_VALUE - 366)) {
                        assertThat(evaluator.evaluate(rewritten, SESSION, Map.of("value", input)))
                                .isEqualTo(evaluator.evaluate(predicate, SESSION, Map.of("value", input)));
                    }
                    getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, predicate);
                }
            }
        }
    }

    @Test
    void testIntegralFloatingRoundingFibers()
    {
        for (Type source : List.of(INTEGER, BIGINT)) {
            long min = (long) source.getRange().orElseThrow().getMin();
            long max = (long) source.getRange().orElseThrow().getMax();
            List<Long> inputs = new ArrayList<>();
            for (long distance : List.of(0L, 1L, 2L, 63L, 64L, 65L, 511L, 512L, 513L, (1L << 38) - 1, 1L << 38, (1L << 38) + 1)) {
                if (distance <= max) {
                    inputs.add(min + distance);
                    inputs.add(max - distance);
                }
            }
            for (long boundary : List.of(0L, 1L << 24, 1L << 53)) {
                if (boundary < max) {
                    for (long offset : List.of(-2L, -1L, 0L, 1L, 2L)) {
                        inputs.add(boundary + offset);
                        inputs.add(-boundary + offset);
                    }
                }
            }
            for (Type target : List.of(REAL, DOUBLE)) {
                for (long boundary : List.of(min, max, 0L, -(1L << 24), 1L << 24, -(1L << 53), 1L << 53)) {
                    Object value;
                    if (target.equals(REAL)) {
                        value = (long) floatToRawIntBits((float) boundary);
                    }
                    else {
                        value = (double) boundary;
                    }
                    for (ComparisonOperator operator : ComparisonOperator.values()) {
                        assertEquivalent(compare(operator, new Cast(new Reference(source, "value"), target), new Constant(target, value)), inputs);
                    }
                }
            }
        }
    }

    @Test
    void testLargeInWithNaNPreimage()
    {
        Expression function = call("preimage_nan_to_one", new Reference(DOUBLE, "value"));
        for (int size : List.of(10, 11)) {
            List<Expression> constants = new ArrayList<>();
            constants.add(new Constant(DOUBLE, 1.0));
            for (int value = 3; value <= size + 1; value++) {
                constants.add(new Constant(DOUBLE, (double) value));
            }
            if (size == 10) {
                assertEquivalent(new In(function, constants), List.of(Double.NaN, 0.0, 1.0, 2.0, 3.0, 12.0));
            }
            else {
                for (boolean withNull : List.of(false, true)) {
                    List<Expression> items = new ArrayList<>(constants);
                    if (withNull) {
                        items.add(new Constant(DOUBLE, null));
                    }
                    Expression original = new In(function, items);
                    Expression rewritten = unwrap(FUNCTIONS.getPlannerContext(), SESSION, emptySymbolAllocator(), original);
                    assertThat(evaluator.evaluate(rewritten, SESSION, Map.of("value", Double.NaN))).isEqualTo(true);
                    assertThat(rewritten).isEqualTo(original);
                    Expression negated = unwrap(FUNCTIONS.getPlannerContext(), SESSION, emptySymbolAllocator(), negate(original));
                    assertThat(evaluator.evaluate(negated, SESSION, Map.of("value", Double.NaN))).isEqualTo(false);
                }
            }
        }
    }

    @Test
    void testOverlappingFailurePreimages()
    {
        Expression original = compare(EQUAL, call("preimage_nonnegative", BIGINT_INPUT), new Constant(BIGINT, 1L));
        Expression rewritten = unwrap(FUNCTIONS.getPlannerContext(), SESSION, emptySymbolAllocator(), original);
        assertThat(rewritten).isEqualTo(original);
        for (long value : List.of(0L, 1L, 2L)) {
            assertThat(evaluator.evaluate(rewritten, SESSION, Map.of("value", value))).isEqualTo(value == 1);
        }
        // The failing inputs stay in the domain, and the original comparison raises their failure
        var extracted = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, original);
        Domain domain = extracted.tupleDomain().getDomains().orElseThrow().get(Symbol.from(BIGINT_INPUT));
        assertThat(domain.includesNullableValue(1L)).isTrue();
        assertThat(domain.includesNullableValue(2L)).isFalse();
        assertThat(domain.includesNullableValue(-1L)).isTrue();
        assertThat(extracted.remainingExpression()).isEqualTo(original);
    }

    @Test
    void testFloatingPointCasts()
    {
        Reference input = new Reference(REAL, "value");
        List<Long> values = Stream.of(Float.NEGATIVE_INFINITY, -Float.MAX_VALUE, -1.0f, -0.0f, 0.0f, Float.MIN_VALUE, 1.0f, Float.MAX_VALUE, Float.POSITIVE_INFINITY, Float.NaN)
                .map(value -> (long) Float.floatToRawIntBits((float) value)).toList();
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            for (double value : List.of(Double.NEGATIVE_INFINITY, -Double.MAX_VALUE, -1.1, -1.0, -0.0, 0.0, Double.MIN_VALUE, 1.0, 1.1, Double.MAX_VALUE, Double.POSITIVE_INFINITY, Double.NaN)) {
                assertEquivalent(compare(operator, new Cast(input, DOUBLE), new Constant(DOUBLE, value)), values);
            }
        }
        for (List<Expression> items : List.of(
                List.<Expression>of(new Constant(DOUBLE, 1.0), new Constant(DOUBLE, Double.NaN)),
                List.<Expression>of(new Constant(DOUBLE, 1.0), new Constant(DOUBLE, null)))) {
            Expression predicate = new In(new Cast(input, DOUBLE), items);
            assertEquivalent(predicate, values);
            assertEquivalent(negate(predicate), values);
        }
        var extracted = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, compare(NOT_EQUAL, new Cast(input, DOUBLE), new Constant(DOUBLE, 1.0)));
        assertThat(extracted.remainingExpression()).isEqualTo(TRUE);
        assertThat(extracted.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(Map.of(Symbol.from(input), Domain.create(ValueSet.of(REAL, (long) floatToRawIntBits(1.0f)).complement(), false))));

        // DOUBLE -> REAL rounding casts
        Reference doubleInput = new Reference(DOUBLE, "value");
        double floatOverflowThreshold = (double) Float.MAX_VALUE + (double) Math.ulp(Float.MAX_VALUE) / 2.0;
        List<Double> doubleInputs = List.of(
                Double.NEGATIVE_INFINITY,
                -Double.MAX_VALUE,
                -floatOverflowThreshold,
                Math.nextUp(-floatOverflowThreshold),
                -1.5,
                -1.0,
                -Float.MIN_VALUE / 2.0,
                -0.0,
                0.0,
                Float.MIN_VALUE / 2.0,
                1.0,
                ((double) 1.0f + (double) Math.nextUp(1.0f)) / 2.0,
                1.5,
                Math.nextDown(floatOverflowThreshold),
                floatOverflowThreshold,
                Double.MAX_VALUE,
                Double.POSITIVE_INFINITY,
                Double.NaN);
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            for (float target : List.of(Float.NEGATIVE_INFINITY, -Float.MAX_VALUE, -1.0f, -0.0f, 0.0f, Float.MIN_VALUE, 1.0f, Math.nextUp(1.0f), Float.MAX_VALUE, Float.POSITIVE_INFINITY, Float.NaN)) {
                assertEquivalent(compare(operator, new Cast(doubleInput, REAL), new Constant(REAL, (long) floatToRawIntBits(target))), doubleInputs);
            }
        }
        for (List<Expression> items : List.of(
                List.<Expression>of(new Constant(REAL, (long) floatToRawIntBits(1.0f)), new Constant(REAL, (long) floatToRawIntBits(Float.NaN))),
                List.<Expression>of(new Constant(REAL, (long) floatToRawIntBits(1.0f)), new Constant(REAL, null)))) {
            Expression predicate = new In(new Cast(doubleInput, REAL), items);
            assertEquivalent(predicate, doubleInputs);
            assertEquivalent(negate(predicate), doubleInputs);
        }

        // DECIMAL(p, s) -> DOUBLE / REAL rounding casts (including p > 15 and p > 7)
        DecimalType shortDecimal = DecimalType.createDecimalType(18, 2);
        Reference shortDecimalInput = new Reference(shortDecimal, "value");
        List<Long> shortDecimalInputs = List.of(-10000L, -1999L, -100L, -1L, 0L, 1L, 100L, 101L, 1998L, 1999L, 2000L, 10000L);
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            for (double target : List.of(Double.NEGATIVE_INFINITY, -19.99, 0.0, 1.0, 1.001, 19.99, Double.POSITIVE_INFINITY, Double.NaN)) {
                assertEquivalent(compare(operator, new Cast(shortDecimalInput, DOUBLE), new Constant(DOUBLE, target)), shortDecimalInputs);
            }
            for (float target : List.of(Float.NEGATIVE_INFINITY, -19.99f, 0.0f, 1.0f, 1.001f, 19.99f, Float.POSITIVE_INFINITY, Float.NaN)) {
                assertEquivalent(compare(operator, new Cast(shortDecimalInput, REAL), new Constant(REAL, (long) floatToRawIntBits(target))), shortDecimalInputs);
            }
        }

        DecimalType longDecimal = DecimalType.createDecimalType(20, 0);
        Reference longDecimalInput = new Reference(longDecimal, "value");
        List<Int128> longDecimalInputs = List.of(
                Int128.valueOf((1L << 53) - 1),
                Int128.valueOf(1L << 53),
                Int128.valueOf((1L << 53) + 1),
                Int128.valueOf((1L << 53) + 2),
                Int128.valueOf((1L << 53) + 3),
                Int128.valueOf((1L << 53) + 4));
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            for (double target : List.of((double) (1L << 53), (double) ((1L << 53) + 2), Double.NaN)) {
                assertEquivalent(compare(operator, new Cast(longDecimalInput, DOUBLE), new Constant(DOUBLE, target)), longDecimalInputs);
            }
        }
    }

    @Test
    void testTimestampYearAndDateCasts()
    {
        for (int precision : List.of(0, 3, 6, 9, 12)) {
            var type = TimestampType.createTimestampType(precision);
            Reference input = new Reference(type, "value");
            List<Object> values = new ArrayList<>();
            values.add(type.getRange().orElseThrow().getMin());
            values.add(type.getRange().orElseThrow().getMax());
            for (String timestamp : List.of("1969-12-31 23:59:59", "1970-01-01 00:00:00", "2024-12-31 23:59:59", "2025-01-01 00:00:00", "2025-12-31 23:59:59", "2026-01-01 00:00:00")) {
                values.add(DateTimes.parseTimestamp(precision, timestamp + (precision == 0 ? "" : "." + "0".repeat(precision))));
            }
            for (ComparisonOperator operator : ComparisonOperator.values()) {
                for (long year : List.of(-300_000L, -1L, 1970L, 2025L, 300_000L)) {
                    assertEquivalent(compare(operator, year(input), new Constant(BIGINT, year)), values);
                }
                for (long day : List.of((long) Integer.MIN_VALUE, date("1970-01-01"), date("2025-01-01"), (long) Integer.MAX_VALUE)) {
                    assertEquivalent(compare(operator, new Cast(input, DATE), new Constant(DATE, day)), values);
                }
            }
        }
    }

    @Test
    void testDateTruncBoundaries()
    {
        for (int precision : List.of(0, 3, 6, 9, 12)) {
            var type = TimestampType.createTimestampType(precision);
            Reference input = new Reference(type, "value");
            List<Object> values = new ArrayList<>();
            // Truncating the minimum falls below the range of the type and fails
            values.add(type.getRange().orElseThrow().getMin());
            values.add(type.getRange().orElseThrow().getMax());
            for (String timestamp : List.of("2023-12-31 23:59:59", "2024-01-01 00:00:00", "2024-01-02 12:00:00", "2024-01-07 23:59:59", "2024-04-01 00:00:00", "2025-01-01 00:00:00")) {
                values.add(DateTimes.parseTimestamp(precision, timestamp + (precision == 0 ? "" : "." + "0".repeat(precision))));
            }
            for (String unit : List.of("hour", "day", "week", "month", "quarter", "year")) {
                Expression truncated = call("date_trunc", new Constant(VarcharType.createVarcharType(unit.length()), utf8Slice(unit)), input);
                for (ComparisonOperator operator : ComparisonOperator.values()) {
                    assertPrunedWithResidual(compare(operator, truncated, new Constant(type, DateTimes.parseTimestamp(precision, "2024-01-01 00:00:00" + (precision == 0 ? "" : "." + "0".repeat(precision))))), input, values);
                }
            }
        }
    }

    @Test
    void testLargeInWithoutExpansion()
    {
        List<Expression> constants = LongStream.range(0, 100).mapToObj(value -> (Expression) new Constant(BIGINT, value)).toList();
        Expression original = new In(new Cast(SMALLINT_INPUT, BIGINT), constants);
        assertThat(preimages.rewrite(SESSION, functionPreimages, original, emptySymbolAllocator())).hasValueSatisfying(value -> assertThat(value).isInstanceOf(In.class));
        assertEquivalent(original, List.of(-1L, 0L, 50L, 99L, 100L));
    }

    @Test
    void testTimePrecisionCast()
    {
        var source = TimeType.createTimeType(3);
        var target = TimeType.createTimeType(12);
        Reference input = new Reference(source, "value");
        List<Long> values = List.of(0L, 1_000_000_000L, 1_000_000_000_000L, (long) source.getRange().orElseThrow().getMax() - 1_000_000_000L);
        for (ComparisonOperator operator : ComparisonOperator.values()) {
            for (long value : List.of(0L, 1L, 1_000_000_000L, 1_000_000_000_001L, (long) target.getRange().orElseThrow().getMax() - 1)) {
                assertEquivalent(compare(operator, new Cast(input, target), new Constant(target, value)), values);
            }
        }
    }

    @Test
    void testBoundaryCalculationDoesNotFailSuccessfulInput()
    {
        var type = TimestampType.createTimestampType(6);
        Reference input = new Reference(type, "value");
        Expression truncated = call("date_trunc", new Constant(VarcharType.createVarcharType(4), utf8Slice("year")), input);
        for (Object bound : List.of(type.getRange().orElseThrow().getMin(), type.getRange().orElseThrow().getMax())) {
            Expression original = compare(EQUAL, truncated, new Constant(type, bound));
            Expression rewritten = unwrap(FUNCTIONS.getPlannerContext(), SESSION, emptySymbolAllocator(), original);
            assertThat(evaluator.evaluate(rewritten, SESSION, Map.of("value", 0L)))
                    .isEqualTo(evaluator.evaluate(original, SESSION, Map.of("value", 0L)));
        }
    }

    @Test
    void testArrayCastComparisons()
    {
        ArrayType source = new ArrayType(INTEGER);
        ArrayType target = new ArrayType(BIGINT);
        List<Block> inputs = List.of(array(INTEGER), array(INTEGER, 0L), array(INTEGER, 1L, 2L), array(INTEGER, 1L, null), array(INTEGER, null, 2L), array(INTEGER, 1L, 3L));
        for (Object constant : asList(null, array(BIGINT), array(BIGINT, 1L, 2L), array(BIGINT, 1L, null), array(BIGINT, null, 2L))) {
            for (ComparisonOperator operator : ComparisonOperator.values()) {
                Cast cast = new Cast(new Reference(source, "value"), target);
                assertEquivalent(compare(operator, cast, new Constant(target, constant)), inputs);
                assertEquivalent(compare(operator.flip(), new Constant(target, constant), cast), inputs);
            }
        }
    }

    @Test
    void testNestedRowCastComparisons()
    {
        RowType source = RowType.anonymous(List.of(INTEGER, new ArrayType(INTEGER)));
        RowType target = RowType.anonymous(List.of(BIGINT, new ArrayType(BIGINT)));
        List<SqlRow> inputs = List.of(row(source, 1L, array(INTEGER, 2L)), row(source, null, array(INTEGER, 2L)), row(source, 1L, array(INTEGER, (Object) null)), row(source, 0L, null), row(source, 2L, null));
        for (Object constant : asList(null, row(target, 1L, array(BIGINT, 2L)), row(target, null, array(BIGINT, 2L)), row(target, 1L, array(BIGINT, (Object) null)))) {
            for (ComparisonOperator operator : ComparisonOperator.values()) {
                assertEquivalent(compare(operator, new Cast(new Reference(source, "value"), target), new Constant(target, constant)), inputs);
            }
        }
    }

    @Test
    void testMapCastComparisons()
    {
        MapType source = new MapType(INTEGER, new ArrayType(INTEGER), FUNCTIONS.getPlannerContext().getTypeOperators());
        MapType target = new MapType(BIGINT, new ArrayType(BIGINT), FUNCTIONS.getPlannerContext().getTypeOperators());
        List<SqlMap> inputs = List.of(
                new SqlMap(source, STRICT_NOT_DISTINCT_FROM, array(INTEGER, 1L), array(source.getValueType(), array(INTEGER, 2L))),
                new SqlMap(source, STRICT_NOT_DISTINCT_FROM, array(INTEGER, 1L), array(source.getValueType(), (Object) null)),
                new SqlMap(source, STRICT_NOT_DISTINCT_FROM, array(INTEGER, 2L), array(source.getValueType(), array(INTEGER, (Object) null))));
        for (Object constant : asList(
                null,
                new SqlMap(target, STRICT_NOT_DISTINCT_FROM, array(BIGINT, 1L), array(target.getValueType(), array(BIGINT, 2L))),
                new SqlMap(target, STRICT_NOT_DISTINCT_FROM, array(BIGINT, 1L), array(target.getValueType(), (Object) null)))) {
            // Rebuilding a map can fail on duplicate keys, so the cast is kept
            for (ComparisonOperator operator : List.of(EQUAL, NOT_EQUAL, IDENTICAL)) {
                Reference input = new Reference(source, "value");
                assertPrunedWithResidual(compare(operator, new Cast(input, target), new Constant(target, constant)), input, inputs);
            }
        }
    }

    @Test
    void testStructuralCastScalarFamilies()
    {
        List<Type> sources = List.of(DecimalType.createDecimalType(5, 2), CharType.createCharType(2), VarcharType.createVarcharType(2), DATE, TimestampType.createTimestampType(3));
        List<Type> targets = List.of(DecimalType.createDecimalType(10, 3), CharType.createCharType(4), VarcharType.createVarcharType(4), TimestampType.createTimestampType(6), TimestampType.createTimestampType(9));
        List<Object> sourceValues = List.of(123L, utf8Slice("a"), utf8Slice("a"), 0L, 0L);
        List<Object> targetValues = List.of(1230L, utf8Slice("a"), utf8Slice("a"), 0L, DateTimes.parseTimestamp(9, "1970-01-01 00:00:00.000000000"));
        for (int index = 0; index < sources.size(); index++) {
            ArrayType source = new ArrayType(sources.get(index));
            ArrayType target = new ArrayType(targets.get(index));
            List<Block> inputs = List.of(array(source.getElementType()), array(source.getElementType(), sourceValues.get(index)), array(source.getElementType(), (Object) null));
            for (ComparisonOperator operator : ComparisonOperator.values()) {
                Reference input = new Reference(source, "value");
                Expression original = compare(operator, new Cast(input, target), new Constant(target, array(target.getElementType(), targetValues.get(index))));
                if (CoercionFailures.mayFail(source, target)) {
                    assertPrunedWithResidual(original, input, inputs);
                }
                else {
                    assertEquivalent(original, inputs);
                }
            }
        }
    }

    @Test
    void testStructuralCastIn()
    {
        ArrayType source = new ArrayType(INTEGER);
        ArrayType target = new ArrayType(BIGINT);
        List<Block> inputs = List.of(array(INTEGER), array(INTEGER, 0L), array(INTEGER, 7L), array(INTEGER, 100L), array(INTEGER, (Object) null));
        for (int size : List.of(2, 100)) {
            List<Expression> constants = new ArrayList<>();
            for (long value = 0; value < size; value++) {
                constants.add(new Constant(target, array(BIGINT, value)));
            }
            constants.add(new Constant(target, array(BIGINT, (Object) null)));
            for (boolean nullItem : List.of(false, true)) {
                if (nullItem) {
                    constants.add(new Constant(target, null));
                }
                In original = new In(new Cast(new Reference(source, "value"), target), constants);
                assertEquivalent(original, inputs);
                assertEquivalent(negate(original), inputs);
            }
        }
    }

    @Test
    void testStructuralCastFloatingPoint()
    {
        for (Type sourceElement : List.of(INTEGER, REAL)) {
            ArrayType source = new ArrayType(sourceElement);
            ArrayType target = new ArrayType(DOUBLE);
            List<Block> inputs = new ArrayList<>();
            for (long value : List.of(-1L, 0L, 1L, 2L, 16_777_217L)) {
                inputs.add(array(sourceElement, sourceElement.equals(REAL) ? (long) Float.floatToRawIntBits((float) value) : value));
            }
            if (sourceElement.equals(REAL)) {
                inputs.add(array(REAL, (long) Float.floatToRawIntBits(Float.NaN)));
            }
            for (double constant : sourceElement.equals(REAL) ? List.of(1.0, Double.NaN, Double.POSITIVE_INFINITY) : List.of(1.0)) {
                for (ComparisonOperator operator : ComparisonOperator.values()) {
                    assertEquivalent(compare(operator, new Cast(new Reference(source, "value"), target), new Constant(target, array(DOUBLE, constant))), inputs);
                }
            }
        }
    }

    @Test
    void testStructuralCastDeclinesLossyConstants()
    {
        for (Object value : List.of(array(DOUBLE, 1.5), array(DOUBLE, 0x1.0p53), array(DOUBLE, Double.NaN), array(DOUBLE, Double.POSITIVE_INFINITY))) {
            ArrayType source = new ArrayType(BIGINT);
            ArrayType target = new ArrayType(DOUBLE);
            Expression original = compare(EQUAL, new Cast(new Reference(source, "value"), target), new Constant(target, value));
            assertThat(preimages.rewrite(SESSION, functionPreimages, original, emptySymbolAllocator())).isEmpty();
            // A failed planning-time reverse cast must leave successful evaluations available.
            assertThat(evaluator.evaluate(original, SESSION, Map.of("value", array(BIGINT, 1L)))).isEqualTo(false);
        }
    }

    @Test
    void testStructuralCastEvaluatesInputOnce()
    {
        Expression original = compare(EQUAL, new Cast(call("preimage_counter_array"), new ArrayType(BIGINT)), new Constant(new ArrayType(BIGINT), array(BIGINT, 1L)));
        Expression rewritten = rewrite(original);
        EVALUATIONS.set(0);
        assertThat(evaluator.evaluate(rewritten, SESSION, singletonMap("value", null))).isEqualTo(true);
        assertThat(EVALUATIONS.get()).isEqualTo(1);
    }

    private static Block array(Type elementType, Object... values)
    {
        BlockBuilder builder = elementType.createBlockBuilder(null, values.length);
        for (Object value : values) {
            writeNativeValue(elementType, builder, value);
        }
        return builder.build();
    }

    private static SqlRow row(RowType type, Object... values)
    {
        Block[] fields = new Block[values.length];
        for (int index = 0; index < values.length; index++) {
            fields[index] = array(type.getFieldTypes().get(index), values[index]);
        }
        return new SqlRow(0, fields);
    }

    private Expression rewrite(Expression expression)
    {
        Expression rewritten = unwrap(FUNCTIONS.getPlannerContext(), SESSION, emptySymbolAllocator(), expression);
        assertThat(rewritten).isNotEqualTo(expression);
        return rewritten;
    }

    private static Expression compare(ComparisonOperator operator, Expression left, Expression right)
    {
        return comparison(FUNCTIONS.getMetadata(), getCharVarcharCoercion(SESSION), operator, left, right);
    }

    private static Expression negate(Expression expression)
    {
        return not(FUNCTIONS.getMetadata(), getCharVarcharCoercion(SESSION), expression);
    }

    private static void assertExactExtraction(Expression expression, Reference column, Domain expectedDomain)
    {
        var extracted = getExtractionResult(FUNCTIONS.getPlannerContext(), SESSION, expression);
        assertThat(extracted.tupleDomain()).isEqualTo(TupleDomain.withColumnDomains(Map.of(Symbol.from(column), expectedDomain)));
        assertThat(extracted.remainingExpression()).isEqualTo(TRUE);
    }

    private static Call tryCast(Expression input, Type targetType)
    {
        return new Call(
                FUNCTIONS.getMetadata().getCoercion(getCharVarcharCoercion(SESSION), builtinFunctionName(TRY_CAST_FUNCTION_NAME), input.type(), targetType),
                List.of(input));
    }

    private static Call year(Expression input)
    {
        return call("year", input);
    }

    private static Call call(String name, Expression... arguments)
    {
        return new Call(FUNCTIONS.resolveFunction(name, fromTypes(List.of(arguments).stream().map(Expression::type).toList())), List.of(arguments));
    }

    private static long date(String date)
    {
        return LocalDate.parse(date).toEpochDay();
    }

    public static final class TestFunctions
    {
        @ScalarFunction(value = "preimage_nan_to_one", neverFails = true)
        @FunctionPreimage(NaNToOnePreimage.class)
        @SqlType("double")
        public static double nanToOne(@SqlType("double") double value)
        {
            if (Double.isNaN(value)) {
                return 1;
            }
            return value == 1 ? 2 : value;
        }

        @ScalarFunction("preimage_nonnegative")
        @FunctionPreimage(OverlappingFailurePreimage.class)
        @SqlType("bigint")
        public static long nonnegative(@SqlType("bigint") long value)
        {
            if (value < 0) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "negative input");
            }
            return value;
        }

        @ScalarFunction(value = "preimage_number", neverFails = true)
        @FunctionPreimage(IdentityPreimage.class)
        @SqlType("number")
        public static TrinoNumber number(@SqlType("number") TrinoNumber value)
        {
            return value;
        }

        @ScalarFunction(value = "preimage_xor", neverFails = true)
        @FunctionPreimage(XorPreimage.class)
        @SqlType("bigint")
        public static long xor(@SqlType("bigint") long first, @SqlType("bigint") long second)
        {
            return first ^ second;
        }

        @ScalarFunction(value = "preimage_identity", alias = "preimage_identity_alias", neverFails = true)
        @FunctionPreimage(IdentityPreimage.class)
        @SqlType("bigint")
        public static long identity(@SqlType("bigint") long value)
        {
            return value;
        }

        @ScalarFunction(value = "preimage_conservative", neverFails = true)
        @FunctionPreimage(ConservativePreimage.class)
        @SqlType("bigint")
        public static long conservative(@SqlType("bigint") long value)
        {
            return value;
        }

        @ScalarFunction(value = "preimage_parameter", neverFails = true)
        @FunctionPreimage(ParameterPreimage.class)
        @SqlType("bigint")
        public static long parameter(@SqlType("bigint") long value, @SqlType("bigint") long parameter)
        {
            return value;
        }

        @ScalarFunction(value = "year", neverFails = true)
        @SqlType("bigint")
        public static long unrelatedYear(@SqlType("bigint") long value)
        {
            return value;
        }

        @ScalarFunction(value = "preimage_row", neverFails = true)
        @FunctionPreimage(RowPreimage.class)
        @SqlType("bigint")
        public static long row(@SqlType("row(bigint)") SqlRow value)
        {
            return 1;
        }

        @ScalarFunction(value = "preimage_counter_date", deterministic = false, neverFails = true)
        @SqlType("date")
        public static long counterDate()
        {
            EVALUATIONS.incrementAndGet();
            return date("2025-06-01");
        }

        @ScalarFunction(value = "preimage_counter_array", deterministic = false, neverFails = true)
        @SqlType("array(integer)")
        public static Block counterArray()
        {
            EVALUATIONS.incrementAndGet();
            return array(INTEGER, 1L);
        }

        @ScalarFunction(value = "preimage_positive_or_null", neverFails = true)
        @FunctionPreimage(PositiveOrNullPreimage.class)
        @SqlNullable
        @SqlType("bigint")
        public static Long positiveOrNull(@SqlType("bigint") long value)
        {
            return value > 0 ? value : null;
        }

        @ScalarFunction("preimage_fail_date")
        @SqlType("date")
        public static long failingDate(@SqlType("date") long value)
        {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "expected failure");
        }

        @ScalarFunction(value = "preimage_hll", neverFails = true)
        @FunctionPreimage(NonOrderableReturnPreimage.class)
        @SqlType("hyperloglog")
        public static Slice hll(@SqlType("bigint") long value)
        {
            return Slices.EMPTY_SLICE;
        }
    }

    public static final class NonOrderableReturnPreimage
            implements DomainPreimage
    {
        @Override
        public Optional<PreimageResult> preimage(Context context, Domain resultDomain)
        {
            ValueSet values = resultDomain.getValues().isAll() ? ValueSet.all(BIGINT) : ValueSet.none(BIGINT);
            return Optional.of(new PreimageResult(Domain.create(values, resultDomain.isNullAllowed()), EXACT));
        }
    }

    public static final class NaNToOnePreimage
            implements DomainPreimage
    {
        @Override
        public Optional<PreimageResult> preimage(Context context, Domain resultDomain)
        {
            ValueSet values = resultDomain.getValues().subtract(ValueSet.of(DOUBLE, 1.0, Double.NaN));
            if (resultDomain.includesNullableValue(2.0)) {
                values = values.union(ValueSet.of(DOUBLE, 1.0));
            }
            Domain input = Domain.create(values, resultDomain.isNullAllowed());
            if (resultDomain.includesNullableValue(1.0)) {
                input = input.union(Domain.singleValue(DOUBLE, Double.NaN));
            }
            return Optional.of(new PreimageResult(input, EXACT));
        }
    }

    public static final class OverlappingFailurePreimage
            implements DomainPreimage
    {
        @Override
        public Optional<PreimageResult> preimage(Context context, Domain resultDomain)
        {
            Domain failures = Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 0L)), false);
            return Optional.of(new PreimageResult(resultDomain.union(failures), EXACT));
        }

        @Override
        public Optional<ValueSet> definedInputs(Context context)
        {
            return Optional.of(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 0L)));
        }
    }

    public static final class IdentityPreimage
            implements DomainPreimage
    {
        @Override
        public Optional<PreimageResult> preimage(Context context, Domain resultDomain)
        {
            return Optional.of(new PreimageResult(resultDomain, EXACT));
        }
    }

    public static final class ConservativePreimage
            implements DomainPreimage
    {
        @Override
        public Optional<PreimageResult> preimage(Context context, Domain resultDomain)
        {
            return Optional.of(new PreimageResult(resultDomain.union(Domain.singleValue(BIGINT, 7L)), CONSERVATIVE));
        }
    }

    public static final class RowPreimage
            implements DomainPreimage
    {
        @Override
        public Optional<PreimageResult> preimage(Context context, Domain resultDomain)
        {
            Type inputType = context.signature().getArgumentTypes().getFirst();
            return Optional.of(new PreimageResult(Domain.create(
                    resultDomain.includesNullableValue(1L) ? ValueSet.all(inputType) : ValueSet.none(inputType),
                    resultDomain.isNullAllowed()), EXACT));
        }
    }

    public static final class ParameterPreimage
            implements DomainPreimage
    {
        @Override
        public Optional<PreimageResult> preimage(Context context, Domain resultDomain)
        {
            if (context.inputArgument() != 0 || !context.arguments().get(1).orElseThrow().getValue().equals(42L)) {
                return Optional.empty();
            }
            return Optional.of(new PreimageResult(resultDomain, EXACT));
        }
    }

    public static final class PositiveOrNullPreimage
            implements DomainPreimage
    {
        @Override
        public Optional<PreimageResult> preimage(Context context, Domain resultDomain)
        {
            if (context.inputArgument() != 0 || !resultDomain.getType().equals(BIGINT)) {
                return Optional.empty();
            }
            ValueSet positive = ValueSet.ofRanges(Range.greaterThan(BIGINT, 0L));
            ValueSet values = resultDomain.getValues().intersect(positive);
            if (resultDomain.isNullAllowed()) {
                values = values.union(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 0L)));
            }
            return Optional.of(new PreimageResult(Domain.create(values, resultDomain.isNullAllowed()), EXACT));
        }
    }

    public static final class XorPreimage
            implements DomainPreimage
    {
        @Override
        public Optional<PreimageResult> preimage(Context context, Domain resultDomain)
        {
            if (!context.arguments().get(1 - context.inputArgument()).orElseThrow().getValue().equals(0L)) {
                return Optional.empty();
            }
            return Optional.of(new PreimageResult(resultDomain, EXACT));
        }
    }
}
