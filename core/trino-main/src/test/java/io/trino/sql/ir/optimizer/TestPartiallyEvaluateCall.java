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
package io.trino.sql.ir.optimizer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.scalar.TestPartialEvaluation.DirectAddFunction;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.rule.PartiallyEvaluateCall;
import jakarta.annotation.Nullable;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.TimeType.createTimeType;
import static io.trino.spi.type.TimeWithTimeZoneType.createTimeWithTimeZoneType;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.transaction.InMemoryTransactionManager.createTestTransactionManager;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPartiallyEvaluateCall
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution(createTestTransactionManager(), PLANNER_CONTEXT);

    @Test
    void testRuleGuardsAndDirectProvider()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new DirectAddFunction())
                        .build());
        PartiallyEvaluateCall rule = new PartiallyEvaluateCall(functions.getPlannerContext());
        ResolvedFunction directAdd = functions.resolveFunction("direct_add", fromTypes(BIGINT, BIGINT));
        Reference x = new Reference(BIGINT, "x");
        Reference y = new Reference(BIGINT, "y");

        // No constant arguments -> skipped
        assertThat(apply(rule, new Call(directAdd, List.of(x, y)))).isEmpty();

        // Null non-nullable argument -> skipped so null-handling rules run
        assertThat(apply(rule, new Call(directAdd, List.of(x, new Constant(BIGINT, null))))).isEmpty();
        assertThat(apply(rule, new Call(directAdd, List.of(new Constant(BIGINT, null), new Constant(BIGINT, 0L))))).isEmpty();

        // Identity reduction
        assertThat(apply(rule, new Call(directAdd, List.of(x, new Constant(BIGINT, 0L))))).contains(x);

        // Partial binding
        assertThat(apply(rule, new Call(directAdd, List.of(x, new Constant(BIGINT, 5L)))))
                .hasValueSatisfying(optimized -> assertThat(optimized).isInstanceOfSatisfying(Call.class, call -> {
                    assertThat(call.arguments()).containsExactly(x);
                    assertThat(call.function().neverFails()).isTrue();
                    assertThat(call.function().partialApplication())
                            .hasValueSatisfying(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(1));
                }));

        // Invalid constant declined
        assertThat(apply(rule, new Call(directAdd, List.of(x, new Constant(BIGINT, -1L))))).isEmpty();

        // Non-deterministic function skipped
        ResolvedFunction random = functions.resolveFunction("random", fromTypes(BIGINT));
        assertThat(apply(rule, new Call(random, List.of(new Constant(BIGINT, 10L))))).isEmpty();

        // Already-bound call whose remaining argument becomes constant records the declined position once, then becomes a no-op
        Expression alreadyBound = apply(rule, new Call(directAdd, List.of(x, new Constant(BIGINT, 5L)))).orElseThrow();
        Call withConstantRemaining = new Call(((Call) alreadyBound).function(), ImmutableList.of(new Constant(BIGINT, 1L)));
        Expression recorded = apply(rule, withConstantRemaining).orElseThrow();
        assertThat(recorded).isInstanceOfSatisfying(Call.class, call -> {
            assertThat(call.arguments()).containsExactly(new Constant(BIGINT, 1L));
            assertThat(call.function().partialApplication())
                    .hasValueSatisfying(partial -> {
                        assertThat(partial.boundArguments().keySet()).containsExactly(1);
                        assertThat(partial.declinedPositions()).containsExactly(0);
                    });
        });
        assertThat(apply(rule, recorded)).isEmpty();
    }

    @Test
    void testNormalizePartiallyEvaluated()
    {
        PartiallyEvaluateCall rule = new PartiallyEvaluateCall(PLANNER_CONTEXT);
        Reference text = new Reference(VARCHAR, "s");
        Call normalize = new Call(
                FUNCTIONS.resolveFunction("normalize", fromTypes(VARCHAR, VARCHAR)),
                ImmutableList.of(text, new Constant(VARCHAR, utf8Slice("NFC"))));
        assertThat(apply(rule, normalize))
                .hasValueSatisfying(expression -> assertThat(expression).isInstanceOfSatisfying(Call.class, optimized -> {
                    assertThat(optimized.function().neverFails()).isTrue();
                    assertThat(optimized.arguments()).containsExactly(text);
                    assertThat(optimized.function().partialApplication())
                            .hasValueSatisfying(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(1));
                }));
    }

    @Test
    void testRemoveNoopDateAdd()
    {
        for (Type type : ImmutableList.of(DATE, createTimestampType(0), createTimestampType(9), createTimestampWithTimeZoneType(3))) {
            Reference value = new Reference(type, "x");
            assertThat(optimize(dateAdd("day", 0L, value)))
                    .describedAs("date_add('day', 0, %s)".formatted(type))
                    .isEqualTo(Optional.of(value));
        }

        for (Type type : ImmutableList.of(createTimeType(3), createTimeWithTimeZoneType(12), createTimestampType(6))) {
            Reference value = new Reference(type, "x");
            assertThat(optimize(dateAdd("second", 0L, value)))
                    .describedAs("date_add('second', 0, %s)".formatted(type))
                    .isEqualTo(Optional.of(value));
        }
    }

    @Test
    void testUnitMixedCase()
    {
        Reference value = new Reference(createTimestampType(3), "x");
        assertThat(optimize(dateAdd("Quarter", 0L, value)))
                .isEqualTo(Optional.of(value));
        assertThat(optimize(dateAdd("qUArTeR", 0L, value)))
                .isEqualTo(Optional.of(value));
    }

    @Test
    void testNonZeroAmount()
    {
        Reference value = new Reference(createTimestampType(3), "x");
        assertThat(optimize(dateAdd("day", 1L, value)))
                .hasValueSatisfying(expression -> assertThat(expression).isInstanceOfSatisfying(Call.class, call ->
                        assertThat(call.function().partialApplication())
                                .hasValueSatisfying(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(0))));
    }

    @Test
    void testDerivedDateAddReducesToIdentityWhenAmountBecomesZero()
    {
        Reference value = new Reference(createTimestampType(3), "x");
        Call initial = new Call(
                FUNCTIONS.resolveFunction("date_add", fromTypes(VARCHAR, BIGINT, value.type())),
                ImmutableList.of(new Constant(VARCHAR, utf8Slice("day")), new Reference(BIGINT, "amount"), value));
        Call unitBound = (Call) optimize(initial).orElseThrow();
        assertThat(unitBound.function().partialApplication())
                .hasValueSatisfying(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(0));

        // After inlining binds the remaining amount argument to 0, re-running the rule reduces to identity
        Call withZeroAmount = new Call(unitBound.function(), ImmutableList.of(new Constant(BIGINT, 0L), value));
        assertThat(optimize(withZeroAmount)).contains(value);
    }

    // Keep date_add with invalid unit. Do not mask failures.
    @Test
    void testInvalidUnit()
    {
        assertThat(optimize(dateAdd("millisecond", 0L, new Reference(DATE, "x"))))
                .describedAs("date_add rejects sub-day units for date")
                .isEmpty();

        assertThat(optimize(dateAdd("day", 0L, new Reference(createTimeType(3), "x"))))
                .describedAs("date_add rejects units above hour for time")
                .isEmpty();

        assertThat(optimize(dateAdd("millennium", 0L, new Reference(createTimestampType(3), "x"))))
                .describedAs("date_add rejects unknown units")
                .isEmpty();
    }

    // handled by other optimizers
    @Test
    void testNullArguments()
    {
        Reference value = new Reference(createTimestampType(3), "x");
        assertThat(optimize(dateAdd(null, 0L, value)))
                .describedAs("null unit")
                .isEmpty();
        assertThat(optimize(dateAdd("day", null, value)))
                .describedAs("null amount")
                .isEmpty();

        Constant nullValue = new Constant(createTimestampType(3), null);
        assertThat(optimize(dateAdd("day", 0L, nullValue)))
                .describedAs("null value deferred to EvaluateCall")
                .isEmpty();
        assertThat(IrExpressionOptimizer.newOptimizer(PLANNER_CONTEXT).process(dateAdd("day", 0L, nullValue), testSession(), emptySymbolAllocator(), ImmutableMap.of()))
                .describedAs("null value folded by full optimizer")
                .isEqualTo(Optional.of(nullValue));
    }

    @Test
    void testNonConstantUnit()
    {
        Reference value = new Reference(createTimestampType(3), "x");
        Call call = new Call(
                FUNCTIONS.resolveFunction("date_add", fromTypes(VARCHAR, BIGINT, value.type())),
                ImmutableList.of(new Reference(VARCHAR, "unit"), new Constant(BIGINT, 0L), value));
        assertThat(optimize(call))
                .isEmpty();
    }

    @Test
    void testNonConstantAmount()
    {
        Reference value = new Reference(createTimestampType(3), "x");
        Call call = new Call(
                FUNCTIONS.resolveFunction("date_add", fromTypes(VARCHAR, BIGINT, value.type())),
                ImmutableList.of(new Constant(VARCHAR, utf8Slice("day")), new Reference(BIGINT, "amount"), value));
        assertThat(optimize(call))
                .hasValueSatisfying(expression -> assertThat(expression).isInstanceOfSatisfying(Call.class, optimized ->
                        assertThat(optimized.function().partialApplication())
                                .hasValueSatisfying(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(0))));
    }

    @Test
    void testOtherPartiallyEvaluatedDateTimeFunctions()
    {
        Reference date = new Reference(DATE, "d");
        Call dateTrunc = new Call(
                FUNCTIONS.resolveFunction("date_trunc", fromTypes(VARCHAR, DATE)),
                ImmutableList.of(new Constant(VARCHAR, utf8Slice("month")), date));
        assertThat(optimize(dateTrunc))
                .hasValueSatisfying(expression -> assertThat(expression).isInstanceOfSatisfying(Call.class, optimized -> {
                    assertThat(optimized.function().neverFails()).isFalse();
                    assertThat(optimized.arguments()).containsExactly(date);
                    assertThat(optimized.function().partialApplication())
                            .hasValueSatisfying(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(0));
                }));

        Reference timestamp = new Reference(createTimestampType(3), "ts");
        Call dateFormat = new Call(
                FUNCTIONS.resolveFunction("date_format", fromTypes(timestamp.type(), VARCHAR)),
                ImmutableList.of(timestamp, new Constant(VARCHAR, utf8Slice("%Y-%m-%d"))));
        assertThat(optimize(dateFormat))
                .hasValueSatisfying(expression -> assertThat(expression).isInstanceOfSatisfying(Call.class, optimized -> {
                    assertThat(optimized.arguments()).containsExactly(timestamp);
                    assertThat(optimized.function().partialApplication())
                            .hasValueSatisfying(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(1));
                }));
    }

    private static Call dateAdd(@Nullable String unit, @Nullable Long amount, Expression value)
    {
        return new Call(
                FUNCTIONS.resolveFunction("date_add", fromTypes(VARCHAR, BIGINT, value.type())),
                ImmutableList.of(
                        new Constant(VARCHAR, unit == null ? null : utf8Slice(unit)),
                        new Constant(BIGINT, amount),
                        value));
    }

    private static Optional<Expression> optimize(Expression expression)
    {
        return apply(new PartiallyEvaluateCall(PLANNER_CONTEXT), expression);
    }

    private static Optional<Expression> apply(PartiallyEvaluateCall rule, Expression expression)
    {
        return rule.apply(expression, testSession(), emptySymbolAllocator(), ImmutableMap.of());
    }
}
