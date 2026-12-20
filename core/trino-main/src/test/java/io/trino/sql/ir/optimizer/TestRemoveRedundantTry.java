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
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.type.FunctionType;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.optimizer.rule.RemoveRedundantTry;
import io.trino.sql.planner.BuiltinFunctionCallBuilder;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.operator.scalar.TryFunction.TRY_FUNCTION_NAME;
import static io.trino.operator.scalar.timetz.AtTimeZone.AT_TIMEZONE_FUNCTION_NAME;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TimeType.TIME_MILLIS;
import static io.trino.spi.type.TimeWithTimeZoneType.TIME_TZ_MILLIS;
import static io.trino.spi.type.TimeWithTimeZoneType.TIME_TZ_PICOS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_PICOS;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.type.IpAddressType.IPADDRESS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRemoveRedundantTry
{
    private static final ResolvedFunction EQUAL_BIGINT = PLANNER_CONTEXT.getMetadata()
            .resolveOperator(getCharVarcharCoercion(testSession()), EQUAL, ImmutableList.of(BIGINT, BIGINT));

    @Test
    void testInfallibleBodyIsUnwrapped()
    {
        // a constant body can never fail, so $try is redundant
        Expression body = new Constant(BIGINT, 1L);
        assertThat(optimize(tryExpression(body)))
                .isEqualTo(Optional.of(body));
    }

    @Test
    void testFallibleBodyIsLeftUnchanged()
    {
        // cast(varchar as bigint) can fail (bad input), so the $try must be preserved
        Expression body = new Cast(new Reference(VARCHAR, "a"), BIGINT);
        assertThat(optimize(tryExpression(body)))
                .isEqualTo(Optional.empty());
    }

    @Test
    void testFieldReferenceWithFallibleBaseIsLeftUnchanged()
    {
        Expression body = new FieldReference(new Row(ImmutableList.of(new Cast(new Reference(VARCHAR, "a"), BIGINT))), 0);
        assertThat(optimize(tryExpression(body)))
                .isEqualTo(Optional.empty());
    }

    @Test
    void testCapturedInfallibleBodyIsUnwrappedWithLet()
    {
        Symbol parameter = new Symbol(BIGINT, "a$captured");
        Expression value = new Reference(BIGINT, "a");
        Expression body = new Call(EQUAL_BIGINT, ImmutableList.of(parameter.toSymbolReference(), parameter.toSymbolReference()));
        Bind bind = new Bind(ImmutableList.of(value), new Lambda(ImmutableList.of(parameter), body));

        Expression expression = BuiltinFunctionCallBuilder.resolve(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(testSession()))
                .setName(TRY_FUNCTION_NAME)
                .addArgument(bind.type(), bind)
                .build();

        assertThat(optimize(expression))
                .isEqualTo(Optional.of(new Let(parameter, value, body)));
    }

    @Test
    void testCapturedInfallibleBodyWithMultipleCapturesIsUnwrappedWithNestedLets()
    {
        Symbol firstParameter = new Symbol(BIGINT, "a$captured");
        Symbol secondParameter = new Symbol(BIGINT, "b$captured");
        Expression firstValue = new Reference(BIGINT, "a");
        Expression secondValue = new Reference(BIGINT, "b");
        Expression body = new Call(EQUAL_BIGINT, ImmutableList.of(firstParameter.toSymbolReference(), secondParameter.toSymbolReference()));
        Bind bind = new Bind(
                ImmutableList.of(firstValue, secondValue),
                new Lambda(ImmutableList.of(firstParameter, secondParameter), body));

        Expression expression = BuiltinFunctionCallBuilder.resolve(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(testSession()))
                .setName(TRY_FUNCTION_NAME)
                .addArgument(bind.type(), bind)
                .build();

        assertThat(optimize(expression))
                .isEqualTo(Optional.of(new Let(firstParameter, firstValue, new Let(secondParameter, secondValue, body))));
    }

    @Test
    void testPartiallyEvaluatedStringFunctionsUnwrapTry()
    {
        IrExpressionOptimizer fullOptimizer = IrExpressionOptimizer.newOptimizer(PLANNER_CONTEXT);

        assertUnwrappedNeverFails(
                fullOptimizer,
                call("normalize", new Reference(VARCHAR, "s"), new Constant(VARCHAR, utf8Slice("NFC"))),
                "normalize",
                1);

        assertUnwrappedNeverFails(
                fullOptimizer,
                call("from_utf8", new Reference(VARBINARY, "b"), new Constant(VARCHAR, utf8Slice("#"))),
                "from_utf8",
                1);

        assertUnwrappedNeverFails(
                fullOptimizer,
                call("from_utf8", new Reference(VARBINARY, "b"), new Constant(BIGINT, 35L)),
                "from_utf8",
                1);

        // invalid constant cannot be partially evaluated, so TRY(...) must be preserved
        assertThat(fullOptimizer.process(
                tryExpression(call("from_utf8", new Reference(VARBINARY, "b"), new Constant(BIGINT, -1L))),
                testSession(),
                emptySymbolAllocator(),
                ImmutableMap.of()))
                .isEmpty();

        assertUnwrappedNeverFails(
                fullOptimizer,
                call("word_stem", new Reference(VARCHAR, "s"), new Constant(createVarcharType(2), utf8Slice("en"))),
                "word_stem",
                1);
    }

    @Test
    void testPartiallyEvaluatedDateTimeFunctionsUnwrapTry()
    {
        IrExpressionOptimizer fullOptimizer = IrExpressionOptimizer.newOptimizer(PLANNER_CONTEXT);

        // time, timetz (short and long), and date_diff refine neverFails = true -> TRY(...) is unwrapped
        assertUnwrappedNeverFails(
                fullOptimizer,
                call("date_trunc", new Constant(VARCHAR, utf8Slice("hour")), new Reference(TIME_MILLIS, "t")),
                "date_trunc",
                0);

        assertUnwrappedNeverFails(
                fullOptimizer,
                call("date_trunc", new Constant(VARCHAR, utf8Slice("hour")), new Reference(TIME_TZ_MILLIS, "tz")),
                "date_trunc",
                0);

        assertUnwrappedNeverFails(
                fullOptimizer,
                call("date_trunc", new Constant(VARCHAR, utf8Slice("hour")), new Reference(TIME_TZ_PICOS, "tz12")),
                "date_trunc",
                0);

        assertUnwrappedNeverFails(
                fullOptimizer,
                call("date_diff", new Constant(VARCHAR, utf8Slice("day")), new Reference(DATE, "d1"), new Reference(DATE, "d2")),
                "date_diff",
                0);

        assertUnwrappedNeverFails(
                fullOptimizer,
                call("date_diff", new Constant(VARCHAR, utf8Slice("hour")), new Reference(TIME_TZ_PICOS, "tz1"), new Reference(TIME_TZ_PICOS, "tz2")),
                "date_diff",
                0);

        assertUnwrappedNeverFails(
                fullOptimizer,
                call("date_diff", new Constant(VARCHAR, utf8Slice("day")), new Reference(TIMESTAMP_MILLIS, "ts1"), new Reference(TIMESTAMP_MILLIS, "ts2")),
                "date_diff",
                0);

        // date_trunc on DATE can fail on extreme dates, and date_add can overflow -> TRY(...) must stay wrapped,
        // while the inner call is still partially evaluated
        assertTryPreservedWithPartiallyEvaluatedBody(
                fullOptimizer,
                call("date_trunc", new Constant(VARCHAR, utf8Slice("month")), new Reference(DATE, "d")),
                "date_trunc",
                0);
        assertTryPreservedWithPartiallyEvaluatedBody(
                fullOptimizer,
                call("date_add", new Constant(VARCHAR, utf8Slice("day")), new Constant(BIGINT, 1L), new Reference(DATE, "d")),
                "date_add",
                0);
        // invalid constant cannot be partially evaluated, so TRY(...) stays unchanged
        assertThat(fullOptimizer.process(
                tryExpression(call("date_trunc", new Constant(VARCHAR, utf8Slice("bogus")), new Reference(DATE, "d"))),
                testSession(),
                emptySymbolAllocator(),
                ImmutableMap.of()))
                .isEmpty();
    }

    @Test
    void testPartiallyEvaluatedIpAddressContainsUnwrapsTry()
    {
        IrExpressionOptimizer fullOptimizer = IrExpressionOptimizer.newOptimizer(PLANNER_CONTEXT);

        assertUnwrappedNeverFails(
                fullOptimizer,
                call("contains", new Constant(VARCHAR, utf8Slice("10.0.0.0/8")), new Reference(IPADDRESS, "addr")),
                "contains",
                0);

        // invalid CIDR cannot be partially evaluated, so TRY(...) must be preserved
        assertThat(fullOptimizer.process(
                tryExpression(call("contains", new Constant(VARCHAR, utf8Slice("invalid")), new Reference(IPADDRESS, "addr"))),
                testSession(),
                emptySymbolAllocator(),
                ImmutableMap.of()))
                .isEmpty();
    }

    @Test
    void testPartiallyEvaluatedHmacFunctionsUnwrapTry()
    {
        IrExpressionOptimizer fullOptimizer = IrExpressionOptimizer.newOptimizer(PLANNER_CONTEXT);

        for (String name : ImmutableList.of("hmac_md5", "hmac_sha1", "hmac_sha256", "hmac_sha512")) {
            assertUnwrappedNeverFails(
                    fullOptimizer,
                    call(name, new Reference(VARBINARY, "data"), new Constant(VARBINARY, utf8Slice("secret"))),
                    name,
                    1);

            // empty key cannot be partially evaluated, so TRY(...) must be preserved
            assertThat(fullOptimizer.process(
                    tryExpression(call(name, new Reference(VARBINARY, "data"), new Constant(VARBINARY, EMPTY_SLICE))),
                    testSession(),
                    emptySymbolAllocator(),
                    ImmutableMap.of()))
                    .isEmpty();
        }
    }

    @Test
    void testPartiallyEvaluatedTimeZoneFunctionsUnwrapTry()
    {
        IrExpressionOptimizer fullOptimizer = IrExpressionOptimizer.newOptimizer(PLANNER_CONTEXT);

        // at_timezone and $at_timezone refine neverFails = true -> TRY(...) is unwrapped
        assertUnwrappedNeverFails(
                fullOptimizer,
                call("at_timezone", new Reference(TIMESTAMP_TZ_MILLIS, "ts"), new Constant(VARCHAR, utf8Slice("America/Los_Angeles"))),
                "at_timezone",
                1);
        assertUnwrappedNeverFails(
                fullOptimizer,
                call("at_timezone", new Reference(TIMESTAMP_TZ_PICOS, "ts12"), new Constant(VARCHAR, utf8Slice("America/Los_Angeles"))),
                "at_timezone",
                1);
        assertUnwrappedNeverFails(
                fullOptimizer,
                call(AT_TIMEZONE_FUNCTION_NAME, new Reference(TIME_TZ_MILLIS, "t"), new Constant(VARCHAR, utf8Slice("America/Los_Angeles"))),
                AT_TIMEZONE_FUNCTION_NAME,
                1);
        assertUnwrappedNeverFails(
                fullOptimizer,
                call(AT_TIMEZONE_FUNCTION_NAME, new Reference(TIME_TZ_PICOS, "t12"), new Constant(VARCHAR, utf8Slice("America/Los_Angeles"))),
                AT_TIMEZONE_FUNCTION_NAME,
                1);

        // with_timezone and from_unixtime can still fail on out-of-range inputs -> TRY(...) stays wrapped,
        // while the inner call is still partially evaluated
        assertTryPreservedWithPartiallyEvaluatedBody(
                fullOptimizer,
                call("with_timezone", new Reference(TIMESTAMP_MILLIS, "ts"), new Constant(VARCHAR, utf8Slice("America/Los_Angeles"))),
                "with_timezone",
                1);
        assertTryPreservedWithPartiallyEvaluatedBody(
                fullOptimizer,
                call("from_unixtime", new Reference(DOUBLE, "u"), new Constant(VARCHAR, utf8Slice("America/Los_Angeles"))),
                "from_unixtime",
                1);
        assertTryPreservedWithPartiallyEvaluatedBody(
                fullOptimizer,
                call("from_unixtime", new Reference(DOUBLE, "u"), new Constant(BIGINT, 2L), new Constant(BIGINT, 0L)),
                "from_unixtime",
                1,
                2);

        // invalid zone cannot be partially evaluated, so TRY(...) stays unchanged
        assertThat(fullOptimizer.process(
                tryExpression(call("at_timezone", new Reference(TIMESTAMP_TZ_MILLIS, "ts"), new Constant(VARCHAR, utf8Slice("Mars/Olympus")))),
                testSession(),
                emptySymbolAllocator(),
                ImmutableMap.of()))
                .isEmpty();
    }

    private static Expression call(String name, Expression... arguments)
    {
        BuiltinFunctionCallBuilder builder = BuiltinFunctionCallBuilder.resolve(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(testSession()))
                .setName(name);
        for (Expression argument : arguments) {
            builder.addArgument(argument.type(), argument);
        }
        return builder.build();
    }

    private static void assertUnwrappedNeverFails(IrExpressionOptimizer fullOptimizer, Expression callExpression, String expectedFunctionName, Integer... expectedConstantPositions)
    {
        assertThat(fullOptimizer.process(tryExpression(callExpression), testSession(), emptySymbolAllocator(), ImmutableMap.of()))
                .hasValueSatisfying(expression -> assertThat(expression).isInstanceOfSatisfying(Call.class, call -> {
                    assertThat(call.function().neverFails()).isTrue();
                    assertThat(call.function().partialApplication())
                            .hasValueSatisfying(partial -> {
                                assertThat(partial.originalSignature().getName().functionName()).isEqualTo(expectedFunctionName);
                                assertThat(partial.boundArguments().keySet()).containsExactly(expectedConstantPositions);
                            });
                }));
    }

    private static void assertTryPreservedWithPartiallyEvaluatedBody(
            IrExpressionOptimizer fullOptimizer,
            Expression callExpression,
            String expectedFunctionName,
            Integer... expectedConstantPositions)
    {
        assertThat(fullOptimizer.process(tryExpression(callExpression), testSession(), emptySymbolAllocator(), ImmutableMap.of()))
                .hasValueSatisfying(expression -> assertThat(expression).isInstanceOfSatisfying(Call.class, tryCall -> {
                    assertThat(tryCall.function().name().functionName()).isEqualTo(TRY_FUNCTION_NAME);
                    assertThat(tryCall.arguments()).singleElement().isInstanceOfSatisfying(Lambda.class, lambda ->
                            assertThat(lambda.body()).isInstanceOfSatisfying(Call.class, innerCall -> {
                                assertThat(innerCall.function().neverFails()).isFalse();
                                assertThat(innerCall.function().partialApplication())
                                        .hasValueSatisfying(partial -> {
                                            assertThat(partial.originalSignature().getName().functionName()).isEqualTo(expectedFunctionName);
                                            assertThat(partial.boundArguments().keySet()).containsExactly(expectedConstantPositions);
                                        });
                            }));
                }));
    }

    private static Expression tryExpression(Expression body)
    {
        return BuiltinFunctionCallBuilder.resolve(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(testSession()))
                .setName(TRY_FUNCTION_NAME)
                .addArgument(new FunctionType(ImmutableList.of(), body.type()), new Lambda(ImmutableList.of(), body))
                .build();
    }

    private static Optional<Expression> optimize(Expression expression)
    {
        return new RemoveRedundantTry(PLANNER_CONTEXT).apply(expression, testSession(), emptySymbolAllocator(), ImmutableMap.of());
    }
}
