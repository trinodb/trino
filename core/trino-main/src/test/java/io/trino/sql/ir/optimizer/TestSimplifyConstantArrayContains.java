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
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.rule.SimplifyConstantArrayContains;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.stream.LongStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.NULL_BOOLEAN;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.transaction.InMemoryTransactionManager.createTestTransactionManager;
import static io.trino.type.IpAddressType.IPADDRESS;
import static java.util.Arrays.asList;
import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSimplifyConstantArrayContains
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution(createTestTransactionManager(), PLANNER_CONTEXT);

    @Test
    void testRewrite()
    {
        Reference value = new Reference(BIGINT, "x");
        assertThat(optimize(contains(array(BIGINT, 1L, 5L, null), value)))
                .isEqualTo(Optional.of(new In(value, ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 5L), new Constant(BIGINT, null)))));
        assertThat(optimize(contains(array(BIGINT), value)))
                .isEqualTo(Optional.of(ifExpression(new IsNull(value), NULL_BOOLEAN, FALSE)));
    }

    @Test
    void testSameResult()
    {
        assertSameResult(BIGINT, asList(null, 1L, 2L), List.of(
                asList(),
                asList(1L),
                asList(1L, 1L, 3L),
                asList(3L, null),
                asList(null, 1L),
                asList((Object) null)));
        assertSameResult(DOUBLE, asList(null, 1.0, 0.0, -0.0, Double.NaN), List.of(
                asList(),
                asList(1.0, Double.NaN),
                asList(-0.0),
                asList(Double.NaN),
                asList(Double.NaN, null)));
        assertSameResult(VARCHAR, asList(null, utf8Slice(""), utf8Slice("a")), List.of(
                asList(utf8Slice("a"), utf8Slice("a")),
                asList(utf8Slice(""), null)));
    }

    @Test
    void testNotApplicable()
    {
        assertThat(optimize(contains(new Reference(new ArrayType(BIGINT), "array"), new Constant(BIGINT, 1L))))
                .describedAs("array is not constant")
                .isEmpty();
        assertThat(optimize(contains(new Constant(new ArrayType(BIGINT), null), new Reference(BIGINT, "x"))))
                .describedAs("array is null")
                .isEmpty();

        // contains fails when comparing an element yields null, while IN returns null
        Type nestedType = new ArrayType(BIGINT);
        assertThat(optimize(contains(array(nestedType, array(BIGINT, 1L, null).value()), new Reference(nestedType, "x"))))
                .describedAs("elements with indeterminate equality")
                .isEmpty();

        assertThat(optimize(contains(array(BIGINT, LongStream.range(0, 1000).boxed().toArray()), new Reference(BIGINT, "x"))))
                .describedAs("largest array")
                .isPresent();
        assertThat(optimize(contains(array(BIGINT, LongStream.range(0, 1001).boxed().toArray()), new Reference(BIGINT, "x"))))
                .describedAs("too many elements")
                .isEmpty();

        assertThat(optimize(contains(new Constant(VARCHAR, utf8Slice("10.0.0.0/8")), new Reference(IPADDRESS, "x"))))
                .describedAs("network containment")
                .isEmpty();
    }

    private static void assertSameResult(Type type, List<?> values, List<List<Object>> arrays)
    {
        IrExpressionEvaluator evaluator = new IrExpressionEvaluator(PLANNER_CONTEXT);
        for (List<Object> elements : arrays) {
            Expression original = contains(array(type, elements.toArray()), new Reference(type, "x"));
            Expression rewritten = optimize(original).orElseThrow();
            for (Object value : values) {
                assertThat(evaluator.evaluate(rewritten, testSession(), singletonMap("x", value)))
                        .describedAs("%s in %s", value, elements)
                        .isEqualTo(evaluator.evaluate(original, testSession(), singletonMap("x", value)));
            }
        }
    }

    private static Constant array(Type elementType, Object... elements)
    {
        BlockBuilder builder = elementType.createBlockBuilder(null, elements.length);
        for (Object element : elements) {
            writeNativeValue(elementType, builder, element);
        }
        return new Constant(new ArrayType(elementType), builder.build());
    }

    private static Call contains(Expression container, Expression value)
    {
        return new Call(
                FUNCTIONS.resolveFunction("contains", fromTypes(container.type(), value.type())),
                ImmutableList.of(container, value));
    }

    private static Optional<Expression> optimize(Expression expression)
    {
        return new SimplifyConstantArrayContains().apply(expression, testSession(), emptySymbolAllocator(), ImmutableMap.of());
    }
}
