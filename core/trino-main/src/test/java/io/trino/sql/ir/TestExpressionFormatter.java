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
package io.trino.sql.ir;

import com.google.common.collect.ImmutableSet;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.testing.InterfaceTestUtils.assertAllMethodsOverridden;
import static org.assertj.core.api.Assertions.assertThat;

public class TestExpressionFormatter
{
    @Test
    public void testReference()
    {
        assertFormattedExpression(
                new Reference(BIGINT, "abc"),
                "abc");
        assertFormattedExpression(
                new Reference(BIGINT, "with a space"),
                "\"with a space\"");
        assertFormattedExpression(
                new Reference(BIGINT, "with \" quote, $ dollar and ' apostrophe"),
                "\"with \"\" quote, $ dollar and ' apostrophe\"");
    }

    @Test
    public void testEveryExpressionConsidered()
            throws Exception
    {
        assertAllMethodsOverridden(IrVisitor.class, ExpressionFormatter.Formatter.class, Set.of(
                // process(..) have reasonable defaults
                IrVisitor.class.getMethod("process", Expression.class),
                IrVisitor.class.getMethod("process", Expression.class, Object.class /*context*/)));
    }

    @Test
    public void testLet()
    {
        assertFormattedExpression(
                new Let(new Symbol(BIGINT, "x"),
                        new Constant(BIGINT, 1L),
                        new Reference(BIGINT, "x")),
                "LET(x::[bigint] = bigint '1', x)");
    }

    @Test
    public void testPartiallyEvaluatedCall()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution();
        ResolvedFunction splitPart = functions.resolveFunction("split_part", fromTypes(VARCHAR, VARCHAR, BIGINT));
        Constant index = new Constant(BIGINT, 1L);
        io.trino.spi.expression.Constant boundIndex = new io.trino.spi.expression.Constant(1L, BIGINT);
        Reference input = new Reference(VARCHAR, "s");
        Reference delimiter = new Reference(VARCHAR, "d");

        assertFormattedExpression(
                new Call(splitPart, List.of(input, delimiter, index)),
                "split_part(s, d, bigint '1')");
        assertFormattedExpression(
                new Call(splitPart.withPartialEvaluation(Map.of(2, boundIndex), ImmutableSet.of(), false), List.of(input, delimiter)),
                "split_part(s, d, [bigint '1'])");
        assertFormattedExpression(
                new Call(splitPart.withPartialEvaluation(Map.of(2, boundIndex), ImmutableSet.of(), true), List.of(input, delimiter)),
                "split_part(s, d, [bigint '1']) [neverFails]");
    }

    private void assertFormattedExpression(Expression expression, String expected)
    {
        assertThat(ExpressionFormatter.formatExpression(expression)).as("formatted expression")
                .isEqualTo(expected);
    }
}
