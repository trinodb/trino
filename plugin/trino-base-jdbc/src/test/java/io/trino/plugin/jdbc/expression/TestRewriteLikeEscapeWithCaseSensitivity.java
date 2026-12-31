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
package io.trino.plugin.jdbc.expression;

import io.trino.plugin.base.expression.ConnectorExpressionRule;
import io.trino.plugin.jdbc.QueryParameter;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.FunctionName;
import io.trino.spi.expression.Variable;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRewriteLikeEscapeWithCaseSensitivity
        extends BaseTestRewriteLikeWithCaseSensitivity
{
    private final RewriteLikeEscapeWithCaseSensitivity rewrite = new RewriteLikeEscapeWithCaseSensitivity((pattern, escape) -> pattern.replace("[", escape + "["));

    @Override
    protected ConnectorExpressionRule<Call, ParameterizedExpression> getRewrite()
    {
        return rewrite;
    }

    @Test
    public void testRewriteLikeEscapeCallInvalidNumberOfArguments()
    {
        Call expression = new Call(
                BOOLEAN,
                new FunctionName("$like"),
                List.of(new Variable("case_sensitive_value", VARCHAR)));

        assertNoRewrite(expression);
    }

    @Test
    public void testRewriteLikeEscapeCallInvalidTypeValue()
    {
        Call expression = new Call(
                BOOLEAN,
                new FunctionName("$like"),
                List.of(
                        new Variable("case_sensitive_value", BIGINT),
                        new Constant(utf8Slice("a[%"), VARCHAR),
                        new Constant(utf8Slice("!"), createVarcharType(1))));

        assertNoRewrite(expression);
    }

    @Test
    public void testRewriteLikeEscapeCallInvalidTypePattern()
    {
        Call expression = new Call(
                BOOLEAN,
                new FunctionName("$like"),
                List.of(
                        new Variable("case_sensitive_value", VARCHAR),
                        new Constant(1L, BIGINT),
                        new Constant(utf8Slice("!"), createVarcharType(1))));

        assertNoRewrite(expression);
    }

    @Test
    public void testRewriteLikeEscapeCallInvalidTypeEscape()
    {
        Call expression = new Call(
                BOOLEAN,
                new FunctionName("$like"),
                List.of(
                        new Variable("case_sensitive_value", VARCHAR),
                        new Constant(utf8Slice("a[%"), VARCHAR),
                        new Constant(1L, BIGINT)));

        assertNoRewrite(expression);
    }

    @Test
    public void testRewriteLikeEscapeCallOnCaseInsensitiveValue()
    {
        Call expression = new Call(
                BOOLEAN,
                new FunctionName("$like"),
                List.of(
                        new Variable("case_insensitive_value", VARCHAR),
                        new Constant(utf8Slice("a[%"), VARCHAR),
                        new Constant(utf8Slice("!"), createVarcharType(1))));

        assertNoRewrite(expression);
    }

    @Test
    public void testRewriteLikeEscapeCallOnUnknownCaseSensitivityValue()
    {
        assertNoRewrite(new Call(
                BOOLEAN,
                new FunctionName("$like"),
                List.of(
                        new Variable("unknown_case_sensitivity_value", VARCHAR),
                        new Constant(utf8Slice("a[%"), VARCHAR),
                        new Constant(utf8Slice("!"), createVarcharType(1)))));
    }

    @Test
    public void testRewriteLikeEscapeCallOnCaseSensitiveValue()
    {
        Call expression = new Call(
                BOOLEAN,
                new FunctionName("$like"),
                List.of(
                        new Variable("case_sensitive_value", VARCHAR),
                        new Constant(utf8Slice("a[%"), VARCHAR),
                        new Constant(utf8Slice("!"), createVarcharType(1))));

        ParameterizedExpression rewritten = apply(expression).orElseThrow();
        assertThat(rewritten.expression()).isEqualTo("\"case_sensitive_value\" LIKE ? ESCAPE ?");
        assertThat(rewritten.parameters()).isEqualTo(List.of(
                new QueryParameter(VARCHAR, Optional.of("case_sensitive_value")),
                new QueryParameter(createVarcharType(4), Optional.of(utf8Slice("a![%"))),
                new QueryParameter(createVarcharType(1), Optional.of(utf8Slice("!")))));
    }

    @Test
    public void testRewriteLikeEscapeCallNonConstantPattern()
    {
        assertNoRewrite(new Call(
                BOOLEAN,
                new FunctionName("$like"),
                List.of(
                        new Variable("case_sensitive_value", VARCHAR),
                        new Variable("pattern", VARCHAR),
                        new Constant(utf8Slice("!"), createVarcharType(1)))));

        assertNoRewrite(new Call(
                BOOLEAN,
                new FunctionName("$like"),
                List.of(
                        new Variable("case_sensitive_value", VARCHAR),
                        new Constant(null, VARCHAR),
                        new Constant(utf8Slice("!"), createVarcharType(1)))));
    }

    @Test
    public void testRewriteLikeEscapeCallNonConstantEscape()
    {
        assertNoRewrite(new Call(
                BOOLEAN,
                new FunctionName("$like"),
                List.of(
                        new Variable("case_sensitive_value", VARCHAR),
                        new Constant(utf8Slice("a[%"), VARCHAR),
                        new Variable("escape", VARCHAR))));

        assertNoRewrite(new Call(
                BOOLEAN,
                new FunctionName("$like"),
                List.of(
                        new Variable("case_sensitive_value", VARCHAR),
                        new Constant(utf8Slice("a[%"), VARCHAR),
                        new Constant(null, VARCHAR))));
    }

    @Test
    public void testRewriteLikeEscapeCallNonColumnValue()
    {
        assertNoRewrite(new Call(
                BOOLEAN,
                new FunctionName("$like"),
                List.of(
                        new Call(VARCHAR, new FunctionName("lower"), List.of(new Variable("case_sensitive_value", VARCHAR))),
                        new Constant(utf8Slice("a[%"), VARCHAR),
                        new Constant(utf8Slice("!"), createVarcharType(1)))));
    }
}
