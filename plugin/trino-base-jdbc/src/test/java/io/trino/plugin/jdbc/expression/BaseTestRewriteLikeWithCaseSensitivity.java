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

import com.google.common.collect.ImmutableList;
import io.trino.matching.Captures;
import io.trino.matching.MatchCursor;
import io.trino.plugin.base.expression.ConnectorExpressionRule;
import io.trino.plugin.jdbc.CaseSensitivity;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.QueryParameter;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.Variable;

import java.sql.Types;
import java.util.Map;
import java.util.Optional;

import static io.trino.plugin.jdbc.CaseSensitivity.CASE_INSENSITIVE;
import static io.trino.plugin.jdbc.CaseSensitivity.CASE_SENSITIVE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

public abstract class BaseTestRewriteLikeWithCaseSensitivity
{
    protected abstract ConnectorExpressionRule<Call, ParameterizedExpression> getRewrite();

    protected Optional<ParameterizedExpression> apply(Call expression)
    {
        return apply(getRewrite(), expression);
    }

    protected Optional<ParameterizedExpression> apply(ConnectorExpressionRule<Call, ParameterizedExpression> rewrite, Call expression)
    {
        MatchCursor cursor = rewrite.getPattern().matchCursor(expression);
        if (!cursor.matches()) {
            return Optional.empty();
        }
        Captures captures = cursor.current();
        assertThat(cursor.matches()).isFalse();

        return rewrite.rewrite(expression, captures, new ConnectorExpressionRule.RewriteContext<>()
        {
            @Override
            public Map<String, ColumnHandle> getAssignments()
            {
                return Map.of(
                        "case_insensitive_value", varcharColumn("case_insensitive_value", Optional.of(CASE_INSENSITIVE)),
                        "case_sensitive_value", varcharColumn("case_sensitive_value", Optional.of(CASE_SENSITIVE)),
                        "unknown_case_sensitivity_value", varcharColumn("unknown_case_sensitivity_value", Optional.empty()));
            }

            @Override
            public ConnectorSession getSession()
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public Optional<ParameterizedExpression> defaultRewrite(ConnectorExpression expression)
            {
                if (expression instanceof Variable variable) {
                    String name = variable.getName();
                    return Optional.of(new ParameterizedExpression("\"" + name.replace("\"", "\"\"") + "\"", ImmutableList.of(new QueryParameter(expression.getType(), Optional.of(name)))));
                }
                if (expression instanceof Constant constant) {
                    return Optional.of(new ParameterizedExpression("?", ImmutableList.of(new QueryParameter(constant.getType(), Optional.of(constant.getValue())))));
                }
                return Optional.of(new ParameterizedExpression("remote_function()", ImmutableList.of()));
            }
        });
    }

    private static JdbcColumnHandle varcharColumn(String name, Optional<CaseSensitivity> caseSensitivity)
    {
        return new JdbcColumnHandle(name, new JdbcTypeHandle(Types.VARCHAR, Optional.of("varchar"), Optional.of(10), Optional.empty(), Optional.empty(), caseSensitivity), VARCHAR);
    }

    protected void assertNoRewrite(Call expression)
    {
        Optional<ParameterizedExpression> rewritten = apply(expression);
        assertThat(rewritten).isEmpty();
    }
}
