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
import io.airlift.slice.Slice;
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.plugin.base.expression.ConnectorExpressionRule;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.QueryParameter;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.VarcharType;

import java.util.Optional;
import java.util.function.BinaryOperator;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.matching.Capture.newCapture;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.argument;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.argumentCount;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.call;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.constant;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.functionName;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.type;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.variable;
import static io.trino.plugin.jdbc.CaseSensitivity.CASE_INSENSITIVE;
import static io.trino.spi.expression.StandardFunctions.LIKE_FUNCTION_NAME;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

/**
 * Pushes {@code LIKE ... ESCAPE} down for a constant pattern and escape character on a column known to be case-sensitive.
 */
public class RewriteLikeEscapeWithCaseSensitivity
        implements ConnectorExpressionRule<Call, ParameterizedExpression>
{
    private static final Capture<Variable> LIKE_VALUE = newCapture();
    private static final Capture<Constant> LIKE_PATTERN = newCapture();
    private static final Capture<Constant> LIKE_ESCAPE = newCapture();
    private static final Pattern<Call> PATTERN = call()
            .with(functionName().equalTo(LIKE_FUNCTION_NAME))
            .with(type().equalTo(BOOLEAN))
            .with(argumentCount().equalTo(3))
            .with(argument(0).matching(variable().with(type().matching(VarcharType.class::isInstance)).capturedAs(LIKE_VALUE)))
            .with(argument(1).matching(constant().with(type().matching(VarcharType.class::isInstance)).capturedAs(LIKE_PATTERN)))
            .with(argument(2).matching(constant().with(type().matching(VarcharType.class::isInstance)).capturedAs(LIKE_ESCAPE)));

    private final BinaryOperator<String> patternTranslator;

    /**
     * @param patternTranslator converts a Trino pattern, given with its escape character, to the remote {@code LIKE} dialect with the same escape character
     */
    public RewriteLikeEscapeWithCaseSensitivity(BinaryOperator<String> patternTranslator)
    {
        this.patternTranslator = requireNonNull(patternTranslator, "patternTranslator is null");
    }

    @Override
    public Pattern<Call> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Optional<ParameterizedExpression> rewrite(Call expression, Captures captures, RewriteContext<ParameterizedExpression> context)
    {
        Variable likeValue = captures.get(LIKE_VALUE);
        JdbcColumnHandle columnHandle = (JdbcColumnHandle) context.getAssignment(likeValue.getName());
        if (columnHandle.getJdbcTypeHandle().caseSensitivity().orElse(CASE_INSENSITIVE) == CASE_INSENSITIVE) {
            return Optional.empty();
        }
        Constant likeEscape = captures.get(LIKE_ESCAPE);
        if (!(captures.get(LIKE_PATTERN).getValue() instanceof Slice likePattern && likeEscape.getValue() instanceof Slice escapeCharacter)) {
            return Optional.empty();
        }

        String translatedPattern = patternTranslator.apply(likePattern.toStringUtf8(), escapeCharacter.toStringUtf8());
        return context.defaultRewrite(likeValue).flatMap(value ->
                context.defaultRewrite(new Constant(utf8Slice(translatedPattern), createVarcharType(translatedPattern.length()))).flatMap(pattern ->
                        context.defaultRewrite(likeEscape).map(escape ->
                                new ParameterizedExpression(
                                        format("%s LIKE %s ESCAPE %s", value.expression(), pattern.expression(), escape.expression()),
                                        ImmutableList.<QueryParameter>builder()
                                                .addAll(value.parameters())
                                                .addAll(pattern.parameters())
                                                .addAll(escape.parameters())
                                                .build()))));
    }
}
