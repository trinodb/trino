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
import java.util.function.UnaryOperator;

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
 * Pushes {@code LIKE} down for a constant pattern on a column known to be case-sensitive.
 */
public class RewriteLikeWithCaseSensitivity
        implements ConnectorExpressionRule<Call, ParameterizedExpression>
{
    private static final Capture<Variable> LIKE_VALUE = newCapture();
    private static final Capture<Constant> LIKE_PATTERN = newCapture();
    private static final Pattern<Call> PATTERN = call()
            .with(functionName().equalTo(LIKE_FUNCTION_NAME))
            .with(type().equalTo(BOOLEAN))
            .with(argumentCount().equalTo(2))
            .with(argument(0).matching(variable().with(type().matching(VarcharType.class::isInstance)).capturedAs(LIKE_VALUE)))
            .with(argument(1).matching(constant().with(type().matching(VarcharType.class::isInstance)).capturedAs(LIKE_PATTERN)));

    private final UnaryOperator<String> patternTranslator;
    private final Optional<Character> escape;

    /**
     * @param patternTranslator converts a Trino pattern to the remote {@code LIKE} dialect
     * @param escape escape character of the translated pattern, sent as {@code ESCAPE} when the translated pattern contains it
     */
    public RewriteLikeWithCaseSensitivity(UnaryOperator<String> patternTranslator, Optional<Character> escape)
    {
        this.patternTranslator = requireNonNull(patternTranslator, "patternTranslator is null");
        this.escape = requireNonNull(escape, "escape is null");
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
        if (!(captures.get(LIKE_PATTERN).getValue() instanceof Slice likePattern)) {
            return Optional.empty();
        }

        String translatedPattern = patternTranslator.apply(likePattern.toStringUtf8());
        // ESCAPE adds a query parameter, so it is sent only when the translated pattern needs it
        Optional<Character> remoteEscape = escape.filter(character -> translatedPattern.indexOf(character) >= 0);
        return context.defaultRewrite(likeValue).flatMap(value ->
                context.defaultRewrite(new Constant(utf8Slice(translatedPattern), createVarcharType(translatedPattern.length()))).flatMap(pattern -> {
                    if (remoteEscape.isEmpty()) {
                        return Optional.of(new ParameterizedExpression(
                                format("%s LIKE %s", value.expression(), pattern.expression()),
                                ImmutableList.<QueryParameter>builder()
                                        .addAll(value.parameters())
                                        .addAll(pattern.parameters())
                                        .build()));
                    }
                    return context.defaultRewrite(new Constant(utf8Slice(remoteEscape.get().toString()), createVarcharType(1))).map(escapeCharacter ->
                            new ParameterizedExpression(
                                    format("%s LIKE %s ESCAPE %s", value.expression(), pattern.expression(), escapeCharacter.expression()),
                                    ImmutableList.<QueryParameter>builder()
                                            .addAll(value.parameters())
                                            .addAll(pattern.parameters())
                                            .addAll(escapeCharacter.parameters())
                                            .build()));
                }));
    }
}
