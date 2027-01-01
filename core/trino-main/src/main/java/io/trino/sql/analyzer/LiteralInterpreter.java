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
package io.trino.sql.analyzer;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.cache.CacheUtils;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.sql.InterpretedFunctionInvoker;
import io.trino.sql.PlannerContext;
import io.trino.sql.tree.BinaryLiteral;
import io.trino.sql.tree.BooleanLiteral;
import io.trino.sql.tree.CompositeIntervalQualifier;
import io.trino.sql.tree.DecimalLiteral;
import io.trino.sql.tree.DoubleLiteral;
import io.trino.sql.tree.GenericLiteral;
import io.trino.sql.tree.IntervalField;
import io.trino.sql.tree.IntervalLiteral;
import io.trino.sql.tree.Literal;
import io.trino.sql.tree.LongLiteral;
import io.trino.sql.tree.NullLiteral;
import io.trino.sql.tree.SimpleIntervalQualifier;
import io.trino.sql.tree.StringLiteral;
import io.trino.type.IntervalDayTimeType;
import io.trino.type.IntervalYearMonthType;
import io.trino.type.LongInterval;

import java.util.Optional;
import java.util.function.Function;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.DateTimes.parseTime;
import static io.trino.type.DateTimes.parseTimeWithTimeZone;
import static io.trino.type.DateTimes.parseTimestamp;
import static io.trino.type.DateTimes.parseTimestampWithTimeZone;
import static io.trino.type.IntervalCasts.checkLeadingFieldPrecision;
import static io.trino.type.IntervalCasts.roundToLongInterval;
import static io.trino.type.IntervalCasts.roundToShortInterval;
import static io.trino.type.JsonType.JSON;
import static io.trino.util.DateTimeUtils.parseDayTimeIntervalToPicos;
import static io.trino.util.DateTimeUtils.parseYearMonthInterval;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public final class LiteralInterpreter
{
    private final PlannerContext plannerContext;
    private final Session session;
    private final ConnectorSession connectorSession;
    private final InterpretedFunctionInvoker functionInvoker;

    private final Cache<Type, Function<GenericLiteral, Object>> genericLiteralEvaluatorCache = buildNonEvictableCache(CacheBuilder.newBuilder().maximumSize(1000));

    public LiteralInterpreter(PlannerContext plannerContext, Session session)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.session = requireNonNull(session, "session is null");
        this.connectorSession = session.toConnectorSession();
        this.functionInvoker = new InterpretedFunctionInvoker(plannerContext.getFunctionManager());
    }

    public Object evaluate(Literal node, Type type)
    {
        return new LiteralEvaluator(type).process(node);
    }

    private class LiteralEvaluator
    {
        private final Type type;

        private LiteralEvaluator(Type type)
        {
            this.type = requireNonNull(type, "type is null");
        }

        private Object process(Literal node)
        {
            return switch (node) {
                case BooleanLiteral literal -> literal.getValue();
                case LongLiteral literal -> literal.getParsedValue();
                case DoubleLiteral literal -> literal.getValue();
                case DecimalLiteral literal -> Decimals.parse(literal.getValue()).getObject();
                case StringLiteral literal -> utf8Slice(literal.getValue());
                case BinaryLiteral literal -> Slices.wrappedBuffer(literal.getValue());
                case GenericLiteral literal -> evaluateGenericLiteral(literal);
                case IntervalLiteral literal -> evaluateIntervalLiteral(literal);
                case NullLiteral _ -> null;
            };
        }

        private Object evaluateGenericLiteral(GenericLiteral node)
        {
            return switch (type) {
                case TimeType _ -> parseTime(node.getValue());
                case TimeWithTimeZoneType value -> parseTimeWithTimeZone(value.getPrecision(), node.getValue());
                case TimestampType value -> parseTimestamp(value.getPrecision(), node.getValue());
                case TimestampWithTimeZoneType value -> parseTimestampWithTimeZone(value.getPrecision(), node.getValue());
                default -> {
                    Function<GenericLiteral, Object> evaluator = CacheUtils.uncheckedCacheGet(genericLiteralEvaluatorCache, type, () -> {
                        boolean isJson = JSON.equals(type);
                        ResolvedFunction resolvedFunction;
                        if (isJson) {
                            resolvedFunction = plannerContext.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "json_parse", ImmutableList.of(VARCHAR));
                        }
                        else {
                            resolvedFunction = plannerContext.getMetadata().getCoercion(getCharVarcharCoercion(session), VARCHAR, type);
                        }
                        return evaluatedNode -> functionInvoker.invoke(resolvedFunction, connectorSession, ImmutableList.of(utf8Slice(evaluatedNode.getValue())));
                    });
                    yield evaluator.apply(node);
                }
            };
        }

        private Object evaluateIntervalLiteral(IntervalLiteral node)
        {
            IntervalField start = switch (node.qualifier()) {
                case SimpleIntervalQualifier simple -> simple.getField();
                case CompositeIntervalQualifier composite -> composite.getFrom();
            };

            Optional<IntervalField> end = switch (node.qualifier()) {
                case SimpleIntervalQualifier _ -> Optional.empty();
                case CompositeIntervalQualifier composite -> Optional.of(composite.getTo());
            };

            int sign = node.getSign().multiplier();
            // Enforce leading precision after rounding, including a carry into the leading field.
            switch (type) {
                case IntervalDayTimeType intervalType -> {
                    long[] picos = parseDayTimeIntervalToPicos(node.getValue(), intervalType.getStartField(), intervalType.getEndField(), intervalType.getFractionalPrecision(), sign);
                    if (intervalType.isShort()) {
                        long value = roundToShortInterval(picos[0], picos[1], intervalType.getFractionalPrecision());
                        checkLeadingFieldPrecision(value, type);
                        return value;
                    }
                    LongInterval value = roundToLongInterval(picos[0], picos[1], intervalType.getFractionalPrecision());
                    checkLeadingFieldPrecision(value.getMicros(), value.getPicosOfMicro(), type);
                    return value;
                }
                case IntervalYearMonthType _ -> {
                    long value = sign * parseYearMonthInterval(node.getValue(), start, end);
                    checkLeadingFieldPrecision(value, type);
                    // Negating the minimum value does not fit the type
                    try {
                        return (long) toIntExact(value);
                    }
                    catch (ArithmeticException e) {
                        throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Value out of range for an interval: " + value, e);
                    }
                }
                default -> throw new UnsupportedOperationException("Unhandled interval type: " + type);
            }
        }
    }
}
