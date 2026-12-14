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
import io.trino.Session;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.FunctionKind;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimeZoneNotSupportedException;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Array;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.NodeRef;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.WhenClause;
import io.trino.type.IntervalDayTimeType;
import io.trino.type.IntervalYearMonthType;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.operator.scalar.timestamptz.CurrentTimestamp.CURRENT_TIMESTAMP_FUNCTION_NAME;
import static io.trino.spi.function.FunctionKind.SCALAR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateTimeEncoding.unpackZoneKey;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.TypeUtils.containsTimestampWithTimeZone;
import static java.util.Objects.requireNonNull;

/// Zones of `timestamp with time zone` values that are known at planning time. An expression has a
/// known zone when every `timestamp with time zone` value it produces, nested in a row, array or map
/// or not, is in that zone. Many functions produce the session zone or a zone given as a constant.
///
/// A row whose fields are in different zones has an unknown zone, and so do the fields taken out of it.
///
/// Each rule mirrors the implementation of what it describes, and anything without a rule has an
/// unknown zone.
public final class StaticTimeZones
{
    private StaticTimeZones() {}

    private static final Zone NONE = new Zone.None();
    private static final Zone UNKNOWN = new Zone.Unknown();

    /// Zones of `expression` and of each of its subexpressions, given the zones of the symbols it
    /// references. `inputZones` is called only for symbols holding `timestamp with time zone` values.
    public static Map<NodeRef<Expression>, Zone> derive(Session session, Expression expression, Function<Symbol, Zone> inputZones)
    {
        ExpressionVisitor visitor = new ExpressionVisitor(session);
        visitor.process(expression, inputZones);
        return visitor.zones;
    }

    /// Derives the zone of an expression and of each of its subexpressions from the zones of the symbols they reference
    private static final class ExpressionVisitor
    {
        private final Session session;
        private final Map<NodeRef<Expression>, Zone> zones = new HashMap<>();

        ExpressionVisitor(Session session)
        {
            this.session = requireNonNull(session, "session is null");
        }

        /// Zone of `expression`, with `scope` giving the zones of the symbols it references
        public Zone process(Expression expression, Function<Symbol, Zone> scope)
        {
            Zone zone = visit(expression, scope);
            if (!containsTimestampWithTimeZone(expression.type())) {
                zone = NONE;
            }
            // merge in case an expression appears more than once in the tree
            zones.merge(NodeRef.of(expression), zone, Zone::merge);
            return zone;
        }

        private Zone visit(Expression expression, Function<Symbol, Zone> scope)
        {
            return switch (expression) {
                case Array array -> visitArray(array, scope);
                case Bind bind -> visitBind(bind, scope);
                case Call call -> visitCall(call, scope);
                case Case caseExpression -> visitCase(caseExpression, scope);
                case Cast cast -> visitCast(cast, scope);
                case Coalesce coalesce -> visitCoalesce(coalesce, scope);
                case Constant constant -> visitConstant(constant);
                case FieldReference fieldReference -> visitFieldReference(fieldReference, scope);
                case In in -> visitIn(in, scope);
                case IsNull isNull -> visitIsNull(isNull, scope);
                case Lambda lambda -> visitLambda(lambda, scope);
                case Let let -> visitLet(let, scope);
                case Logical logical -> visitLogical(logical, scope);
                case Match match -> visitMatch(match, scope);
                case Reference reference -> visitReference(reference, scope);
                case Row row -> visitRow(row, scope);
            };
        }

        private Zone visitArray(Array array, Function<Symbol, Zone> scope)
        {
            return merge(processAll(array.elements(), scope));
        }

        private Zone visitBind(Bind bind, Function<Symbol, Zone> scope)
        {
            processAll(bind.values(), scope);
            process(bind.function(), scope);
            return UNKNOWN;
        }

        private Zone visitCall(Call call, Function<Symbol, Zone> scope)
        {
            List<Zone> argumentZones = processAll(call.arguments(), scope);
            return functionZone(session, call.function(), call.arguments(), argumentZones);
        }

        private Zone visitCase(Case caseExpression, Function<Symbol, Zone> scope)
        {
            Zone zone = process(caseExpression.defaultValue(), scope);
            for (WhenClause whenClause : caseExpression.whenClauses()) {
                process(whenClause.operand(), scope);
                zone = zone.merge(process(whenClause.result(), scope));
            }
            return zone;
        }

        private Zone visitCast(Cast cast, Function<Symbol, Zone> scope)
        {
            Zone sourceZone = process(cast.expression(), scope);
            return castZone(cast.expression().type(), cast.type(), sourceZone);
        }

        /// A cast keeps the zone of the `timestamp with time zone` values it takes, and gives the ones it
        /// makes of a `timestamp` or a `date` the session zone, see TimestampToTimestampWithTimeZoneCast
        /// and DateToTimestampWithTimeZoneCast
        private Zone castZone(Type source, Type target, Zone sourceZone)
        {
            return switch (target) {
                case TimestampWithTimeZoneType _ -> switch (source) {
                    case TimestampWithTimeZoneType _ -> sourceZone;
                    case TimestampType _, DateType _ -> new Zone.Known(session.getTimeZoneKey());
                    default -> UNKNOWN;
                };
                case RowType targetRow when source instanceof RowType sourceRow && sourceRow.getFields().size() == targetRow.getFields().size() -> {
                    Zone zone = NONE;
                    for (int field = 0; field < targetRow.getFields().size(); field++) {
                        zone = zone.merge(castZone(sourceRow.getFields().get(field).getType(), targetRow.getFields().get(field).getType(), sourceZone));
                    }
                    yield zone;
                }
                case ArrayType targetArray when source instanceof ArrayType sourceArray -> castZone(sourceArray.getElementType(), targetArray.getElementType(), sourceZone);
                case MapType targetMap when source instanceof MapType sourceMap -> castZone(sourceMap.getKeyType(), targetMap.getKeyType(), sourceZone)
                        .merge(castZone(sourceMap.getValueType(), targetMap.getValueType(), sourceZone));
                default -> containsTimestampWithTimeZone(target) ? UNKNOWN : NONE;
            };
        }

        private Zone visitCoalesce(Coalesce coalesce, Function<Symbol, Zone> scope)
        {
            return merge(processAll(coalesce.operands(), scope));
        }

        private Zone visitConstant(Constant constant)
        {
            if (constant.value() == null) {
                return NONE;
            }
            if (!(constant.type() instanceof TimestampWithTimeZoneType)) {
                // A row, array or map value
                return UNKNOWN;
            }
            return switch (constant.value()) {
                case Long packedEpochMillis -> new Zone.Known(unpackZoneKey(packedEpochMillis));
                case LongTimestampWithTimeZone timestamp -> new Zone.Known(getTimeZoneKey(timestamp.getTimeZoneKey()));
                default -> throw new IllegalArgumentException("Unexpected value of %s: %s".formatted(constant.type(), constant.value().getClass().getName()));
            };
        }

        private Zone visitFieldReference(FieldReference fieldReference, Function<Symbol, Zone> scope)
        {
            return process(fieldReference.base(), scope);
        }

        private Zone visitIn(In in, Function<Symbol, Zone> scope)
        {
            process(in.value(), scope);
            processAll(in.valueList(), scope);
            return UNKNOWN;
        }

        private Zone visitIsNull(IsNull isNull, Function<Symbol, Zone> scope)
        {
            process(isNull.value(), scope);
            return UNKNOWN;
        }

        private Zone visitLambda(Lambda lambda, Function<Symbol, Zone> scope)
        {
            process(lambda.body(), symbol -> lambda.arguments().contains(symbol) ? UNKNOWN : scope.apply(symbol));
            return UNKNOWN;
        }

        private Zone visitLet(Let let, Function<Symbol, Zone> scope)
        {
            Zone valueZone = process(let.value(), scope);
            return process(let.body(), symbol -> symbol.equals(let.name()) ? valueZone : scope.apply(symbol));
        }

        private Zone visitLogical(Logical logical, Function<Symbol, Zone> scope)
        {
            processAll(logical.terms(), scope);
            return UNKNOWN;
        }

        private Zone visitMatch(Match match, Function<Symbol, Zone> scope)
        {
            process(match.operand(), scope);
            Zone zone = process(match.defaultValue(), scope);
            for (MatchClause clause : match.clauses()) {
                process(clause.predicate(), scope);
                zone = zone.merge(process(clause.result(), scope));
            }
            return zone;
        }

        private Zone visitReference(Reference reference, Function<Symbol, Zone> scope)
        {
            if (!containsTimestampWithTimeZone(reference.type())) {
                return NONE;
            }
            return scope.apply(Symbol.from(reference));
        }

        private Zone visitRow(Row row, Function<Symbol, Zone> scope)
        {
            return merge(processAll(row.items(), scope));
        }

        private List<Zone> processAll(List<Expression> expressions, Function<Symbol, Zone> scope)
        {
            return expressions.stream()
                    .map(expression -> process(expression, scope))
                    .collect(toImmutableList());
        }
    }

    /// Zone of the values a built-in function returns, given the zones of its arguments. Plugins can add
    /// functions to the built-in schema under the same names, so each rule matches the kind, argument
    /// types and return type of the function it mirrors.
    private static Zone functionZone(Session session, ResolvedFunction function, List<Expression> arguments, List<Zone> argumentZones)
    {
        if (!isBuiltinFunctionName(function.name())) {
            return UNKNOWN;
        }
        FunctionKind kind = function.functionKind();
        List<Type> argumentTypes = function.signature().getArgumentTypes();
        Type returnType = function.signature().getReturnType();
        return switch (function.name().functionName()) {
            // See AtTimeZone
            case "at_timezone" -> {
                if (kind == SCALAR
                        && argumentTypes.size() == 2
                        && argumentTypes.get(0) instanceof TimestampWithTimeZoneType
                        && argumentTypes.get(1) instanceof VarcharType
                        && returnType.equals(argumentTypes.get(0))) {
                    yield zoneOfId(arguments.get(1));
                }
                yield UNKNOWN;
            }
            // See WithTimeZone
            case "with_timezone" -> {
                if (kind == SCALAR
                        && argumentTypes.size() == 2
                        && argumentTypes.get(0) instanceof TimestampType timestampType
                        && argumentTypes.get(1) instanceof VarcharType
                        && returnType.equals(createTimestampWithTimeZoneType(timestampType.getPrecision()))) {
                    yield zoneOfId(arguments.get(1));
                }
                yield UNKNOWN;
            }
            // See DateTimeFunctions#fromUnixTime
            case "from_unixtime" -> {
                if (kind == SCALAR && argumentTypes.equals(List.of(DOUBLE)) && returnType.equals(TIMESTAMP_TZ_MILLIS)) {
                    yield new Zone.Known(session.getTimeZoneKey());
                }
                if (kind == SCALAR
                        && argumentTypes.size() == 2
                        && argumentTypes.get(0) == DOUBLE
                        && argumentTypes.get(1) instanceof VarcharType
                        && returnType.equals(TIMESTAMP_TZ_MILLIS)) {
                    yield zoneOfId(arguments.get(1));
                }
                yield UNKNOWN;
            }
            // See CurrentTimestamp, whose argument is a dummy of the result type
            case CURRENT_TIMESTAMP_FUNCTION_NAME -> {
                if (kind == SCALAR
                        && argumentTypes.size() == 1
                        && argumentTypes.get(0) instanceof TimestampWithTimeZoneType
                        && returnType.equals(argumentTypes.get(0))) {
                    yield new Zone.Known(session.getTimeZoneKey());
                }
                yield UNKNOWN;
            }
            // See DateTimeFunctions#now
            case "now" -> {
                if (kind == SCALAR && argumentTypes.isEmpty() && returnType.equals(TIMESTAMP_TZ_MILLIS)) {
                    yield new Zone.Known(session.getTimeZoneKey());
                }
                yield UNKNOWN;
            }
            // See timestamptz.DateTrunc
            case "date_trunc" -> {
                if (kind == SCALAR
                        && argumentTypes.size() == 2
                        && argumentTypes.get(0) instanceof VarcharType
                        && argumentTypes.get(1) instanceof TimestampWithTimeZoneType
                        && returnType.equals(argumentTypes.get(1))) {
                    yield argumentZones.get(1);
                }
                yield UNKNOWN;
            }
            // See timestamptz.DateAdd
            case "date_add" -> {
                if (kind == SCALAR
                        && argumentTypes.size() == 3
                        && argumentTypes.get(0) instanceof VarcharType
                        && argumentTypes.get(1) == BIGINT
                        && argumentTypes.get(2) instanceof TimestampWithTimeZoneType
                        && returnType.equals(argumentTypes.get(2))) {
                    yield argumentZones.get(2);
                }
                yield UNKNOWN;
            }
            // See TimestampWithTimeZoneOperators, whose result for a day to second interval can have a higher precision
            case "$operator$add" -> {
                if (kind == SCALAR && argumentTypes.size() == 2 && returnType instanceof TimestampWithTimeZoneType) {
                    if (argumentTypes.get(0) instanceof TimestampWithTimeZoneType && isInterval(argumentTypes.get(1))) {
                        yield argumentZones.get(0);
                    }
                    if (isInterval(argumentTypes.get(0)) && argumentTypes.get(1) instanceof TimestampWithTimeZoneType) {
                        yield argumentZones.get(1);
                    }
                }
                yield UNKNOWN;
            }
            case "$operator$subtract" -> {
                if (kind == SCALAR
                        && argumentTypes.size() == 2
                        && argumentTypes.get(0) instanceof TimestampWithTimeZoneType
                        && isInterval(argumentTypes.get(1))
                        && returnType instanceof TimestampWithTimeZoneType) {
                    yield argumentZones.get(0);
                }
                yield UNKNOWN;
            }
            // See ArraySubscriptOperator, ArrayElementAtFunction, MapSubscriptOperator and MapElementAtFunction
            case "$operator$subscript", "element_at" -> {
                if (kind == SCALAR && argumentTypes.size() == 2) {
                    boolean arrayElement = argumentTypes.get(0) instanceof ArrayType arrayType
                            && argumentTypes.get(1) == BIGINT
                            && returnType.equals(arrayType.getElementType());
                    boolean mapValue = argumentTypes.get(0) instanceof MapType mapType
                            && argumentTypes.get(1).equals(mapType.getKeyType())
                            && returnType.equals(mapType.getValueType());
                    if (arrayElement || mapValue) {
                        yield argumentZones.get(0);
                    }
                }
                yield UNKNOWN;
            }
            // See MapConstructor
            case "map" -> {
                if (kind == SCALAR
                        && argumentTypes.size() == 2
                        && argumentTypes.get(0) instanceof ArrayType keysType
                        && argumentTypes.get(1) instanceof ArrayType valuesType
                        && returnType instanceof MapType mapType
                        && mapType.getKeyType().equals(keysType.getElementType())
                        && mapType.getValueType().equals(valuesType.getElementType())) {
                    yield argumentZones.get(0).merge(argumentZones.get(1));
                }
                yield UNKNOWN;
            }
            default -> UNKNOWN;
        };
    }

    private static boolean isInterval(Type type)
    {
        return type instanceof IntervalDayTimeType || type instanceof IntervalYearMonthType;
    }

    private static Zone merge(List<Zone> zones)
    {
        return zones.stream()
                .reduce(NONE, Zone::merge);
    }

    /// A zone id given as a varchar constant, resolved as the functions taking it do
    private static Zone zoneOfId(Expression zoneId)
    {
        if (!(zoneId instanceof Constant(VarcharType _, Slice id))) {
            return UNKNOWN;
        }
        try {
            return new Zone.Known(getTimeZoneKey(id.toStringUtf8()));
        }
        catch (TimeZoneNotSupportedException | IllegalArgumentException _) {
            // An id the function fails on when it runs must not fail planning
            return UNKNOWN;
        }
    }

    /// What is known of the zone of the values of an expression or a symbol. Merging joins two
    /// descriptions of the same values, such as the branches of a CASE.
    public sealed interface Zone
    {
        /// No `timestamp with time zone` value, as of a type without one or of only nulls, which any zone describes
        record None()
                implements Zone {}

        record Known(TimeZoneKey zone)
                implements Zone
        {
            public Known
            {
                requireNonNull(zone, "zone is null");
            }
        }

        record Unknown()
                implements Zone {}

        static Zone of(Optional<TimeZoneKey> zone)
        {
            return zone.<Zone>map(Known::new).orElse(UNKNOWN);
        }

        default Zone merge(Zone other)
        {
            return switch (this) {
                case None() -> other;
                case Known _ -> switch (other) {
                    case None() -> this;
                    case Known _ -> equals(other) ? this : UNKNOWN;
                    case Unknown() -> UNKNOWN;
                };
                case Unknown() -> UNKNOWN;
            };
        }
    }
}
