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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Array;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.NodeRef;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.ir.optimizer.IrExpressionEvaluator;
import io.trino.sql.planner.StaticTimeZones.Zone;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.operator.scalar.timestamptz.CurrentTimestamp.CURRENT_TIMESTAMP_FUNCTION_NAME;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.SUBSCRIPT;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateTimeEncoding.unpackZoneKey;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.type.IntervalDayTimeType.INTERVAL_DAY_TIME;
import static io.trino.type.IntervalYearMonthType.INTERVAL_YEAR_MONTH;
import static org.assertj.core.api.Assertions.assertThat;

final class TestStaticTimeZones
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final Session SESSION = testSession();
    private static final TimeZoneKey SESSION_ZONE = SESSION.getTimeZoneKey();
    private static final TimeZoneKey WARSAW = getTimeZoneKey("Europe/Warsaw");
    private static final TimeZoneKey TOKYO = getTimeZoneKey("Asia/Tokyo");

    private static final Type TIMESTAMP_TZ_MICROS = createTimestampWithTimeZoneType(6);

    private static final Reference WARSAW_TS = new Reference(TIMESTAMP_TZ_MILLIS, "warsaw_ts");
    private static final Reference WARSAW_TS_MICROS = new Reference(TIMESTAMP_TZ_MICROS, "warsaw_ts_micros");
    private static final Reference UTC_TS = new Reference(TIMESTAMP_TZ_MILLIS, "utc_ts");
    private static final Reference UNKNOWN_TS = new Reference(TIMESTAMP_TZ_MILLIS, "unknown_ts");
    private static final Reference TS = new Reference(createTimestampType(3), "ts");
    private static final Reference VARCHAR_VALUE = new Reference(VARCHAR, "v");
    private static final Reference BIGINT_VALUE = new Reference(BIGINT, "k");
    private static final Reference DOUBLE_VALUE = new Reference(DOUBLE, "d");
    private static final Reference CONDITION = new Reference(BOOLEAN, "c");

    private static final Map<Symbol, TimeZoneKey> INPUT_ZONES = ImmutableMap.of(
            Symbol.from(WARSAW_TS), WARSAW,
            Symbol.from(WARSAW_TS_MICROS), WARSAW,
            Symbol.from(UTC_TS), UTC_KEY);

    private static final long EPOCH_MILLIS = 1_588_336_496_789L;

    /// Values of the symbols the expressions reference, in the zones [#INPUT_ZONES] gives them
    private static final Map<String, Object> INPUT_VALUES = ImmutableMap.<String, Object>builder()
            .put(WARSAW_TS.name(), packDateTimeWithZone(EPOCH_MILLIS, WARSAW))
            .put(WARSAW_TS_MICROS.name(), LongTimestampWithTimeZone.fromEpochMillisAndFraction(EPOCH_MILLIS, 456_000_000, WARSAW))
            .put(UTC_TS.name(), packDateTimeWithZone(EPOCH_MILLIS, UTC_KEY))
            .put(UNKNOWN_TS.name(), packDateTimeWithZone(EPOCH_MILLIS, getTimeZoneKey("America/New_York")))
            .put(TS.name(), EPOCH_MILLIS * 1000)
            .put("date", 18_383L)
            .put(VARCHAR_VALUE.name(), utf8Slice("value"))
            .put(BIGINT_VALUE.name(), 2L)
            .put(DOUBLE_VALUE.name(), 1.5e9)
            .put(CONDITION.name(), true)
            .put("day_to_second", 86_400_000_000L)
            .put("year_to_month", 1L)
            .buildOrThrow();

    private static final IrExpressionEvaluator EVALUATOR = new IrExpressionEvaluator(PLANNER_CONTEXT);

    @Test
    void testReference()
    {
        assertZone(WARSAW_TS, WARSAW);
        assertZone(UTC_TS, UTC_KEY);
        assertUnknownZone(UNKNOWN_TS);
    }

    @Test
    void testAtTimeZone()
    {
        assertZone(call("at_timezone", UNKNOWN_TS, varchar("Asia/Tokyo")), TOKYO);
        assertZone(call("at_timezone", WARSAW_TS_MICROS, varchar("Asia/Tokyo")), TOKYO);
        assertZone(call("at_timezone", WARSAW_TS, varchar("+05:00")), getTimeZoneKey("+05:00"));
        // variable zone
        assertUnknownZone(call("at_timezone", WARSAW_TS, VARCHAR_VALUE));
        // invalid zone ID
        assertUnknownZone(call("at_timezone", WARSAW_TS, varchar("")));
        assertUnknownZone(call("at_timezone", WARSAW_TS, varchar("No/Such_Zone")));
        assertUnknownZone(call("at_timezone", WARSAW_TS, new Constant(VARCHAR, null)));
    }

    @Test
    void testWithTimeZone()
    {
        assertZone(call("with_timezone", TS, varchar("Asia/Tokyo")), TOKYO);
        // variable zone
        assertUnknownZone(call("with_timezone", TS, VARCHAR_VALUE));
        // invalid zone ID
        assertUnknownZone(call("with_timezone", TS, varchar("")));
        assertUnknownZone(call("with_timezone", TS, varchar("No/Such_Zone")));
    }

    @Test
    void testCast()
    {
        assertZone(new Cast(TS, TIMESTAMP_TZ_MILLIS), SESSION_ZONE);
        assertZone(new Cast(new Reference(DATE, "date"), TIMESTAMP_TZ_MILLIS), SESSION_ZONE);
        assertZone(new Cast(WARSAW_TS_MICROS, TIMESTAMP_TZ_MILLIS), WARSAW);
        assertUnknownZone(new Cast(UNKNOWN_TS, TIMESTAMP_TZ_MICROS));
        assertUnknownZone(new Cast(VARCHAR_VALUE, TIMESTAMP_TZ_MILLIS));
        assertNoneZone(new Cast(WARSAW_TS, VARCHAR));
    }

    @Test
    void testCastNested()
    {
        assertZone(new Cast(new Array(TS.type(), ImmutableList.of(TS)), new ArrayType(TIMESTAMP_TZ_MILLIS)), SESSION_ZONE);
        assertZone(
                new Cast(new Row(ImmutableList.of(BIGINT_VALUE, WARSAW_TS)), RowType.anonymous(ImmutableList.of(BIGINT, TIMESTAMP_TZ_MICROS))),
                WARSAW);
        assertZone(
                new Cast(
                        call("map", new Array(BIGINT, ImmutableList.of(BIGINT_VALUE)), new Array(TIMESTAMP_TZ_MILLIS, ImmutableList.of(WARSAW_TS))),
                        new MapType(BIGINT, TIMESTAMP_TZ_MICROS, PLANNER_CONTEXT.getTypeOperators())),
                WARSAW);
        assertUnknownZone(new Cast(new Row(ImmutableList.of(TS, WARSAW_TS)), RowType.anonymous(ImmutableList.of(TIMESTAMP_TZ_MILLIS, TIMESTAMP_TZ_MILLIS))));
        assertUnknownZone(new Cast(new Array(VARCHAR, ImmutableList.of(VARCHAR_VALUE)), new ArrayType(TIMESTAMP_TZ_MILLIS)));
    }

    @Test
    void testFromUnixtime()
    {
        assertZone(call("from_unixtime", DOUBLE_VALUE), SESSION_ZONE);
        assertZone(call("from_unixtime", DOUBLE_VALUE, varchar("Asia/Tokyo")), TOKYO);
        // variable zone
        assertUnknownZone(call("from_unixtime", DOUBLE_VALUE, VARCHAR_VALUE));
        // invalid zone ID
        assertUnknownZone(call("from_unixtime", DOUBLE_VALUE, varchar("")));
        assertUnknownZone(call("from_unixtime", DOUBLE_VALUE, varchar("No/Such_Zone")));
        // the zone given as an offset
        assertUnknownZone(call("from_unixtime", DOUBLE_VALUE, BIGINT_VALUE, BIGINT_VALUE));
    }

    @Test
    void testCurrentTimestamp()
    {
        assertZone(call("now"), SESSION_ZONE);

        Expression argument = new Constant(TIMESTAMP_TZ_MILLIS, null);
        Expression currentTimestamp = call(CURRENT_TIMESTAMP_FUNCTION_NAME, argument);
        assertThat(derive(currentTimestamp)).isEqualTo(ImmutableMap.of(
                NodeRef.of(currentTimestamp), new Zone.Known(SESSION_ZONE),
                NodeRef.of(argument), new Zone.None()));
    }

    @Test
    void testDateTrunc()
    {
        assertZone(call("date_trunc", varchar("day"), WARSAW_TS), WARSAW);
        assertUnknownZone(call("date_trunc", varchar("day"), UNKNOWN_TS));
    }

    @Test
    void testDateAdd()
    {
        assertZone(call("date_add", varchar("day"), BIGINT_VALUE, WARSAW_TS), WARSAW);
        assertUnknownZone(call("date_add", varchar("day"), BIGINT_VALUE, UNKNOWN_TS));
    }

    @Test
    void testAddInterval()
    {
        Reference dayToSecond = new Reference(INTERVAL_DAY_TIME, "day_to_second");
        Reference yearToMonth = new Reference(INTERVAL_YEAR_MONTH, "year_to_month");
        assertZone(operator(ADD, WARSAW_TS_MICROS, dayToSecond), WARSAW);
        assertZone(operator(ADD, dayToSecond, WARSAW_TS), WARSAW);
        assertZone(operator(ADD, WARSAW_TS, yearToMonth), WARSAW);
        assertZone(operator(ADD, yearToMonth, WARSAW_TS_MICROS), WARSAW);
        assertUnknownZone(operator(ADD, UNKNOWN_TS, dayToSecond));
    }

    @Test
    void testSubtractInterval()
    {
        assertZone(operator(SUBTRACT, WARSAW_TS_MICROS, new Reference(INTERVAL_DAY_TIME, "day_to_second")), WARSAW);
        assertZone(operator(SUBTRACT, WARSAW_TS, new Reference(INTERVAL_YEAR_MONTH, "year_to_month")), WARSAW);
        assertUnknownZone(operator(SUBTRACT, UNKNOWN_TS, new Reference(INTERVAL_DAY_TIME, "day_to_second")));
    }

    @Test
    void testOtherFunction()
    {
        assertUnknownZone(call("greatest", WARSAW_TS, WARSAW_TS));
    }

    @Test
    void testConstants()
    {
        assertZone(new Constant(TIMESTAMP_TZ_MILLIS, packDateTimeWithZone(0, TOKYO)), TOKYO);
        assertZone(new Constant(TIMESTAMP_TZ_MICROS, LongTimestampWithTimeZone.fromEpochMillisAndFraction(0, 0, TOKYO)), TOKYO);
        assertNoneZone(new Constant(TIMESTAMP_TZ_MILLIS, null));
        assertNoneZone(new Constant(BIGINT, 1L));
    }

    @Test
    void testCase()
    {
        assertZone(new Case(ImmutableList.of(new WhenClause(CONDITION, WARSAW_TS)), new Constant(TIMESTAMP_TZ_MILLIS, null)), WARSAW);
        assertZone(new Case(ImmutableList.of(new WhenClause(CONDITION, WARSAW_TS)), call("date_trunc", varchar("hour"), WARSAW_TS)), WARSAW);
        assertUnknownZone(new Case(ImmutableList.of(new WhenClause(CONDITION, WARSAW_TS)), UTC_TS));
        assertUnknownZone(new Case(ImmutableList.of(new WhenClause(CONDITION, WARSAW_TS)), UNKNOWN_TS));
    }

    @Test
    void testMatch()
    {
        Lambda predicate = new Lambda(ImmutableList.of(new Symbol(BIGINT, "operand")), CONDITION);
        assertZone(new Match(BIGINT_VALUE, ImmutableList.of(new MatchClause(predicate, WARSAW_TS)), call("date_trunc", varchar("hour"), WARSAW_TS)), WARSAW);
        assertUnknownZone(new Match(BIGINT_VALUE, ImmutableList.of(new MatchClause(predicate, WARSAW_TS)), UTC_TS));
    }

    @Test
    void testCoalesce()
    {
        assertZone(new Coalesce(ImmutableList.of(WARSAW_TS, call("date_trunc", varchar("hour"), WARSAW_TS))), WARSAW);
        assertUnknownZone(new Coalesce(ImmutableList.of(UTC_TS, WARSAW_TS)));
    }

    @Test
    void testNestedTypes()
    {
        Expression warsawRow = new Row(ImmutableList.of(BIGINT_VALUE, WARSAW_TS));
        assertZone(warsawRow, WARSAW);
        assertZone(new FieldReference(warsawRow, 1), WARSAW);
        Expression warsawArray = new Array(TIMESTAMP_TZ_MILLIS, ImmutableList.of(WARSAW_TS, call("date_trunc", varchar("day"), WARSAW_TS)));
        assertZone(warsawArray, WARSAW);
        assertZone(operator(SUBSCRIPT, warsawArray, BIGINT_VALUE), WARSAW);
        assertZone(call("element_at", warsawArray, BIGINT_VALUE), WARSAW);
        Expression warsawMap = call("map", new Array(BIGINT, ImmutableList.of(BIGINT_VALUE)), new Array(TIMESTAMP_TZ_MILLIS, ImmutableList.of(WARSAW_TS)));
        assertZone(warsawMap, WARSAW);
        assertZone(operator(SUBSCRIPT, warsawMap, BIGINT_VALUE), WARSAW);
        assertZone(call("element_at", warsawMap, BIGINT_VALUE), WARSAW);

        Expression mixedRow = new Row(ImmutableList.of(UTC_TS, WARSAW_TS));
        assertUnknownZone(mixedRow);
        assertUnknownZone(new FieldReference(mixedRow, 1));
        assertUnknownZone(new Array(TIMESTAMP_TZ_MILLIS, ImmutableList.of(UTC_TS, WARSAW_TS)));
        assertUnknownZone(new Constant(new ArrayType(TIMESTAMP_TZ_MILLIS), new LongArrayBlock(1, Optional.empty(), new long[] {packDateTimeWithZone(0, TOKYO)})));
    }

    @Test
    void testLet()
    {
        Symbol name = new Symbol(TIMESTAMP_TZ_MILLIS, "x");
        assertZone(new Let(name, call("at_timezone", UNKNOWN_TS, varchar("Asia/Tokyo")), name.toSymbolReference()), TOKYO);
        // the bound name shadows an input of the same name
        Symbol shadowing = Symbol.from(WARSAW_TS);
        assertZone(new Let(shadowing, UTC_TS, WARSAW_TS), UTC_KEY);
    }

    @Test
    void testLambda()
    {
        Expression body = WARSAW_TS;
        Expression lambda = new Lambda(ImmutableList.of(Symbol.from(WARSAW_TS)), body);
        Map<NodeRef<Expression>, Zone> zones = derive(lambda);
        assertThat(zones.get(NodeRef.of(lambda))).isEqualTo(new Zone.None());
        // the argument shadows an input of the same name
        assertThat(zones.get(NodeRef.of(body))).isEqualTo(new Zone.Unknown());
    }

    @Test
    void testSubexpressions()
    {
        Expression zone = varchar("Asia/Tokyo");
        Expression atTimeZone = call("at_timezone", WARSAW_TS, zone);
        Expression truncated = call("date_trunc", varchar("day"), atTimeZone);
        Expression unit = ((Call) truncated).arguments().getFirst();
        assertThat(derive(truncated)).isEqualTo(ImmutableMap.of(
                NodeRef.of(truncated), new Zone.Known(TOKYO),
                NodeRef.of(unit), new Zone.None(),
                NodeRef.of(atTimeZone), new Zone.Known(TOKYO),
                NodeRef.of(WARSAW_TS), new Zone.Known(WARSAW),
                NodeRef.of(zone), new Zone.None()));
    }

    @Test
    void testRepeatedExpression()
    {
        // The same node in scopes giving it different zones
        Expression body = new Row(ImmutableList.of(WARSAW_TS, new Let(Symbol.from(WARSAW_TS), UTC_TS, WARSAW_TS)));
        Map<NodeRef<Expression>, Zone> zones = derive(body);
        assertThat(zones.get(NodeRef.of(WARSAW_TS))).isEqualTo(new Zone.Unknown());
        assertThat(zones.get(NodeRef.of(body))).isEqualTo(new Zone.Unknown());
    }

    private static void assertZone(Expression expression, TimeZoneKey zone)
    {
        assertThat(zoneOf(expression)).isEqualTo(new Zone.Known(zone));
        assertThat(evaluatedZones(expression)).containsOnly(zone);
    }

    /// Zones of the `timestamp with time zone` values `expression` evaluates to on [#INPUT_VALUES]
    private static Set<TimeZoneKey> evaluatedZones(Expression expression)
    {
        Set<TimeZoneKey> zones = new HashSet<>();
        collectZones(expression.type(), EVALUATOR.evaluate(expression, SESSION, INPUT_VALUES), zones);
        return zones;
    }

    private static void collectZones(Type type, Object value, Set<TimeZoneKey> zones)
    {
        switch (value) {
            case null -> {}
            case Long packed when type instanceof TimestampWithTimeZoneType -> zones.add(unpackZoneKey(packed));
            case LongTimestampWithTimeZone timestamp -> zones.add(getTimeZoneKey(timestamp.getTimeZoneKey()));
            case Block block when type instanceof ArrayType arrayType -> {
                for (int position = 0; position < block.getPositionCount(); position++) {
                    collectZones(arrayType.getElementType(), readNativeValue(arrayType.getElementType(), block, position), zones);
                }
            }
            case SqlRow row when type instanceof RowType rowType -> {
                for (int field = 0; field < row.getFieldCount(); field++) {
                    Type fieldType = rowType.getFields().get(field).getType();
                    collectZones(fieldType, readNativeValue(fieldType, row.getRawFieldBlock(field), row.getRawIndex()), zones);
                }
            }
            case SqlMap map when type instanceof MapType mapType -> {
                for (int entry = 0; entry < map.getSize(); entry++) {
                    collectZones(mapType.getKeyType(), readNativeValue(mapType.getKeyType(), map.getRawKeyBlock(), map.getRawOffset() + entry), zones);
                    collectZones(mapType.getValueType(), readNativeValue(mapType.getValueType(), map.getRawValueBlock(), map.getRawOffset() + entry), zones);
                }
            }
            default -> {}
        }
    }

    private static void assertUnknownZone(Expression expression)
    {
        assertThat(zoneOf(expression)).isEqualTo(new Zone.Unknown());
    }

    private static void assertNoneZone(Expression expression)
    {
        assertThat(zoneOf(expression)).isEqualTo(new Zone.None());
    }

    private static Zone zoneOf(Expression expression)
    {
        return derive(expression).get(NodeRef.of(expression));
    }

    private static Map<NodeRef<Expression>, Zone> derive(Expression expression)
    {
        return StaticTimeZones.derive(SESSION, expression, symbol -> Zone.of(Optional.ofNullable(INPUT_ZONES.get(symbol))));
    }

    private static Call call(String name, Expression... arguments)
    {
        List<Expression> argumentList = ImmutableList.copyOf(arguments);
        return new Call(
                FUNCTIONS.resolveFunction(name, fromTypes(argumentList.stream().map(Expression::type).collect(toImmutableList()))),
                argumentList);
    }

    private static Call operator(OperatorType operator, Expression left, Expression right)
    {
        return new Call(FUNCTIONS.resolveOperator(operator, ImmutableList.of(left.type(), right.type())), ImmutableList.of(left, right));
    }

    private static Constant varchar(String value)
    {
        return new Constant(VARCHAR, utf8Slice(value));
    }
}
