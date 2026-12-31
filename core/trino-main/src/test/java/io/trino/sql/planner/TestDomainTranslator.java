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
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.metadata.AbstractMockMetadata;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.block.Block;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.function.DomainProjection;
import io.trino.spi.function.OperatorType;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.TestingIr;
import io.trino.sql.planner.DomainTranslator.ExtractionResult;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.LikePattern;
import io.trino.type.LikePatternType;
import io.trino.util.DateTimeUtils;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.FUNCTION_PREIMAGES_ENABLED;
import static io.trino.SystemSessionProperties.LEGACY_VARCHAR_TO_CHAR_COERCION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.or;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingPlannerContext.plannerContextBuilder;
import static io.trino.type.ColorType.COLOR;
import static io.trino.type.IntervalDayTimeType.INTERVAL_DAY_TIME;
import static io.trino.type.LikeFunctions.LIKE_FUNCTION_NAME;
import static io.trino.type.LikeFunctions.LIKE_PATTERN_FUNCTION_NAME;
import static io.trino.type.Reals.toReal;
import static io.trino.util.StructuralTestUtil.arrayBlockOf;
import static io.trino.util.StructuralTestUtil.mapType;
import static io.trino.util.StructuralTestUtil.sqlMapOf;
import static io.trino.util.StructuralTestUtil.sqlRowOf;
import static java.lang.String.format;
import static java.math.BigDecimal.ONE;
import static java.math.BigDecimal.TWO;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Fail.fail;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestDomainTranslator
{
    private static final Symbol C_BIGINT = new Symbol(BIGINT, "c_bigint");
    private static final Symbol C_DOUBLE = new Symbol(DOUBLE, "c_double");
    private static final Symbol C_VARCHAR = new Symbol(VARCHAR, "c_varchar");
    private static final Symbol C_BOOLEAN = new Symbol(BOOLEAN, "c_boolean");
    private static final Symbol C_BIGINT_1 = new Symbol(BIGINT, "c_bigint_1");
    private static final Symbol C_DOUBLE_1 = new Symbol(DOUBLE, "c_double_1");
    private static final Symbol C_VARCHAR_1 = new Symbol(VARCHAR, "c_varchar_1");
    private static final Symbol C_VARCHAR_5 = new Symbol(createVarcharType(5), "c_varchar_5");
    private static final Symbol C_VARCHAR_10 = new Symbol(createVarcharType(10), "c_varchar_10");
    private static final Symbol C_BOOLEAN_1 = new Symbol(BOOLEAN, "c_boolean_1");
    private static final Symbol C_TIMESTAMP = new Symbol(createTimestampType(3), "c_timestamp");
    private static final Symbol C_DATE = new Symbol(DATE, "c_date");
    private static final Symbol C_COLOR = new Symbol(COLOR, "c_color");
    private static final Symbol C_HYPER_LOG_LOG = new Symbol(HYPER_LOG_LOG, "c_hyper_log_log");
    private static final Symbol C_INTEGER = new Symbol(INTEGER, "c_integer");
    private static final Symbol C_INTEGER_1 = new Symbol(INTEGER, "c_integer_1");
    private static final Symbol C_CHAR = new Symbol(createCharType(10), "c_char");
    private static final Symbol C_CHAR_5 = new Symbol(createCharType(5), "c_char_5");
    private static final Symbol C_DECIMAL_21_3 = new Symbol(createDecimalType(21, 3), "c_decimal_21_3");
    private static final Symbol C_DECIMAL_21_3_1 = new Symbol(createDecimalType(21, 3), "c_decimal_21_3_1");
    private static final Symbol C_DECIMAL_12_2 = new Symbol(createDecimalType(12, 2), "c_decimal_12_2");
    private static final Symbol C_DECIMAL_6_1 = new Symbol(createDecimalType(6, 1), "c_decimal_6_1");
    private static final Symbol C_DECIMAL_6_1_1 = new Symbol(createDecimalType(6, 1), "c_decimal_6_1_1");
    private static final Symbol C_SMALLINT = new Symbol(SMALLINT, "c_smallint");
    private static final Symbol C_TINYINT = new Symbol(TINYINT, "c_tinyint");
    private static final Symbol C_REAL = new Symbol(REAL, "c_real");
    private static final Symbol C_REAL_1 = new Symbol(REAL, "c_real_1");
    private static final Symbol C_TIMESTAMP_TZ = new Symbol(TIMESTAMP_TZ_MILLIS, "c_timestamp_tz");
    private static final Symbol C_INTERVAL_DAY_TIME = new Symbol(INTERVAL_DAY_TIME, "c_interval_day_time");
    private static final RowType ROW_TYPE = RowType.anonymous(List.of(INTEGER, DOUBLE));
    private static final Symbol C_ROW = new Symbol(ROW_TYPE, "c_row");
    private static final ArrayType ARRAY_TYPE = new ArrayType(DOUBLE);
    private static final Symbol C_ARRAY = new Symbol(ARRAY_TYPE, "c_array");
    private static final MapType MAP_TYPE = mapType(INTEGER, DOUBLE);
    private static final Symbol C_MAP = new Symbol(MAP_TYPE, "c_map");
    private static final RowType ROW_OF_ARRAY_TYPE = RowType.anonymous(List.of(ARRAY_TYPE));
    private static final Symbol C_ROW_OF_ARRAY = new Symbol(ROW_OF_ARRAY_TYPE, "c_row_of_array");
    private static final ArrayType ARRAY_OF_ROW_TYPE = new ArrayType(ROW_TYPE);
    private static final Symbol C_ARRAY_OF_ROW = new Symbol(ARRAY_OF_ROW_TYPE, "c_array_of_row");
    private static final MapType MAP_OF_ROW_TYPE = mapType(INTEGER, ROW_TYPE);
    private static final Symbol C_MAP_OF_ROW = new Symbol(MAP_OF_ROW_TYPE, "c_map_of_row");
    private static final ArrayType ARRAY_OF_ARRAY_TYPE = new ArrayType(ARRAY_TYPE);
    private static final Symbol C_ARRAY_OF_ARRAY = new Symbol(ARRAY_OF_ARRAY_TYPE, "c_array_of_array");
    private static final RowType ROW_OF_MAP_OF_ARRAY_TYPE = RowType.anonymous(List.of(INTEGER, mapType(INTEGER, ARRAY_TYPE)));
    private static final Symbol C_ROW_OF_MAP_OF_ARRAY = new Symbol(ROW_OF_MAP_OF_ARRAY_TYPE, "c_row_of_map_of_array");

    private static final long TIMESTAMP_VALUE = new DateTime(2013, 3, 30, 1, 5, 0, 0, DateTimeZone.UTC).getMillis();
    private static final long DATE_VALUE = TimeUnit.MILLISECONDS.toDays(new DateTime(2001, 1, 22, 0, 0, 0, 0, DateTimeZone.UTC).getMillis());
    private static final long COLOR_VALUE_1 = 1;
    private static final long COLOR_VALUE_2 = 2;
    private static final SqlRow ROW_VALUE_1 = sqlRowOf(ROW_TYPE, 50L, 5.0);
    private static final SqlRow ROW_VALUE_2 = sqlRowOf(ROW_TYPE, 40L, 4.0);
    private static final Block ARRAY_VALUE_1 = arrayBlockOf(DOUBLE, 1.0, 3.0);
    private static final Block ARRAY_VALUE_2 = arrayBlockOf(DOUBLE, 2.0);
    private static final SqlMap MAP_VALUE_1 = sqlMapOf(INTEGER, DOUBLE, Map.of(1L, 3.0));
    private static final SqlMap MAP_VALUE_2 = sqlMapOf(INTEGER, DOUBLE, Map.of(2L, 4.0));

    private static final Session LEGACY_CHAR_VARCHAR_COERCION_SESSION = Session.builder(TEST_SESSION)
            .setSystemProperty(LEGACY_VARCHAR_TO_CHAR_COERCION, "true")
            .build();
    private static final Session LEGACY_PREIMAGES_SESSION = Session.builder(TEST_SESSION)
            .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, "false")
            .build();
    private static final Session LEGACY_PREIMAGES_LEGACY_CHAR_VARCHAR_COERCION_SESSION = Session.builder(LEGACY_PREIMAGES_SESSION)
            .setSystemProperty(LEGACY_VARCHAR_TO_CHAR_COERCION, "true")
            .build();

    private TestingFunctionResolution functionResolution;
    private DomainTranslator domainTranslator;

    @BeforeAll
    public void setup()
    {
        functionResolution = new TestingFunctionResolution();
        domainTranslator = new DomainTranslator(functionResolution.getMetadata());
    }

    @AfterAll
    public void tearDown()
    {
        functionResolution = null;
    }

    @Test
    public void testFloatingPointDomainRoundTrip()
    {
        for (Type type : List.of(DOUBLE, REAL, NUMBER)) {
            Symbol symbol = new Symbol(type, "floating_value");
            Object zero = type.equals(DOUBLE) ? 0.0 : type.equals(REAL) ? toReal(0.0f) : TrinoNumber.from(BigDecimal.ZERO);
            Domain point = Domain.singleValue(type, zero);
            Domain nan = Domain.singleValue(type, FloatingPointValueSet.nanValue(type));
            for (Domain domain : List.of(point, nan, point.union(nan), point.complement(), nan.complement(), Domain.all(type), Domain.none(type))) {
                for (boolean nullAllowed : List.of(false, true)) {
                    TupleDomain<Symbol> expected = tupleDomain(symbol, Domain.create(domain.getValues(), nullAllowed));
                    ExtractionResult result = fromPredicate(toPredicate(expected));
                    assertThat(result.tupleDomain()).isEqualTo(expected);
                    assertThat(result.remainingExpression()).isEqualTo(TRUE);
                }
            }
        }
    }

    @Test
    public void testNoneRoundTrip()
    {
        TupleDomain<Symbol> tupleDomain = TupleDomain.none();
        ExtractionResult result = fromPredicate(toPredicate(tupleDomain));
        assertThat(result.remainingExpression()).isEqualTo(TRUE);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain);
    }

    @Test
    public void testAllRoundTrip()
    {
        TupleDomain<Symbol> tupleDomain = TupleDomain.all();
        ExtractionResult result = fromPredicate(toPredicate(tupleDomain));
        assertThat(result.remainingExpression()).isEqualTo(TRUE);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain);
    }

    @Test
    public void testLet()
    {
        // The bound value is inlined for extraction, so a Let over a column yields its full domain
        assertPredicateTranslates(
                new Let(new Symbol(BIGINT, "v"),
                        C_BIGINT.toSymbolReference(),
                        and(
                                greaterThanOrEqual(new Reference(BIGINT, "v"), bigintLiteral(1L)),
                                lessThanOrEqual(new Reference(BIGINT, "v"), bigintLiteral(10L)))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 1L, true, 10L, true)), false)),
                TRUE);

        // When no domain can be extracted, the original Let is the remainder, so the residual
        // predicate still evaluates the bound value exactly once
        Expression let = new Let(
                new Symbol(BIGINT, "v"),
                new Call(
                        functionResolution.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)),
                        ImmutableList.of(C_BIGINT.toSymbolReference(), C_BIGINT_1.toSymbolReference())),
                and(
                        greaterThanOrEqual(new Reference(BIGINT, "v"), bigintLiteral(1L)),
                        lessThanOrEqual(new Reference(BIGINT, "v"), bigintLiteral(10L))));
        assertPredicateTranslates(let, TupleDomain.all(), let);

        Expression notLet = not(let);
        assertPredicateTranslates(notLet, TupleDomain.all(), notLet);
    }

    @Test
    public void testRoundTrip()
    {
        TupleDomain<Symbol> tupleDomain = tupleDomain(ImmutableMap.<Symbol, Domain>builder()
                .put(C_BIGINT, Domain.singleValue(BIGINT, 1L))
                .put(C_DOUBLE, Domain.onlyNull(DOUBLE))
                .put(C_VARCHAR, Domain.notNull(VARCHAR))
                .put(C_BOOLEAN, Domain.singleValue(BOOLEAN, true))
                .put(C_BIGINT_1, Domain.singleValue(BIGINT, 2L))
                .put(C_DOUBLE_1, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(DOUBLE, 1.1), Range.equal(DOUBLE, 2.0), Range.range(DOUBLE, 3.0, false, 3.5, true)), true))
                .put(C_VARCHAR_1, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(VARCHAR, utf8Slice("2013-01-01")), Range.greaterThan(VARCHAR, utf8Slice("2013-10-01"))), false))
                .put(C_TIMESTAMP, Domain.singleValue(TIMESTAMP_MILLIS, TIMESTAMP_VALUE))
                .put(C_DATE, Domain.singleValue(DATE, DATE_VALUE))
                .put(C_COLOR, Domain.singleValue(COLOR, COLOR_VALUE_1))
                .put(C_HYPER_LOG_LOG, Domain.notNull(HYPER_LOG_LOG))
                .buildOrThrow());

        assertPredicateTranslates(toPredicate(tupleDomain), tupleDomain);
    }

    @Test
    public void testInOptimization()
    {
        Domain testDomain = Domain.create(
                ValueSet.all(BIGINT)
                        .subtract(ValueSet.ofRanges(
                                Range.equal(BIGINT, 1L), Range.equal(BIGINT, 2L), Range.equal(BIGINT, 3L))),
                false);

        TupleDomain<Symbol> tupleDomain = tupleDomain(C_BIGINT, testDomain);
        assertThat(toPredicate(tupleDomain)).isEqualTo(not(in(C_BIGINT, ImmutableList.of(1L, 2L, 3L))));

        testDomain = Domain.create(
                ValueSet.ofRanges(
                        Range.lessThan(BIGINT, 4L)).intersect(
                        ValueSet.all(BIGINT)
                                .subtract(ValueSet.ofRanges(Range.equal(BIGINT, 1L), Range.equal(BIGINT, 2L), Range.equal(BIGINT, 3L)))),
                false);

        tupleDomain = tupleDomain(C_BIGINT, testDomain);
        assertThat(toPredicate(tupleDomain)).isEqualTo(and(lessThan(C_BIGINT, bigintLiteral(4L)), not(in(C_BIGINT, ImmutableList.of(1L, 2L, 3L)))));

        testDomain = Domain.create(ValueSet.ofRanges(
                        Range.range(BIGINT, 1L, true, 3L, true),
                        Range.range(BIGINT, 5L, true, 7L, true),
                        Range.range(BIGINT, 9L, true, 11L, true)),
                false);

        tupleDomain = tupleDomain(C_BIGINT, testDomain);
        assertThat(toPredicate(tupleDomain)).isEqualTo(or(between(C_BIGINT, bigintLiteral(1L), bigintLiteral(3L)), between(C_BIGINT, bigintLiteral(5L), bigintLiteral(7L)), between(C_BIGINT, bigintLiteral(9L), bigintLiteral(11L))));

        testDomain = Domain.create(
                ValueSet.ofRanges(
                                Range.lessThan(BIGINT, 4L))
                        .intersect(ValueSet.all(BIGINT)
                                .subtract(ValueSet.ofRanges(Range.equal(BIGINT, 1L), Range.equal(BIGINT, 2L), Range.equal(BIGINT, 3L))))
                        .union(ValueSet.ofRanges(Range.range(BIGINT, 7L, true, 9L, true))),
                false);

        tupleDomain = tupleDomain(C_BIGINT, testDomain);
        assertThat(toPredicate(tupleDomain)).isEqualTo(or(and(lessThan(C_BIGINT, bigintLiteral(4L)), not(in(C_BIGINT, ImmutableList.of(1L, 2L, 3L)))), between(C_BIGINT, bigintLiteral(7L), bigintLiteral(9L))));

        testDomain = Domain.create(
                ValueSet.ofRanges(Range.lessThan(BIGINT, 4L))
                        .intersect(ValueSet.all(BIGINT)
                                .subtract(ValueSet.ofRanges(Range.equal(BIGINT, 1L), Range.equal(BIGINT, 2L), Range.equal(BIGINT, 3L))))
                        .union(ValueSet.ofRanges(Range.range(BIGINT, 7L, false, 9L, false), Range.range(BIGINT, 11L, false, 13L, false))),
                false);

        tupleDomain = tupleDomain(C_BIGINT, testDomain);
        assertThat(toPredicate(tupleDomain)).isEqualTo(or(
                and(lessThan(C_BIGINT, bigintLiteral(4L)), not(in(C_BIGINT, ImmutableList.of(1L, 2L, 3L)))),
                and(greaterThan(C_BIGINT, bigintLiteral(7L)), lessThan(C_BIGINT, bigintLiteral(9L))),
                and(greaterThan(C_BIGINT, bigintLiteral(11L)), lessThan(C_BIGINT, bigintLiteral(13L)))));
    }

    @Test
    public void testToPredicateNone()
    {
        TupleDomain<Symbol> tupleDomain = tupleDomain(ImmutableMap.<Symbol, Domain>builder()
                .put(C_BIGINT, Domain.singleValue(BIGINT, 1L))
                .put(C_DOUBLE, Domain.onlyNull(DOUBLE))
                .put(C_VARCHAR, Domain.notNull(VARCHAR))
                .put(C_BOOLEAN, Domain.none(BOOLEAN))
                .buildOrThrow());

        assertThat(toPredicate(tupleDomain)).isEqualTo(FALSE);
    }

    @Test
    public void testToPredicateAllIgnored()
    {
        TupleDomain<Symbol> tupleDomain = tupleDomain(ImmutableMap.<Symbol, Domain>builder()
                .put(C_BIGINT, Domain.singleValue(BIGINT, 1L))
                .put(C_DOUBLE, Domain.onlyNull(DOUBLE))
                .put(C_VARCHAR, Domain.notNull(VARCHAR))
                .put(C_BOOLEAN, Domain.all(BOOLEAN))
                .buildOrThrow());

        ExtractionResult result = fromPredicate(toPredicate(tupleDomain));
        assertThat(result.remainingExpression()).isEqualTo(TRUE);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(ImmutableMap.<Symbol, Domain>builder()
                .put(C_BIGINT, Domain.singleValue(BIGINT, 1L))
                .put(C_DOUBLE, Domain.onlyNull(DOUBLE))
                .put(C_VARCHAR, Domain.notNull(VARCHAR))
                .buildOrThrow()));
    }

    @Test
    public void testToPredicate()
    {
        TupleDomain<Symbol> tupleDomain;

        tupleDomain = tupleDomain(C_BIGINT, Domain.notNull(BIGINT));
        assertThat(toPredicate(tupleDomain)).isEqualTo(isNotNull(C_BIGINT));

        tupleDomain = tupleDomain(C_BIGINT, Domain.onlyNull(BIGINT));
        assertThat(toPredicate(tupleDomain)).isEqualTo(isNull(C_BIGINT));

        tupleDomain = tupleDomain(C_BIGINT, Domain.none(BIGINT));
        assertThat(toPredicate(tupleDomain)).isEqualTo(FALSE);

        tupleDomain = tupleDomain(C_BIGINT, Domain.all(BIGINT));
        assertThat(toPredicate(tupleDomain)).isEqualTo(TRUE);

        tupleDomain = tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 1L)), false));
        assertThat(toPredicate(tupleDomain)).isEqualTo(greaterThan(C_BIGINT, bigintLiteral(1L)));

        tupleDomain = tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 1L)), false));
        assertThat(toPredicate(tupleDomain)).isEqualTo(greaterThanOrEqual(C_BIGINT, bigintLiteral(1L)));

        tupleDomain = tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 1L)), false));
        assertThat(toPredicate(tupleDomain)).isEqualTo(lessThan(C_BIGINT, bigintLiteral(1L)));

        tupleDomain = tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 0L, false, 1L, true)), false));
        assertThat(toPredicate(tupleDomain)).isEqualTo(and(greaterThan(C_BIGINT, bigintLiteral(0L)), lessThanOrEqual(C_BIGINT, bigintLiteral(1L))));

        tupleDomain = tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 1L)), false));
        assertThat(toPredicate(tupleDomain)).isEqualTo(lessThanOrEqual(C_BIGINT, bigintLiteral(1L)));

        tupleDomain = tupleDomain(C_BIGINT, Domain.singleValue(BIGINT, 1L));
        assertThat(toPredicate(tupleDomain)).isEqualTo(equal(C_BIGINT, bigintLiteral(1L)));

        tupleDomain = tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.equal(BIGINT, 1L), Range.equal(BIGINT, 2L)), false));
        assertThat(toPredicate(tupleDomain)).isEqualTo(in(C_BIGINT, ImmutableList.of(1L, 2L)));

        tupleDomain = tupleDomain(C_DOUBLE, Domain.multipleValues(DOUBLE, ImmutableList.of(1.0, 2.0, Double.NaN)));
        assertThat(toPredicate(tupleDomain)).isEqualTo(or(in(C_DOUBLE, ImmutableList.of(1.0, 2.0)), comparison(IDENTICAL, C_DOUBLE.toSymbolReference(), doubleLiteral(Double.NaN))));

        tupleDomain = tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 1L)), true));
        assertThat(toPredicate(tupleDomain)).isEqualTo(or(isNull(C_BIGINT), lessThan(C_BIGINT, bigintLiteral(1L))));

        tupleDomain = tupleDomain(C_COLOR, Domain.create(ValueSet.of(COLOR, COLOR_VALUE_1), true));
        assertThat(toPredicate(tupleDomain)).isEqualTo(or(isNull(C_COLOR), equal(C_COLOR, colorLiteral(COLOR_VALUE_1))));

        tupleDomain = tupleDomain(C_COLOR, Domain.create(ValueSet.of(COLOR, COLOR_VALUE_1).complement(), true));
        assertThat(toPredicate(tupleDomain)).isEqualTo(or(isNull(C_COLOR), not(equal(C_COLOR, colorLiteral(COLOR_VALUE_1)))));

        tupleDomain = tupleDomain(C_HYPER_LOG_LOG, Domain.onlyNull(HYPER_LOG_LOG));
        assertThat(toPredicate(tupleDomain)).isEqualTo(isNull(C_HYPER_LOG_LOG));

        tupleDomain = tupleDomain(C_HYPER_LOG_LOG, Domain.notNull(HYPER_LOG_LOG));
        assertThat(toPredicate(tupleDomain)).isEqualTo(isNotNull(C_HYPER_LOG_LOG));
    }

    @Test
    public void testToPredicateWithRangeOptimisation()
    {
        TupleDomain<Symbol> tupleDomain;

        tupleDomain = tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 1L), Range.lessThan(BIGINT, 1L)), false));
        assertThat(toPredicate(tupleDomain)).isEqualTo(notEqual(C_BIGINT, bigintLiteral(1L)));

        tupleDomain = tupleDomain(C_BIGINT, Domain.create(
                ValueSet.ofRanges(
                        Range.lessThan(BIGINT, 0L),
                        Range.range(BIGINT, 0L, false, 1L, false),
                        Range.greaterThan(BIGINT, 1L)),
                false));
        assertThat(toPredicate(tupleDomain)).isEqualTo(not(in(C_BIGINT, ImmutableList.of(0L, 1L))));

        tupleDomain = tupleDomain(C_BIGINT, Domain.create(
                ValueSet.ofRanges(
                        Range.lessThan(BIGINT, 0L),
                        Range.range(BIGINT, 0L, false, 1L, false),
                        Range.greaterThan(BIGINT, 2L)),
                false));
        assertThat(toPredicate(tupleDomain)).isEqualTo(or(and(lessThan(C_BIGINT, bigintLiteral(1L)), notEqual(C_BIGINT, bigintLiteral(0L))), greaterThan(C_BIGINT, bigintLiteral(2L))));

        // floating point types: do not coalesce ranges when range "all" would be introduced
        tupleDomain = tupleDomain(C_REAL, Domain.create(ValueSet.ofRanges(Range.greaterThan(REAL, 0L), Range.lessThan(REAL, 0L)), false));
        assertThat(toPredicate(tupleDomain)).isEqualTo(or(lessThan(C_REAL, realLiteral(0.0f)), greaterThan(C_REAL, realLiteral(0.0f))));

        tupleDomain = tupleDomain(C_REAL, Domain.create(
                ValueSet.ofRanges(
                        Range.lessThan(REAL, 0L),
                        Range.range(REAL, 0L, false, toReal(1f), false),
                        Range.greaterThan(REAL, toReal(1f))),
                false));
        assertThat(toPredicate(tupleDomain)).isEqualTo(or(
                lessThan(C_REAL, realLiteral(0.0f)),
                and(greaterThan(C_REAL, realLiteral(0.0f)), lessThan(C_REAL, realLiteral(1.0f))),
                greaterThan(C_REAL, realLiteral(1.0f))));

        tupleDomain = tupleDomain(C_REAL, Domain.create(
                ValueSet.ofRanges(
                        Range.lessThan(REAL, 0L),
                        Range.range(REAL, 0L, false, toReal(1f), false),
                        Range.greaterThan(REAL, toReal(2f))),
                false));
        assertThat(toPredicate(tupleDomain)).isEqualTo(or(and(lessThan(C_REAL, realLiteral(1.0f)), notEqual(C_REAL, realLiteral(0.0f))), greaterThan(C_REAL, realLiteral(2.0f))));

        tupleDomain = tupleDomain(C_DOUBLE, Domain.create(
                ValueSet.ofRanges(
                        Range.lessThan(DOUBLE, 0.0),
                        Range.range(DOUBLE, 0.0, false, 1.0, false),
                        Range.range(DOUBLE, 2.0, false, 3.0, false),
                        Range.greaterThan(DOUBLE, 3.0)),
                false));
        assertThat(toPredicate(tupleDomain)).isEqualTo(or(
                and(lessThan(C_DOUBLE, doubleLiteral(1)), notEqual(C_DOUBLE, doubleLiteral(0))),
                and(greaterThan(C_DOUBLE, doubleLiteral(2)), notEqual(C_DOUBLE, doubleLiteral(3)))));
    }

    @Test
    public void testFromUnknownPredicate()
    {
        assertUnsupportedPredicate(unprocessableExpression1(C_BIGINT));
        assertUnsupportedPredicate(not(unprocessableExpression1(C_BIGINT)));
    }

    @Test
    public void testFromAndPredicate()
    {
        Expression originalPredicate = and(
                and(greaterThan(C_BIGINT, bigintLiteral(1L)), unprocessableExpression1(C_BIGINT)),
                and(lessThan(C_BIGINT, bigintLiteral(5L)), unprocessableExpression2(C_BIGINT)));
        ExtractionResult result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(and(unprocessableExpression1(C_BIGINT), unprocessableExpression2(C_BIGINT)));
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 1L, false, 5L, false)), false)));

        // Test complements
        assertUnsupportedPredicate(not(and(
                and(greaterThan(C_BIGINT, bigintLiteral(1L)), unprocessableExpression1(C_BIGINT)),
                and(lessThan(C_BIGINT, bigintLiteral(5L)), unprocessableExpression2(C_BIGINT)))));

        originalPredicate = not(and(
                not(and(greaterThan(C_BIGINT, bigintLiteral(1L)), unprocessableExpression1(C_BIGINT))),
                not(and(lessThan(C_BIGINT, bigintLiteral(5L)), unprocessableExpression2(C_BIGINT)))));
        result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(originalPredicate);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_BIGINT, Domain.notNull(BIGINT)));
    }

    @Test
    public void testOrUnionWithCommonResidual()
    {
        Expression residual = unprocessableExpression1(C_BIGINT);
        Expression correlated = or(
                and(equal(C_BIGINT, bigintLiteral(1L)), equal(C_BIGINT_1, bigintLiteral(10L)), residual),
                and(equal(C_BIGINT, bigintLiteral(2L)), equal(C_BIGINT_1, bigintLiteral(20L)), residual));
        Expression contained = or(
                and(equal(C_BIGINT, bigintLiteral(1L)), equal(C_BIGINT_1, bigintLiteral(10L)), residual),
                and(greaterThan(C_BIGINT, bigintLiteral(0L)), greaterThan(C_BIGINT_1, bigintLiteral(0L)), residual));
        for (Session session : List.of(TEST_SESSION, LEGACY_PREIMAGES_SESSION)) {
            ExtractionResult result = fromPredicate(session, correlated);
            assertThat(result.remainingExpression()).isEqualTo(correlated);
            assertThat(result.tupleDomain()).isEqualTo(tupleDomain(
                    C_BIGINT,
                    Domain.multipleValues(BIGINT, List.of(1L, 2L)),
                    C_BIGINT_1,
                    Domain.multipleValues(BIGINT, List.of(10L, 20L))));

            result = fromPredicate(session, contained);
            assertThat(result.remainingExpression()).isEqualTo(residual);
            assertThat(result.tupleDomain()).isEqualTo(tupleDomain(
                    C_BIGINT,
                    Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 0L)), false),
                    C_BIGINT_1,
                    Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 0L)), false)));
        }
    }

    @Test
    public void testFromOrPredicate()
    {
        Expression originalPredicate = or(
                and(greaterThan(C_BIGINT, bigintLiteral(1L)), unprocessableExpression1(C_BIGINT)),
                and(lessThan(C_BIGINT, bigintLiteral(5L)), unprocessableExpression2(C_BIGINT)));
        ExtractionResult result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(originalPredicate);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_BIGINT, Domain.notNull(BIGINT)));

        originalPredicate = or(
                and(equal(C_BIGINT, bigintLiteral(1L)), unprocessableExpression1(C_BIGINT)),
                and(equal(C_BIGINT, bigintLiteral(2L)), unprocessableExpression2(C_BIGINT)));
        result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(originalPredicate);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.equal(BIGINT, 1L), Range.equal(BIGINT, 2L)), false)));

        originalPredicate = or(
                and(lessThan(C_BIGINT, bigintLiteral(20L)), unprocessableExpression1(C_BIGINT)),
                and(greaterThan(C_BIGINT, bigintLiteral(10L)), unprocessableExpression2(C_BIGINT)));
        result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(originalPredicate);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_BIGINT, Domain.create(ValueSet.all(BIGINT), false)));

        // Same unprocessableExpression means that we can do more extraction
        // If both sides are operating on the same single symbol
        originalPredicate = or(
                and(equal(C_BIGINT, bigintLiteral(1L)), unprocessableExpression1(C_BIGINT)),
                and(equal(C_BIGINT, bigintLiteral(2L)), unprocessableExpression1(C_BIGINT)));
        result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(unprocessableExpression1(C_BIGINT));
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.equal(BIGINT, 1L), Range.equal(BIGINT, 2L)), false)));

        // And not if they have different symbols
        assertUnsupportedPredicate(or(
                and(equal(C_BIGINT, bigintLiteral(1L)), unprocessableExpression1(C_BIGINT)),
                and(equal(C_DOUBLE, doubleLiteral(2.0)), unprocessableExpression1(C_BIGINT))));

        // Covering all ordered values preserves the exclusion of NaN and permits an exact union.
        originalPredicate = or(
                greaterThan(C_DOUBLE, doubleLiteral(2.0)),
                lessThan(C_DOUBLE, doubleLiteral(5.0)));
        result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(TRUE);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_DOUBLE, Domain.create(ValueSet.of(DOUBLE, Double.NaN).complement(), false)));

        originalPredicate = or(
                greaterThan(C_REAL, realLiteral(2.0f)),
                lessThan(C_REAL, realLiteral(5.0f)),
                isNull(C_REAL));
        result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(TRUE);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_REAL, Domain.singleValue(REAL, toReal(Float.NaN)).complement()));

        originalPredicate = or(
                and(greaterThan(C_DOUBLE, doubleLiteral(2.0)), unprocessableExpression1(C_DOUBLE)),
                and(lessThan(C_DOUBLE, doubleLiteral(5.0)), unprocessableExpression1(C_DOUBLE)));
        result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(unprocessableExpression1(C_DOUBLE));
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_DOUBLE, Domain.create(ValueSet.of(DOUBLE, Double.NaN).complement(), false)));

        originalPredicate = or(
                and(greaterThan(C_REAL, realLiteral(2.0f)), unprocessableExpression1(C_REAL)),
                and(lessThan(C_REAL, realLiteral(5.0f)), unprocessableExpression1(C_REAL)));
        result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(unprocessableExpression1(C_REAL));
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_REAL, Domain.create(ValueSet.of(REAL, toReal(Float.NaN)).complement(), false)));

        // We can make another optimization if one side is the super set of the other side
        originalPredicate = or(
                and(greaterThan(C_BIGINT, bigintLiteral(1L)), greaterThan(C_DOUBLE, doubleLiteral(1.0)), unprocessableExpression1(C_BIGINT)),
                and(greaterThan(C_BIGINT, bigintLiteral(2L)), greaterThan(C_DOUBLE, doubleLiteral(2.0)), unprocessableExpression1(C_BIGINT)));
        result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(unprocessableExpression1(C_BIGINT));
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(
                C_BIGINT,
                Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 1L)), false),
                C_DOUBLE,
                Domain.create(ValueSet.ofRanges(Range.greaterThan(DOUBLE, 1.0)), false)));

        // We can't make those inferences if the unprocessableExpressions are non-deterministic
        originalPredicate = or(
                and(equal(C_BIGINT, bigintLiteral(1L)), randPredicate(C_BIGINT, BIGINT)),
                and(equal(C_BIGINT, bigintLiteral(2L)), randPredicate(C_BIGINT, BIGINT)));
        result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(originalPredicate);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.equal(BIGINT, 1L), Range.equal(BIGINT, 2L)), false)));

        // Test complements
        originalPredicate = not(or(
                and(greaterThan(C_BIGINT, bigintLiteral(1L)), unprocessableExpression1(C_BIGINT)),
                and(lessThan(C_BIGINT, bigintLiteral(5L)), unprocessableExpression2(C_BIGINT))));
        result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(and(
                not(and(greaterThan(C_BIGINT, bigintLiteral(1L)), unprocessableExpression1(C_BIGINT))),
                not(and(lessThan(C_BIGINT, bigintLiteral(5L)), unprocessableExpression2(C_BIGINT)))));
        assertThat(result.tupleDomain().isAll()).isTrue();

        originalPredicate = not(or(
                not(and(greaterThan(C_BIGINT, bigintLiteral(1L)), unprocessableExpression1(C_BIGINT))),
                not(and(lessThan(C_BIGINT, bigintLiteral(5L)), unprocessableExpression2(C_BIGINT)))));
        result = fromPredicate(originalPredicate);
        assertThat(result.remainingExpression()).isEqualTo(and(unprocessableExpression1(C_BIGINT), unprocessableExpression2(C_BIGINT)));
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 1L, false, 5L, false)), false)));
    }

    @Test
    public void testFromSingleBooleanReference()
    {
        Expression originalPredicate = C_BOOLEAN.toSymbolReference();
        ExtractionResult result = fromPredicate(originalPredicate);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_BOOLEAN, Domain.create(ValueSet.ofRanges(Range.equal(BOOLEAN, true)), false)));
        assertThat(result.remainingExpression()).isEqualTo(TRUE);

        originalPredicate = not(C_BOOLEAN.toSymbolReference());
        result = fromPredicate(originalPredicate);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_BOOLEAN, Domain.create(ValueSet.ofRanges(Range.equal(BOOLEAN, true)).complement(), false)));
        assertThat(result.remainingExpression()).isEqualTo(TRUE);

        originalPredicate = and(C_BOOLEAN.toSymbolReference(), C_BOOLEAN_1.toSymbolReference());
        result = fromPredicate(originalPredicate);
        Domain domain = Domain.create(ValueSet.ofRanges(Range.equal(BOOLEAN, true)), false);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain(C_BOOLEAN, domain, C_BOOLEAN_1, domain));
        assertThat(result.remainingExpression()).isEqualTo(TRUE);

        originalPredicate = or(C_BOOLEAN.toSymbolReference(), C_BOOLEAN_1.toSymbolReference());
        result = fromPredicate(originalPredicate);
        assertThat(result.tupleDomain()).isEqualTo(TupleDomain.all());
        assertThat(result.remainingExpression()).isEqualTo(originalPredicate);

        originalPredicate = not(and(C_BOOLEAN.toSymbolReference(), C_BOOLEAN_1.toSymbolReference()));
        result = fromPredicate(originalPredicate);
        assertThat(result.tupleDomain()).isEqualTo(TupleDomain.all());
        assertThat(result.remainingExpression()).isEqualTo(originalPredicate);
    }

    @Test
    public void testFromNotPredicate()
    {
        assertUnsupportedPredicate(not(and(equal(C_BIGINT, bigintLiteral(1L)), unprocessableExpression1(C_BIGINT))));
        assertUnsupportedPredicate(not(unprocessableExpression1(C_BIGINT)));

        assertPredicateIsAlwaysFalse(not(TRUE));

        assertPredicateTranslates(
                not(equal(C_BIGINT, bigintLiteral(1L))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 1L), Range.greaterThan(BIGINT, 1L)), false)));
    }

    @Test
    public void testFromUnprocessableComparison()
    {
        assertUnsupportedPredicate(comparison(GREATER_THAN, unprocessableExpression1(C_BIGINT), unprocessableExpression2(C_BIGINT)));
        assertUnsupportedPredicate(not(comparison(GREATER_THAN, unprocessableExpression1(C_BIGINT), unprocessableExpression2(C_BIGINT))));
    }

    @Test
    public void testFromBasicComparisons()
    {
        // Test out the extraction of all basic comparisons
        assertPredicateTranslates(
                greaterThan(C_BIGINT, bigintLiteral(2L)),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                greaterThanOrEqual(C_BIGINT, bigintLiteral(2L)),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                lessThan(C_BIGINT, bigintLiteral(2L)),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                lessThanOrEqual(C_BIGINT, bigintLiteral(2L)),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                equal(C_BIGINT, bigintLiteral(2L)),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.equal(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                notEqual(C_BIGINT, bigintLiteral(2L)),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L), Range.greaterThan(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                not(comparison(IDENTICAL, C_BIGINT.toSymbolReference(), bigintLiteral(2L))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L), Range.greaterThan(BIGINT, 2L)), true)));

        assertPredicateTranslates(
                equal(C_COLOR, colorLiteral(COLOR_VALUE_1)),
                tupleDomain(C_COLOR, Domain.create(ValueSet.of(COLOR, COLOR_VALUE_1), false)));

        assertPredicateTranslates(
                in(C_COLOR, ImmutableList.of(colorLiteral(COLOR_VALUE_1), colorLiteral(COLOR_VALUE_2))),
                tupleDomain(C_COLOR, Domain.create(ValueSet.of(COLOR, COLOR_VALUE_1, COLOR_VALUE_2), false)));

        assertPredicateTranslates(
                isDistinctFrom(C_COLOR, colorLiteral(COLOR_VALUE_1)),
                tupleDomain(C_COLOR, Domain.create(ValueSet.of(COLOR, COLOR_VALUE_1).complement(), true)));

        assertPredicateIsAlwaysFalse(equal(cast(C_INTEGER, DOUBLE), doubleLiteral(1.5)));

        // Test complement
        assertPredicateTranslates(
                not(greaterThan(C_BIGINT, bigintLiteral(2L))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                not(greaterThanOrEqual(C_BIGINT, bigintLiteral(2L))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                not(lessThan(C_BIGINT, bigintLiteral(2L))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                not(lessThanOrEqual(C_BIGINT, bigintLiteral(2L))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                not(equal(C_BIGINT, bigintLiteral(2L))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L), Range.greaterThan(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                not(notEqual(C_BIGINT, bigintLiteral(2L))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.equal(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                comparison(IDENTICAL, C_BIGINT.toSymbolReference(), bigintLiteral(2L)),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.equal(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                not(equal(C_COLOR, colorLiteral(COLOR_VALUE_1))),
                tupleDomain(C_COLOR, Domain.create(ValueSet.of(COLOR, COLOR_VALUE_1).complement(), false)));

        assertPredicateTranslates(
                not(in(C_COLOR, ImmutableList.of(colorLiteral(COLOR_VALUE_1), colorLiteral(COLOR_VALUE_2)))),
                tupleDomain(C_COLOR, Domain.create(ValueSet.of(COLOR, COLOR_VALUE_1, COLOR_VALUE_2).complement(), false)));

        assertPredicateTranslates(
                not(isDistinctFrom(C_COLOR, colorLiteral(COLOR_VALUE_1))),
                tupleDomain(C_COLOR, Domain.create(ValueSet.of(COLOR, COLOR_VALUE_1), false)));
    }

    @Test
    public void testFromIdenticalToBooleanConstant()
    {
        // the predicate is true for the same rows as the operand
        assertPredicateTranslates(
                comparison(IDENTICAL, lessThan(C_BIGINT, bigintLiteral(2L)), TRUE),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                comparison(IDENTICAL, TRUE, lessThan(C_BIGINT, bigintLiteral(2L))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                comparison(IDENTICAL, lessThan(C_BIGINT, bigintLiteral(2L)), FALSE),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 2L)), false)));

        // a double negation is the non-negated form
        assertPredicateTranslates(
                not(not(comparison(IDENTICAL, lessThan(C_BIGINT, bigintLiteral(2L)), TRUE))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L)), false)));

        // the operand constrains more than one column, which the non-negated form handles
        assertPredicateTranslates(
                comparison(IDENTICAL, and(lessThan(C_BIGINT, bigintLiteral(2L)), lessThan(C_BIGINT_1, bigintLiteral(2L))), TRUE),
                tupleDomain(
                        C_BIGINT,
                        Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L)), false),
                        C_BIGINT_1,
                        Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L)), false)));

        // the domain is not complemented, so NaN cannot be lost
        assertPredicateTranslates(
                comparison(IDENTICAL, lessThan(C_DOUBLE, doubleLiteral(2.0)), TRUE),
                tupleDomain(C_DOUBLE, Domain.create(ValueSet.ofRanges(Range.lessThan(DOUBLE, 2.0)), false)));

        assertPredicateTranslates(
                comparison(IDENTICAL, lessThan(C_REAL, realLiteral(2.0f)), TRUE),
                tupleDomain(C_REAL, Domain.create(ValueSet.ofRanges(Range.lessThan(REAL, toReal(2.0f))), false)));

        // the operand is never true
        assertPredicateIsAlwaysFalse(
                comparison(IDENTICAL, and(lessThan(C_BIGINT, bigintLiteral(2L)), greaterThan(C_BIGINT, bigintLiteral(5L))), TRUE));

        // a partial domain is still worth extracting
        assertPredicateTranslates(
                comparison(IDENTICAL, and(lessThan(C_BIGINT, bigintLiteral(2L)), unprocessableExpression1(C_BIGINT)), TRUE),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L)), false)),
                unprocessableExpression1(C_BIGINT));

        // the operand yields no domain, so the predicate is kept as it is rather than rewritten to an equivalent form
        assertUnsupportedPredicate(
                comparison(IDENTICAL, unprocessableExpression1(C_BIGINT), TRUE));

        assertUnsupportedPredicate(
                comparison(IDENTICAL, unprocessableExpression1(C_BIGINT), FALSE));

        // the negated predicate is true also when the operand is null
        assertPredicateTranslates(
                not(comparison(IDENTICAL, lessThan(C_BIGINT, bigintLiteral(2L)), TRUE)),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 2L)), true)));

        assertPredicateTranslates(
                not(comparison(IDENTICAL, lessThan(C_BIGINT, bigintLiteral(2L)), FALSE)),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L)), true)));

        assertPredicateTranslates(
                not(comparison(IDENTICAL, isNull(C_BIGINT), TRUE)),
                tupleDomain(C_BIGINT, Domain.notNull(BIGINT)));

        // the column-wise union of the OR terms is their strict union, so the operand's domain is exact
        assertPredicateTranslates(
                not(comparison(IDENTICAL, or(lessThan(C_BIGINT, bigintLiteral(2L)), greaterThan(C_BIGINT, bigintLiteral(5L))), TRUE)),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 2L, true, 5L, true)), true)));

        // the operand's domain is not exact, so it cannot be complemented
        assertUnsupportedPredicate(
                not(comparison(IDENTICAL, and(lessThan(C_BIGINT, bigintLiteral(2L)), unprocessableExpression2(C_BIGINT)), TRUE)));

        assertUnsupportedPredicate(
                not(comparison(IDENTICAL, unprocessableExpression1(C_BIGINT), TRUE)));

        // the operand constrains more than one column
        assertUnsupportedPredicate(
                not(comparison(IDENTICAL, and(lessThan(C_BIGINT, bigintLiteral(2L)), lessThan(C_BIGINT_1, bigintLiteral(2L))), TRUE)));

        // The complement includes NaN and null, as does the negated Boolean identity.
        assertPredicateTranslates(
                not(comparison(IDENTICAL, lessThan(C_DOUBLE, doubleLiteral(2.0)), TRUE)),
                tupleDomain(C_DOUBLE, Domain.create(ValueSet.ofRanges(Range.lessThan(DOUBLE, 2.0)).complement(), true)));

        assertPredicateTranslates(
                not(comparison(IDENTICAL, lessThan(C_REAL, realLiteral(2.0f)), TRUE)),
                tupleDomain(C_REAL, Domain.create(ValueSet.ofRanges(Range.lessThan(REAL, toReal(2.0f))).complement(), true)));

        // an all or empty value set contains NaN exactly when it contains everything, so complementing it does not lose NaN
        assertPredicateTranslates(
                not(comparison(IDENTICAL, isNull(C_DOUBLE), TRUE)),
                tupleDomain(C_DOUBLE, Domain.notNull(DOUBLE)));

        assertPredicateTranslates(
                not(comparison(IDENTICAL, isNotNull(C_DOUBLE), TRUE)),
                tupleDomain(C_DOUBLE, Domain.onlyNull(DOUBLE)));

        // the operand is never true, so the negated predicate is true for every row, whatever the remaining expression
        assertPredicateIsAlwaysTrue(
                not(comparison(IDENTICAL, and(lessThan(C_BIGINT, bigintLiteral(2L)), greaterThan(C_BIGINT, bigintLiteral(5L))), TRUE)));

        assertPredicateIsAlwaysTrue(
                not(comparison(IDENTICAL, and(lessThan(C_BIGINT, bigintLiteral(2L)), greaterThan(C_BIGINT, bigintLiteral(5L)), unprocessableExpression1(C_BIGINT)), TRUE)));

        // a null constant does not test the operand for truth
        assertUnsupportedPredicate(
                comparison(IDENTICAL, lessThan(C_BIGINT, bigintLiteral(2L)), nullLiteral(BOOLEAN)));

        assertUnsupportedPredicate(
                not(comparison(IDENTICAL, lessThan(C_BIGINT, bigintLiteral(2L)), nullLiteral(BOOLEAN))));

        // both operands are constant, so there is no expression to extract a domain from
        assertUnsupportedPredicate(comparison(IDENTICAL, TRUE, TRUE));
        assertUnsupportedPredicate(comparison(IDENTICAL, FALSE, TRUE));
        assertUnsupportedPredicate(not(comparison(IDENTICAL, TRUE, TRUE)));
        assertUnsupportedPredicate(not(comparison(IDENTICAL, FALSE, TRUE)));
    }

    @Test
    public void testFromFlippedBasicComparisons()
    {
        // Test out the extraction of all basic comparisons where the reference literal ordering is flipped
        assertPredicateTranslates(
                comparison(GREATER_THAN, bigintLiteral(2L), C_BIGINT.toSymbolReference()),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                comparison(GREATER_THAN_OR_EQUAL, bigintLiteral(2L), C_BIGINT.toSymbolReference()),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                comparison(LESS_THAN, bigintLiteral(2L), C_BIGINT.toSymbolReference()),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                comparison(LESS_THAN_OR_EQUAL, bigintLiteral(2L), C_BIGINT.toSymbolReference()),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                comparison(EQUAL, bigintLiteral(2L), C_BIGINT.toSymbolReference()),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.equal(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                comparison(EQUAL, colorLiteral(COLOR_VALUE_1), C_COLOR.toSymbolReference()),
                tupleDomain(C_COLOR, Domain.create(ValueSet.of(COLOR, COLOR_VALUE_1), false)));

        assertPredicateTranslates(
                comparison(NOT_EQUAL, bigintLiteral(2L), C_BIGINT.toSymbolReference()),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L), Range.greaterThan(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                comparison(NOT_EQUAL, colorLiteral(COLOR_VALUE_1), C_COLOR.toSymbolReference()),
                tupleDomain(C_COLOR, Domain.create(ValueSet.of(COLOR, COLOR_VALUE_1).complement(), false)));

        assertPredicateTranslates(
                not(comparison(IDENTICAL, bigintLiteral(2L), C_BIGINT.toSymbolReference())),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 2L), Range.greaterThan(BIGINT, 2L)), true)));

        assertPredicateTranslates(
                not(comparison(IDENTICAL, colorLiteral(COLOR_VALUE_1), C_COLOR.toSymbolReference())),
                tupleDomain(C_COLOR, Domain.create(ValueSet.of(COLOR, COLOR_VALUE_1).complement(), true)));

        assertPredicateTranslates(
                not(comparison(IDENTICAL, nullLiteral(BIGINT), C_BIGINT.toSymbolReference())),
                tupleDomain(C_BIGINT, Domain.notNull(BIGINT)));
    }

    @Test
    public void testFromBasicComparisonsWithNulls()
    {
        // Test out the extraction of all basic comparisons with null literals
        assertPredicateIsAlwaysFalse(greaterThan(C_BIGINT, nullLiteral(BIGINT)));

        assertPredicateTranslates(
                greaterThan(C_VARCHAR, nullLiteral(VARCHAR)),
                tupleDomain(C_VARCHAR, Domain.create(ValueSet.none(VARCHAR), false)));

        assertPredicateIsAlwaysFalse(greaterThanOrEqual(C_BIGINT, nullLiteral(BIGINT)));
        assertPredicateIsAlwaysFalse(lessThan(C_BIGINT, nullLiteral(BIGINT)));
        assertPredicateIsAlwaysFalse(lessThanOrEqual(C_BIGINT, nullLiteral(BIGINT)));
        assertPredicateIsAlwaysFalse(equal(C_BIGINT, nullLiteral(BIGINT)));
        assertPredicateIsAlwaysFalse(equal(C_COLOR, nullLiteral(COLOR)));
        assertPredicateIsAlwaysFalse(notEqual(C_BIGINT, nullLiteral(BIGINT)));
        assertPredicateIsAlwaysFalse(notEqual(C_COLOR, nullLiteral(COLOR)));

        assertPredicateTranslates(
                isDistinctFrom(C_BIGINT, nullLiteral(BIGINT)),
                tupleDomain(C_BIGINT, Domain.notNull(BIGINT)));

        assertPredicateTranslates(
                isDistinctFrom(C_COLOR, nullLiteral(COLOR)),
                tupleDomain(C_COLOR, Domain.notNull(COLOR)));

        // Test complements
        assertPredicateIsAlwaysFalse(not(greaterThan(C_BIGINT, nullLiteral(BIGINT))));
        assertPredicateIsAlwaysFalse(not(greaterThanOrEqual(C_BIGINT, nullLiteral(BIGINT))));
        assertPredicateIsAlwaysFalse(not(lessThan(C_BIGINT, nullLiteral(BIGINT))));
        assertPredicateIsAlwaysFalse(not(lessThanOrEqual(C_BIGINT, nullLiteral(BIGINT))));
        assertPredicateIsAlwaysFalse(not(equal(C_BIGINT, nullLiteral(BIGINT))));
        assertPredicateIsAlwaysFalse(not(equal(C_COLOR, nullLiteral(COLOR))));
        assertPredicateIsAlwaysFalse(not(notEqual(C_BIGINT, nullLiteral(BIGINT))));
        assertPredicateIsAlwaysFalse(not(notEqual(C_COLOR, nullLiteral(COLOR))));

        assertPredicateTranslates(
                not(isDistinctFrom(C_BIGINT, nullLiteral(BIGINT))),
                tupleDomain(C_BIGINT, Domain.onlyNull(BIGINT)));

        assertPredicateTranslates(
                not(isDistinctFrom(C_COLOR, nullLiteral(COLOR))),
                tupleDomain(C_COLOR, Domain.onlyNull(COLOR)));
    }

    @Test
    public void testFromBasicComparisonsWithNaN()
    {
        Expression nanDouble = new Constant(DOUBLE, Double.NaN);

        assertPredicateIsAlwaysFalse(equal(C_DOUBLE, nanDouble));
        assertPredicateIsAlwaysFalse(greaterThan(C_DOUBLE, nanDouble));
        assertPredicateIsAlwaysFalse(greaterThanOrEqual(C_DOUBLE, nanDouble));
        assertPredicateIsAlwaysFalse(lessThan(C_DOUBLE, nanDouble));
        assertPredicateIsAlwaysFalse(lessThanOrEqual(C_DOUBLE, nanDouble));
        assertPredicateTranslates(notEqual(C_DOUBLE, nanDouble), tupleDomain(C_DOUBLE, Domain.notNull(DOUBLE)));
        assertPredicateTranslates(isDistinctFrom(C_DOUBLE, nanDouble), tupleDomain(C_DOUBLE, Domain.singleValue(DOUBLE, Double.NaN).complement()));

        assertPredicateTranslates(not(equal(C_DOUBLE, nanDouble)), tupleDomain(C_DOUBLE, Domain.notNull(DOUBLE)));
        assertPredicateTranslates(not(greaterThan(C_DOUBLE, nanDouble)), tupleDomain(C_DOUBLE, Domain.notNull(DOUBLE)));
        assertPredicateTranslates(not(greaterThanOrEqual(C_DOUBLE, nanDouble)), tupleDomain(C_DOUBLE, Domain.notNull(DOUBLE)));
        assertPredicateTranslates(not(lessThan(C_DOUBLE, nanDouble)), tupleDomain(C_DOUBLE, Domain.notNull(DOUBLE)));
        assertPredicateTranslates(not(lessThanOrEqual(C_DOUBLE, nanDouble)), tupleDomain(C_DOUBLE, Domain.notNull(DOUBLE)));
        assertPredicateIsAlwaysFalse(not(notEqual(C_DOUBLE, nanDouble)));
        assertPredicateTranslates(comparison(IDENTICAL, C_DOUBLE.toSymbolReference(), nanDouble), tupleDomain(C_DOUBLE, Domain.singleValue(DOUBLE, Double.NaN)));

        Expression nanReal = new Constant(REAL, toReal(Float.NaN));

        assertPredicateIsAlwaysFalse(equal(C_REAL, nanReal));
        assertPredicateIsAlwaysFalse(greaterThan(C_REAL, nanReal));
        assertPredicateIsAlwaysFalse(greaterThanOrEqual(C_REAL, nanReal));
        assertPredicateIsAlwaysFalse(lessThan(C_REAL, nanReal));
        assertPredicateIsAlwaysFalse(lessThanOrEqual(C_REAL, nanReal));
        assertPredicateTranslates(notEqual(C_REAL, nanReal), tupleDomain(C_REAL, Domain.notNull(REAL)));
        assertPredicateTranslates(isDistinctFrom(C_REAL, nanReal), tupleDomain(C_REAL, Domain.singleValue(REAL, toReal(Float.NaN)).complement()));

        assertPredicateTranslates(not(equal(C_REAL, nanReal)), tupleDomain(C_REAL, Domain.notNull(REAL)));
        assertPredicateTranslates(not(greaterThan(C_REAL, nanReal)), tupleDomain(C_REAL, Domain.notNull(REAL)));
        assertPredicateTranslates(not(greaterThanOrEqual(C_REAL, nanReal)), tupleDomain(C_REAL, Domain.notNull(REAL)));
        assertPredicateTranslates(not(lessThan(C_REAL, nanReal)), tupleDomain(C_REAL, Domain.notNull(REAL)));
        assertPredicateTranslates(not(lessThanOrEqual(C_REAL, nanReal)), tupleDomain(C_REAL, Domain.notNull(REAL)));
        assertPredicateIsAlwaysFalse(not(notEqual(C_REAL, nanReal)));
        assertPredicateTranslates(comparison(IDENTICAL, C_REAL.toSymbolReference(), nanReal), tupleDomain(C_REAL, Domain.singleValue(REAL, toReal(Float.NaN))));
    }

    @Test
    public void testFromCoercionComparisonsWithNaN()
    {
        Expression nanDouble = new Constant(DOUBLE, Double.NaN);

        assertPredicateIsAlwaysFalse(equal(cast(C_TINYINT, DOUBLE), nanDouble));
        assertPredicateIsAlwaysFalse(equal(cast(C_SMALLINT, DOUBLE), nanDouble));
        assertPredicateIsAlwaysFalse(equal(cast(C_INTEGER, DOUBLE), nanDouble));
    }

    @Test
    public void testIdenticalOverCoercedCast()
    {
        Expression decimal425 = new Constant(createDecimalType(20, 1), Decimals.encodeScaledValue(new BigDecimal("42.5"), 1));

        // CAST(c_integer AS bigint) IS NOT DISTINCT FROM BIGINT '42' holds exactly for c_integer = 42
        assertPredicateTranslates(
                comparison(IDENTICAL, cast(C_INTEGER, BIGINT), bigintLiteral(42L)),
                tupleDomain(C_INTEGER, Domain.singleValue(INTEGER, 42L)));
        assertPredicateTranslates(
                isDistinctFrom(cast(C_INTEGER, BIGINT), bigintLiteral(42L)),
                tupleDomain(C_INTEGER, Domain.create(ValueSet.ofRanges(Range.lessThan(INTEGER, 42L), Range.greaterThan(INTEGER, 42L)), true)));

        // no integer value casts to BIGINT '2147483648'
        assertPredicateIsAlwaysFalse(comparison(IDENTICAL, cast(C_INTEGER, BIGINT), bigintLiteral(Integer.MAX_VALUE + 1L)));
        assertPredicateIsAlwaysTrue(isDistinctFrom(cast(C_INTEGER, BIGINT), bigintLiteral(Integer.MAX_VALUE + 1L)));

        // no bigint value casts to DECIMAL '42.5'
        assertPredicateIsAlwaysFalse(comparison(IDENTICAL, cast(C_BIGINT, createDecimalType(20, 1)), decimal425));
        assertPredicateIsAlwaysTrue(isDistinctFrom(cast(C_BIGINT, createDecimalType(20, 1)), decimal425));
    }

    @Test
    public void testNonImplicitCastOnSymbolSide()
    {
        assertPredicateTranslates(
                equal(cast(C_TIMESTAMP, DATE), new Constant(DATE, DATE_VALUE)),
                tupleDomain(C_TIMESTAMP, Domain.create(ValueSet.ofRanges(Range.range(C_TIMESTAMP.type(), DATE_VALUE * 86_400_000_000L, true, (DATE_VALUE + 1) * 86_400_000_000L, false)), false)));
        assertUnsupportedPredicate(equal(
                cast(C_DECIMAL_12_2, BIGINT),
                bigintLiteral(135L)));
    }

    @Test
    public void testLegacyDomainExtraction()
    {
        Session legacySession = Session.builder(TEST_SESSION)
                .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, "false")
                .build();
        Expression timestampCast = equal(cast(C_TIMESTAMP, DATE), new Constant(DATE, DATE_VALUE));
        assertPredicateTranslates(legacySession, timestampCast, TupleDomain.all(), timestampCast);
        Expression approximateCast = equal(cast(C_BIGINT, DOUBLE), new Constant(DOUBLE, 12345.56));
        assertPredicateTranslates(legacySession, approximateCast, TupleDomain.all(), approximateCast);
        assertPredicateTranslates(
                legacySession,
                equal(cast(C_SMALLINT, BIGINT), new Constant(BIGINT, 123L)),
                tupleDomain(C_SMALLINT, Domain.singleValue(SMALLINT, 123L)),
                TRUE);
    }

    @Test
    public void testApproximateDomainsUseRegisteredPreimages()
    {
        assertPredicateTranslates(
                equal(cast(C_DECIMAL_12_2, DOUBLE), new Constant(DOUBLE, 12345.56)),
                tupleDomain(C_DECIMAL_12_2, Domain.singleValue(C_DECIMAL_12_2.type(), 1234556L)));
        assertPredicateTranslates(equal(cast(C_BIGINT, DOUBLE), new Constant(DOUBLE, 12345.56)), TupleDomain.none());
        assertPredicateTranslates(equal(cast(C_BIGINT, REAL), new Constant(REAL, toReal(12345.56f))), TupleDomain.none());
        assertPredicateTranslates(equal(cast(C_INTEGER, REAL), new Constant(REAL, toReal(12345.56f))), TupleDomain.none());
    }

    @Test
    public void testPredicateWithVarcharCastToDate()
    {
        long date = (long) DateTimeUtils.parseDate(utf8Slice("2005-9-10"));
        Domain spellings = Domain.create(ValueSet.ofRanges(
                        Range.lessThan(VARCHAR, utf8Slice("1")),
                        Range.range(VARCHAR, utf8Slice("2005-09-10"), true, utf8Slice("2005-09-11"), false),
                        Range.range(VARCHAR, utf8Slice("2005-9-10"), true, utf8Slice("2005-9-11"), false),
                        Range.greaterThanOrEqual(VARCHAR, utf8Slice(":"))),
                false);
        assertPredicateDerives(equal(cast(C_VARCHAR, DATE), new Constant(DATE, date)), tupleDomain(C_VARCHAR, spellings));
        assertPredicateDerives(comparison(IDENTICAL, cast(C_VARCHAR, DATE), new Constant(DATE, date)), tupleDomain(C_VARCHAR, spellings));

        // A two-digit day cannot be extended into another valid day, so its spellings can be excluded
        assertPredicateDerives(
                notEqual(cast(C_VARCHAR, DATE), new Constant(DATE, date)),
                tupleDomain(C_VARCHAR, Domain.create(ValueSet.ofRanges(
                                Range.lessThan(VARCHAR, utf8Slice("2005-09-10")),
                                Range.range(VARCHAR, utf8Slice("2005-09-11"), true, utf8Slice("2005-9-10"), false),
                                Range.greaterThanOrEqual(VARCHAR, utf8Slice("2005-9-11"))),
                        false)));

        // A bounded range includes the strings of every year it touches
        assertPredicateDerives(
                between(cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2001-01-31"))), new Constant(DATE, date)),
                tupleDomain(C_VARCHAR, Domain.create(ValueSet.ofRanges(
                                Range.lessThan(VARCHAR, utf8Slice("1")),
                                Range.range(VARCHAR, utf8Slice("2001-"), true, utf8Slice("2005."), false),
                                Range.greaterThanOrEqual(VARCHAR, utf8Slice(":"))),
                        false)));

        // String order does not follow year order across year lengths, so '305-01-01' sorts between '2006' and '9'.
        // A one-sided range includes years of every length and is not translated.
        assertUnsupportedPredicate(lessThan(cast(C_VARCHAR, DATE), new Constant(DATE, date)));
        assertUnsupportedPredicate(greaterThan(cast(C_VARCHAR, DATE), new Constant(DATE, date)));
    }

    @Test
    public void testLegacyPredicateWithVarcharCastToDate()
    {
        // =
        assertPredicateDerives(
                LEGACY_PREIMAGES_SESSION,
                equal(cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2005-9-10")))),
                tupleDomain(C_VARCHAR, Domain.create(ValueSet.ofRanges(
                                Range.lessThan(VARCHAR, utf8Slice("1")),
                                Range.range(VARCHAR, utf8Slice("2005-09-10"), true, utf8Slice("2005-09-11"), false),
                                Range.range(VARCHAR, utf8Slice("2005-9-10"), true, utf8Slice("2005-9-11"), false),
                                Range.greaterThan(VARCHAR, utf8Slice("9"))),
                        false)));
        // = with day ending with 9
        assertPredicateDerives(
                LEGACY_PREIMAGES_SESSION,
                equal(cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2005-09-09")))),
                tupleDomain(C_VARCHAR, Domain.create(ValueSet.ofRanges(
                                Range.lessThan(VARCHAR, utf8Slice("1")),
                                Range.range(VARCHAR, utf8Slice("2005-09-09"), true, utf8Slice("2005-09-0:"), false),
                                Range.range(VARCHAR, utf8Slice("2005-09-9"), true, utf8Slice("2005-09-:"), false),
                                Range.range(VARCHAR, utf8Slice("2005-9-09"), true, utf8Slice("2005-9-0:"), false),
                                Range.range(VARCHAR, utf8Slice("2005-9-9"), true, utf8Slice("2005-9-:"), false),
                                Range.greaterThan(VARCHAR, utf8Slice("9"))),
                        false)));
        assertPredicateDerives(
                LEGACY_PREIMAGES_SESSION,
                equal(cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2005-09-19")))),
                tupleDomain(C_VARCHAR, Domain.create(ValueSet.ofRanges(
                                Range.lessThan(VARCHAR, utf8Slice("1")),
                                Range.range(VARCHAR, utf8Slice("2005-09-19"), true, utf8Slice("2005-09-1:"), false),
                                Range.range(VARCHAR, utf8Slice("2005-9-19"), true, utf8Slice("2005-9-1:"), false),
                                Range.greaterThan(VARCHAR, utf8Slice("9"))),
                        false)));

        // IDENTICAL, same as = because the value is not null
        assertPredicateDerives(
                LEGACY_PREIMAGES_SESSION,
                comparison(IDENTICAL, cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2005-9-10")))),
                tupleDomain(C_VARCHAR, Domain.create(ValueSet.ofRanges(
                                Range.lessThan(VARCHAR, utf8Slice("1")),
                                Range.range(VARCHAR, utf8Slice("2005-09-10"), true, utf8Slice("2005-09-11"), false),
                                Range.range(VARCHAR, utf8Slice("2005-9-10"), true, utf8Slice("2005-9-11"), false),
                                Range.greaterThan(VARCHAR, utf8Slice("9"))),
                        false)));

        // !=
        assertPredicateDerives(
                LEGACY_PREIMAGES_SESSION,
                notEqual(cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2005-9-10")))),
                tupleDomain(C_VARCHAR, Domain.create(ValueSet.ofRanges(
                                Range.lessThan(VARCHAR, utf8Slice("2005-09-10")),
                                Range.range(VARCHAR, utf8Slice("2005-09-11"), true, utf8Slice("2005-9-10"), false),
                                Range.greaterThanOrEqual(VARCHAR, utf8Slice("2005-9-11"))),
                        false)));

        // != with single-digit day
        assertUnsupportedPredicate(
                LEGACY_PREIMAGES_SESSION,
                notEqual(cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2005-9-2")))));
        // != with day ending with 9
        assertUnsupportedPredicate(
                LEGACY_PREIMAGES_SESSION,
                notEqual(cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2005-09-09")))));
        assertPredicateDerives(
                LEGACY_PREIMAGES_SESSION,
                notEqual(cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2005-09-19")))),
                tupleDomain(C_VARCHAR, Domain.create(ValueSet.ofRanges(
                                Range.lessThan(VARCHAR, utf8Slice("2005-09-19")),
                                Range.range(VARCHAR, utf8Slice("2005-09-1:"), true, utf8Slice("2005-9-19"), false),
                                Range.greaterThanOrEqual(VARCHAR, utf8Slice("2005-9-1:"))),
                        false)));

        // <
        assertPredicateDerives(
                LEGACY_PREIMAGES_SESSION,
                lessThan(cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2005-9-10")))),
                tupleDomain(C_VARCHAR, Domain.create(ValueSet.ofRanges(
                                Range.lessThan(VARCHAR, utf8Slice("2006")),
                                Range.greaterThan(VARCHAR, utf8Slice("9"))),
                        false)));

        // >
        assertPredicateDerives(
                LEGACY_PREIMAGES_SESSION,
                greaterThan(cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2005-9-10")))),
                tupleDomain(C_VARCHAR, Domain.create(ValueSet.ofRanges(
                                Range.lessThan(VARCHAR, utf8Slice("1")),
                                Range.greaterThan(VARCHAR, utf8Slice("2004"))),
                        false)));

        // Regression test for https://github.com/trinodb/trino/issues/14954
        assertPredicateTranslates(
                LEGACY_PREIMAGES_SESSION,
                greaterThan(new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2001-01-31"))), cast(C_VARCHAR, DATE)),
                tupleDomain(
                        C_VARCHAR,
                        Domain.create(ValueSet.ofRanges(
                                        Range.lessThan(VARCHAR, utf8Slice("2002")),
                                        Range.greaterThan(VARCHAR, utf8Slice("9"))),
                                false)),
                greaterThan(new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2001-01-31"))), cast(C_VARCHAR, DATE)));

        // BETWEEN
        assertPredicateTranslates(
                LEGACY_PREIMAGES_SESSION,
                between(cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2001-01-31"))), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2005-09-10")))),
                tupleDomain(C_VARCHAR, Domain.create(ValueSet.ofRanges(
                                Range.lessThan(VARCHAR, utf8Slice("1")),
                                Range.range(VARCHAR, utf8Slice("2000"), false, utf8Slice("2006"), false),
                                Range.greaterThan(VARCHAR, utf8Slice("9"))),
                        false)),
                and(
                        greaterThanOrEqual(cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2001-01-31")))),
                        lessThanOrEqual(cast(C_VARCHAR, DATE), new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2005-09-10"))))));

        // Regression test for https://github.com/trinodb/trino/issues/14954
        assertPredicateTranslates(
                LEGACY_PREIMAGES_SESSION,
                between(new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2001-01-31"))), cast(C_VARCHAR, DATE), cast(C_VARCHAR_1, DATE)),
                tupleDomain(
                        C_VARCHAR,
                        Domain.create(ValueSet.ofRanges(
                                        Range.lessThan(VARCHAR, utf8Slice("2002")),
                                        Range.greaterThan(VARCHAR, utf8Slice("9"))),
                                false),
                        C_VARCHAR_1,
                        Domain.create(ValueSet.ofRanges(
                                        Range.lessThan(VARCHAR, utf8Slice("1")),
                                        Range.greaterThan(VARCHAR, utf8Slice("2000"))),
                                false)),
                and(
                        greaterThanOrEqual(new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2001-01-31"))), cast(C_VARCHAR, DATE)),
                        lessThanOrEqual(new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice("2001-01-31"))), cast(C_VARCHAR_1, DATE))));
    }

    @Test
    public void testComparisonOverCastOfNonDeterministicExpression()
    {
        Expression randomInteger = new Call(
                functionResolution.resolveFunction("random", fromTypes(INTEGER)),
                ImmutableList.of(new Constant(INTEGER, 5L)));

        assertUnsupportedPredicate(equal(cast(randomInteger, DOUBLE), doubleLiteral(1.5)));
        assertUnsupportedPredicate(notEqual(cast(randomInteger, DOUBLE), doubleLiteral(1.5)));
    }

    @Test
    public void testFromUnprocessableInPredicate()
    {
        assertUnsupportedPredicate(new In(unprocessableExpression1(C_BIGINT), ImmutableList.of(TRUE)));
        assertUnsupportedPredicate(new In(C_BOOLEAN.toSymbolReference(), ImmutableList.of(unprocessableExpression1(C_BOOLEAN))));
        assertUnsupportedPredicate(
                new In(C_BOOLEAN.toSymbolReference(), ImmutableList.of(TRUE, unprocessableExpression1(C_BOOLEAN))));
        assertPredicateTranslates(
                not(new In(C_BOOLEAN.toSymbolReference(), ImmutableList.of(unprocessableExpression1(C_BOOLEAN)))),
                tupleDomain(C_BOOLEAN, Domain.notNull(BOOLEAN)),
                not(equal(C_BOOLEAN, unprocessableExpression1(C_BOOLEAN))));
    }

    @Test
    public void testInPredicateWithBoolean()
    {
        testInPredicate(C_BOOLEAN, C_BOOLEAN_1, BOOLEAN, false, true);
    }

    @Test
    public void testInPredicateWithInteger()
    {
        testInPredicate(C_INTEGER, C_INTEGER_1, INTEGER, 1L, 2L);
    }

    @Test
    public void testInPredicateWithBigint()
    {
        testInPredicate(C_BIGINT, C_BIGINT_1, BIGINT, 1L, 2L);
    }

    @Test
    public void testInPredicateWithReal()
    {
        testInPredicateWithFloatingPoint(C_REAL, C_REAL_1, REAL, toReal(1), toReal(2), toReal(Float.NaN));
    }

    @Test
    public void testInPredicateWithDouble()
    {
        testInPredicateWithFloatingPoint(C_DOUBLE, C_DOUBLE_1, DOUBLE, 1., 2., Double.NaN);
    }

    @Test
    public void testInPredicateWithShortDecimal()
    {
        testInPredicate(C_DECIMAL_6_1, C_DECIMAL_6_1_1, createDecimalType(6, 1), 10L, 20L);
    }

    @Test
    public void testInPredicateWithLongDecimal()
    {
        testInPredicate(
                C_DECIMAL_21_3,
                C_DECIMAL_21_3_1,
                createDecimalType(21, 3),
                Decimals.encodeScaledValue(ONE, 3),
                Decimals.encodeScaledValue(TWO, 3));
    }

    @Test
    public void testInPredicateWithVarchar()
    {
        testInPredicate(
                C_VARCHAR,
                C_VARCHAR_1,
                VARCHAR,
                utf8Slice("first"),
                utf8Slice("second"));
    }

    private void testInPredicate(Symbol symbol, Symbol symbol2, Type type, Object one, Object two)
    {
        Expression oneExpression = new Constant(type, one);
        Expression twoExpression = new Constant(type, two);
        Expression nullExpression = new Constant(type, null);
        Expression otherSymbol = symbol2.toSymbolReference();

        // IN, single value
        assertPredicateTranslates(
                in(symbol, List.of(oneExpression)),
                tupleDomain(symbol, Domain.singleValue(type, one)));

        // IN, two values
        assertPredicateTranslates(
                in(symbol, List.of(oneExpression, twoExpression)),
                tupleDomain(symbol, Domain.multipleValues(type, List.of(one, two))));

        // IN, with null
        assertPredicateIsAlwaysFalse(
                in(symbol, List.of(nullExpression)));
        assertPredicateTranslates(
                in(symbol, List.of(oneExpression, nullExpression, twoExpression)),
                tupleDomain(symbol, Domain.multipleValues(type, List.of(one, two))));

        // IN, with expression
        assertUnsupportedPredicate(
                in(symbol, List.of(otherSymbol)));
        assertUnsupportedPredicate(
                in(symbol, List.of(oneExpression, otherSymbol, twoExpression)));
        assertUnsupportedPredicate(
                in(symbol, List.of(oneExpression, otherSymbol, twoExpression, nullExpression)));

        // NOT IN, single value
        assertPredicateTranslates(
                not(in(symbol, List.of(oneExpression))),
                tupleDomain(symbol, Domain.create(ValueSet.ofRanges(Range.lessThan(type, one), Range.greaterThan(type, one)), false)));

        // NOT IN, two values
        assertPredicateTranslates(
                not(in(symbol, List.of(oneExpression, twoExpression))),
                tupleDomain(symbol, Domain.create(
                        ValueSet.ofRanges(
                                Range.lessThan(type, one),
                                Range.range(type, one, false, two, false),
                                Range.greaterThan(type, two)),
                        false)));

        // NOT IN, with null
        assertPredicateIsAlwaysFalse(
                not(in(symbol, List.of(nullExpression))));
        assertPredicateTranslates(
                not(in(symbol, List.of(oneExpression, nullExpression, twoExpression))),
                TupleDomain.none(),
                TRUE);

        // NOT IN, with expression
        assertPredicateTranslates(
                not(in(symbol, List.of(otherSymbol))),
                tupleDomain(symbol, Domain.notNull(type)),
                not(equal(symbol, otherSymbol)));
        assertPredicateTranslates(
                not(in(symbol, List.of(oneExpression, otherSymbol, twoExpression))),
                tupleDomain(symbol, Domain.create(
                        ValueSet.ofRanges(
                                Range.lessThan(type, one),
                                Range.range(type, one, false, two, false),
                                Range.greaterThan(type, two)),
                        false)),
                not(equal(symbol, otherSymbol)));
        assertPredicateIsAlwaysFalse(
                not(in(symbol, List.of(oneExpression, otherSymbol, twoExpression, nullExpression))));
    }

    private void testInPredicateWithFloatingPoint(Symbol symbol, Symbol symbol2, Type type, Object one, Object two, Object nan)
    {
        Expression oneExpression = new Constant(type, one);
        Expression twoExpression = new Constant(type, two);
        Expression nanExpression = new Constant(type, nan);
        Expression nullExpression = new Constant(type, null);
        Expression otherSymbol = symbol2.toSymbolReference();

        // IN, single value
        assertPredicateTranslates(
                in(symbol, List.of(oneExpression)),
                tupleDomain(symbol, Domain.singleValue(type, one)));

        // IN, two values
        assertPredicateTranslates(
                in(symbol, List.of(oneExpression, twoExpression)),
                tupleDomain(symbol, Domain.multipleValues(type, List.of(one, two))));

        // IN, with null
        assertPredicateIsAlwaysFalse(
                in(symbol, List.of(nullExpression)));
        assertPredicateTranslates(
                in(symbol, List.of(oneExpression, nullExpression, twoExpression)),
                tupleDomain(symbol, Domain.multipleValues(type, List.of(one, two))));

        // IN, with NaN
        assertPredicateIsAlwaysFalse(
                in(symbol, List.of(nanExpression)));
        assertPredicateTranslates(
                in(symbol, List.of(oneExpression, nanExpression, twoExpression)),
                tupleDomain(symbol, Domain.multipleValues(type, List.of(one, two))));

        // IN, with null and NaN
        assertPredicateIsAlwaysFalse(
                in(symbol, List.of(nanExpression, nullExpression)));
        assertPredicateTranslates(
                in(symbol, List.of(oneExpression, nanExpression, twoExpression, nullExpression)),
                tupleDomain(symbol, Domain.multipleValues(type, List.of(one, two))));

        // IN, with expression
        assertUnsupportedPredicate(
                in(symbol, List.of(otherSymbol)));
        assertUnsupportedPredicate(
                in(symbol, List.of(oneExpression, otherSymbol, twoExpression)));
        assertUnsupportedPredicate(
                in(symbol, List.of(oneExpression, otherSymbol, twoExpression, nanExpression)));
        assertUnsupportedPredicate(
                in(symbol, List.of(oneExpression, otherSymbol, twoExpression, nullExpression)));
        assertUnsupportedPredicate(
                in(symbol, List.of(oneExpression, otherSymbol, nanExpression, twoExpression, nullExpression)));

        // NOT IN, single value
        assertPredicateTranslates(
                not(in(symbol, List.of(oneExpression))),
                tupleDomain(symbol, Domain.notNull(type)),
                not(equal(symbol, oneExpression)));

        // NOT IN, two values
        assertPredicateTranslates(
                not(in(symbol, List.of(oneExpression, twoExpression))),
                tupleDomain(symbol, Domain.notNull(type)),
                not(in(symbol, List.of(oneExpression, twoExpression))));

        // NOT IN, with null
        assertPredicateIsAlwaysFalse(
                not(in(symbol, List.of(nullExpression))));
        assertPredicateIsAlwaysFalse(
                not(in(symbol, List.of(oneExpression, nullExpression, twoExpression))));

        // NOT IN, with NaN
        assertPredicateTranslates(
                not(in(symbol, List.of(nanExpression))),
                tupleDomain(symbol, Domain.notNull(type)));
        assertPredicateTranslates(
                not(in(symbol, List.of(oneExpression, nanExpression, twoExpression))),
                tupleDomain(symbol, Domain.notNull(type)),
                not(in(symbol, List.of(oneExpression, twoExpression))));

        // NOT IN, with null and NaN
        assertPredicateIsAlwaysFalse(
                not(in(symbol, List.of(nanExpression, nullExpression))));
        assertPredicateIsAlwaysFalse(
                not(in(symbol, List.of(oneExpression, nanExpression, twoExpression, nullExpression))));

        // NOT IN, with expression
        assertPredicateTranslates(
                not(in(symbol, List.of(otherSymbol))),
                tupleDomain(symbol, Domain.notNull(type)),
                not(equal(symbol, otherSymbol)));
        assertPredicateTranslates(
                not(in(symbol, List.of(oneExpression, otherSymbol, twoExpression))),
                tupleDomain(symbol, Domain.notNull(type)),
                not(in(symbol, List.of(oneExpression, otherSymbol, twoExpression))));
        assertPredicateTranslates(
                not(in(symbol, List.of(oneExpression, otherSymbol, twoExpression, nanExpression))),
                tupleDomain(symbol, Domain.notNull(type)),
                not(in(symbol, List.of(oneExpression, otherSymbol, twoExpression))));
        assertPredicateIsAlwaysFalse(
                not(in(symbol, List.of(oneExpression, otherSymbol, twoExpression, nullExpression))));
        assertPredicateIsAlwaysFalse(
                not(in(symbol, List.of(oneExpression, otherSymbol, nanExpression, twoExpression, nullExpression))));
    }

    @Test
    public void testInPredicateWithEquitableType()
    {
        assertPredicateTranslates(
                in(C_COLOR, ImmutableList.of(colorLiteral(COLOR_VALUE_1))),
                tupleDomain(C_COLOR, Domain.singleValue(COLOR, COLOR_VALUE_1)));

        assertPredicateTranslates(
                in(C_COLOR, ImmutableList.of(colorLiteral(COLOR_VALUE_1), colorLiteral(COLOR_VALUE_2))),
                tupleDomain(C_COLOR, Domain.create(ValueSet.of(COLOR, COLOR_VALUE_1, COLOR_VALUE_2), false)));

        assertPredicateTranslates(
                not(in(C_COLOR, ImmutableList.of(colorLiteral(COLOR_VALUE_1), colorLiteral(COLOR_VALUE_2)))),
                tupleDomain(C_COLOR, Domain.create(ValueSet.of(COLOR, COLOR_VALUE_1, COLOR_VALUE_2).complement(), false)));
    }

    @Test
    public void testFromStructuralTypeEquality()
    {
        // Equality and identity with a value without nested NULL or NaN select exactly the value

        assertPredicateTranslates(equal(C_ROW, new Constant(ROW_TYPE, ROW_VALUE_1)), tupleDomain(C_ROW, Domain.singleValue(ROW_TYPE, ROW_VALUE_1)));
        assertPredicateTranslates(equal(C_ARRAY, new Constant(ARRAY_TYPE, ARRAY_VALUE_1)), tupleDomain(C_ARRAY, Domain.singleValue(ARRAY_TYPE, ARRAY_VALUE_1)));
        assertPredicateTranslates(equal(C_MAP, new Constant(MAP_TYPE, MAP_VALUE_1)), tupleDomain(C_MAP, Domain.singleValue(MAP_TYPE, MAP_VALUE_1)));

        assertPredicateTranslates(isNotDistinctFrom(C_ROW, new Constant(ROW_TYPE, ROW_VALUE_1)), tupleDomain(C_ROW, Domain.singleValue(ROW_TYPE, ROW_VALUE_1)));
        assertPredicateTranslates(isNotDistinctFrom(C_ARRAY, new Constant(ARRAY_TYPE, ARRAY_VALUE_1)), tupleDomain(C_ARRAY, Domain.singleValue(ARRAY_TYPE, ARRAY_VALUE_1)));
        assertPredicateTranslates(isNotDistinctFrom(C_MAP, new Constant(MAP_TYPE, MAP_VALUE_1)), tupleDomain(C_MAP, Domain.singleValue(MAP_TYPE, MAP_VALUE_1)));

        Block emptyArray = arrayBlockOf(DOUBLE);
        assertPredicateTranslates(equal(C_ARRAY, new Constant(ARRAY_TYPE, emptyArray)), tupleDomain(C_ARRAY, Domain.singleValue(ARRAY_TYPE, emptyArray)));
        SqlMap emptyMap = sqlMapOf(INTEGER, DOUBLE, Map.of());
        assertPredicateTranslates(equal(C_MAP, new Constant(MAP_TYPE, emptyMap)), tupleDomain(C_MAP, Domain.singleValue(MAP_TYPE, emptyMap)));
    }

    @Test
    public void testFromNestedStructuralTypeEquality()
    {
        // Equality with a value without NULL or NaN at any depth selects exactly the value

        SqlRow rowOfArray = sqlRowOf(ROW_OF_ARRAY_TYPE, List.of(1.0, 3.0));
        assertPredicateTranslates(
                equal(C_ROW_OF_ARRAY, new Constant(ROW_OF_ARRAY_TYPE, rowOfArray)),
                tupleDomain(C_ROW_OF_ARRAY, Domain.singleValue(ROW_OF_ARRAY_TYPE, rowOfArray)));
        Block arrayOfRow = arrayBlockOf(ROW_TYPE, List.of(50L, 5.0), List.of(40L, 4.0));
        assertPredicateTranslates(
                equal(C_ARRAY_OF_ROW, new Constant(ARRAY_OF_ROW_TYPE, arrayOfRow)),
                tupleDomain(C_ARRAY_OF_ROW, Domain.singleValue(ARRAY_OF_ROW_TYPE, arrayOfRow)));
        SqlMap mapOfRow = sqlMapOf(INTEGER, ROW_TYPE, Map.of(1L, List.of(50L, 5.0)));
        assertPredicateTranslates(
                equal(C_MAP_OF_ROW, new Constant(MAP_OF_ROW_TYPE, mapOfRow)),
                tupleDomain(C_MAP_OF_ROW, Domain.singleValue(MAP_OF_ROW_TYPE, mapOfRow)));
        Block arrayOfArray = arrayBlockOf(ARRAY_TYPE, List.of(1.0), List.of(2.0, 3.0));
        assertPredicateTranslates(
                equal(C_ARRAY_OF_ARRAY, new Constant(ARRAY_OF_ARRAY_TYPE, arrayOfArray)),
                tupleDomain(C_ARRAY_OF_ARRAY, Domain.singleValue(ARRAY_OF_ARRAY_TYPE, arrayOfArray)));
        SqlRow rowOfMapOfArray = sqlRowOf(ROW_OF_MAP_OF_ARRAY_TYPE, 1L, Map.of(1L, List.of(1.0, 3.0)));
        assertPredicateTranslates(
                equal(C_ROW_OF_MAP_OF_ARRAY, new Constant(ROW_OF_MAP_OF_ARRAY_TYPE, rowOfMapOfArray)),
                tupleDomain(C_ROW_OF_MAP_OF_ARRAY, Domain.singleValue(ROW_OF_MAP_OF_ARRAY_TYPE, rowOfMapOfArray)));
    }

    @Test
    public void testFromStructuralTypeEqualityWithNulls()
    {
        // Equality with a value with a nested NULL is never true, but a domain of the value contains it. Identity
        // with the value is exact, but its domain translates back to that equality.

        assertUnsupportedPredicate(equal(C_ROW, new Constant(ROW_TYPE, sqlRowOf(ROW_TYPE, 50L, null))));
        assertUnsupportedPredicate(equal(C_ARRAY, new Constant(ARRAY_TYPE, arrayBlockOf(DOUBLE, 1.0, null))));
        assertUnsupportedPredicate(equal(C_MAP, new Constant(MAP_TYPE, sqlMapOf(INTEGER, DOUBLE, singletonMap(1L, null)))));

        assertUnsupportedPredicate(isNotDistinctFrom(C_ROW, new Constant(ROW_TYPE, sqlRowOf(ROW_TYPE, 50L, null))));
        assertUnsupportedPredicate(isNotDistinctFrom(C_ARRAY, new Constant(ARRAY_TYPE, arrayBlockOf(DOUBLE, 1.0, null))));
        assertUnsupportedPredicate(isNotDistinctFrom(C_MAP, new Constant(MAP_TYPE, sqlMapOf(INTEGER, DOUBLE, singletonMap(1L, null)))));

        assertUnsupportedPredicate(equal(C_ROW_OF_ARRAY, new Constant(ROW_OF_ARRAY_TYPE, sqlRowOf(ROW_OF_ARRAY_TYPE, Arrays.asList(1.0, null)))));
        assertUnsupportedPredicate(equal(C_ARRAY_OF_ROW, new Constant(ARRAY_OF_ROW_TYPE, arrayBlockOf(ROW_TYPE, List.of(50L, 5.0), Arrays.asList(40L, null)))));
        assertUnsupportedPredicate(equal(C_MAP_OF_ROW, new Constant(MAP_OF_ROW_TYPE, sqlMapOf(INTEGER, ROW_TYPE, Map.of(1L, Arrays.asList(50L, null))))));
        assertUnsupportedPredicate(equal(C_ARRAY_OF_ARRAY, new Constant(ARRAY_OF_ARRAY_TYPE, arrayBlockOf(ARRAY_TYPE, List.of(1.0), Arrays.asList(2.0, null)))));
        assertUnsupportedPredicate(equal(C_ROW_OF_MAP_OF_ARRAY, new Constant(ROW_OF_MAP_OF_ARRAY_TYPE, sqlRowOf(ROW_OF_MAP_OF_ARRAY_TYPE, 1L, Map.of(1L, Arrays.asList(1.0, null))))));
    }

    @Test
    public void testFromStructuralTypeEqualityWithNaN()
    {
        // Equality with a value with a nested NaN is never true, but a domain of the value contains it. Identity
        // with the value is exact, but its domain translates back to that equality.

        assertUnsupportedPredicate(equal(C_ROW, new Constant(ROW_TYPE, sqlRowOf(ROW_TYPE, 50L, Double.NaN))));
        assertUnsupportedPredicate(equal(C_ARRAY, new Constant(ARRAY_TYPE, arrayBlockOf(DOUBLE, 1.0, Double.NaN))));
        assertUnsupportedPredicate(equal(C_MAP, new Constant(MAP_TYPE, sqlMapOf(INTEGER, DOUBLE, Map.of(1L, Double.NaN)))));

        assertUnsupportedPredicate(isNotDistinctFrom(C_ROW, new Constant(ROW_TYPE, sqlRowOf(ROW_TYPE, 50L, Double.NaN))));
        assertUnsupportedPredicate(isNotDistinctFrom(C_ARRAY, new Constant(ARRAY_TYPE, arrayBlockOf(DOUBLE, 1.0, Double.NaN))));
        assertUnsupportedPredicate(isNotDistinctFrom(C_MAP, new Constant(MAP_TYPE, sqlMapOf(INTEGER, DOUBLE, Map.of(1L, Double.NaN)))));

        assertUnsupportedPredicate(equal(C_ROW_OF_ARRAY, new Constant(ROW_OF_ARRAY_TYPE, sqlRowOf(ROW_OF_ARRAY_TYPE, List.of(1.0, Double.NaN)))));
        assertUnsupportedPredicate(equal(C_ARRAY_OF_ROW, new Constant(ARRAY_OF_ROW_TYPE, arrayBlockOf(ROW_TYPE, List.of(50L, 5.0), List.of(40L, Double.NaN)))));
        assertUnsupportedPredicate(equal(C_MAP_OF_ROW, new Constant(MAP_OF_ROW_TYPE, sqlMapOf(INTEGER, ROW_TYPE, Map.of(1L, List.of(50L, Double.NaN))))));
        assertUnsupportedPredicate(equal(C_ARRAY_OF_ARRAY, new Constant(ARRAY_OF_ARRAY_TYPE, arrayBlockOf(ARRAY_TYPE, List.of(1.0), List.of(2.0, Double.NaN)))));
        assertUnsupportedPredicate(equal(C_ROW_OF_MAP_OF_ARRAY, new Constant(ROW_OF_MAP_OF_ARRAY_TYPE, sqlRowOf(ROW_OF_MAP_OF_ARRAY_TYPE, 1L, Map.of(1L, List.of(1.0, Double.NaN))))));

        ArrayType realArrayType = new ArrayType(REAL);
        assertUnsupportedPredicate(equal(new Symbol(realArrayType, "c_real_array"), new Constant(realArrayType, arrayBlockOf(REAL, Float.NaN))));
        ArrayType numberArrayType = new ArrayType(NUMBER);
        assertUnsupportedPredicate(equal(new Symbol(numberArrayType, "c_number_array"), new Constant(numberArrayType, arrayBlockOf(NUMBER, TrinoNumber.from(new TrinoNumber.NotANumber())))));
    }

    @Test
    public void testFromStructuralTypeEqualityWithNullsAndNaN()
    {
        // Equality with a value with both a nested NULL and NaN is never true, but a domain of the value contains it

        assertUnsupportedPredicate(equal(C_ROW, new Constant(ROW_TYPE, sqlRowOf(ROW_TYPE, null, Double.NaN))));
        assertUnsupportedPredicate(equal(C_ARRAY, new Constant(ARRAY_TYPE, arrayBlockOf(DOUBLE, null, Double.NaN))));
        Map<Long, Double> nullAndNaN = new HashMap<>();
        nullAndNaN.put(1L, null);
        nullAndNaN.put(2L, Double.NaN);
        assertUnsupportedPredicate(equal(C_MAP, new Constant(MAP_TYPE, sqlMapOf(INTEGER, DOUBLE, nullAndNaN))));

        assertUnsupportedPredicate(equal(C_ROW_OF_ARRAY, new Constant(ROW_OF_ARRAY_TYPE, sqlRowOf(ROW_OF_ARRAY_TYPE, Arrays.asList(null, Double.NaN)))));
        assertUnsupportedPredicate(equal(C_ARRAY_OF_ROW, new Constant(ARRAY_OF_ROW_TYPE, arrayBlockOf(ROW_TYPE, Arrays.asList(null, 5.0), List.of(40L, Double.NaN)))));
        assertUnsupportedPredicate(equal(C_MAP_OF_ROW, new Constant(MAP_OF_ROW_TYPE, sqlMapOf(INTEGER, ROW_TYPE, Map.of(1L, Arrays.asList(50L, null), 2L, List.of(40L, Double.NaN))))));
        assertUnsupportedPredicate(equal(C_ARRAY_OF_ARRAY, new Constant(ARRAY_OF_ARRAY_TYPE, arrayBlockOf(ARRAY_TYPE, singletonList(null), List.of(Double.NaN)))));
        assertUnsupportedPredicate(equal(C_ROW_OF_MAP_OF_ARRAY, new Constant(ROW_OF_MAP_OF_ARRAY_TYPE, sqlRowOf(ROW_OF_MAP_OF_ARRAY_TYPE, null, Map.of(1L, List.of(Double.NaN))))));
    }

    @Test
    public void testFromStructuralTypeInPredicate()
    {
        // IN with values without nested NULL or NaN selects exactly the values

        assertPredicateTranslates(
                in(C_ROW, ImmutableList.of(new Constant(ROW_TYPE, ROW_VALUE_1), new Constant(ROW_TYPE, ROW_VALUE_2))),
                tupleDomain(C_ROW, Domain.multipleValues(ROW_TYPE, ImmutableList.of(ROW_VALUE_1, ROW_VALUE_2))));
        assertPredicateTranslates(
                in(C_ARRAY, ImmutableList.of(new Constant(ARRAY_TYPE, ARRAY_VALUE_1), new Constant(ARRAY_TYPE, ARRAY_VALUE_2))),
                tupleDomain(C_ARRAY, Domain.multipleValues(ARRAY_TYPE, ImmutableList.of(ARRAY_VALUE_1, ARRAY_VALUE_2))));
        assertPredicateTranslates(
                in(C_MAP, ImmutableList.of(new Constant(MAP_TYPE, MAP_VALUE_1), new Constant(MAP_TYPE, MAP_VALUE_2))),
                tupleDomain(C_MAP, Domain.multipleValues(MAP_TYPE, ImmutableList.of(MAP_VALUE_1, MAP_VALUE_2))));
    }

    @Test
    public void testFromStructuralTypeInPredicateWithNeverTrueValues()
    {
        // Equality with NULL or a value with a nested NULL or NaN is never true, so it doesn't change which rows the
        // IN selects

        assertPredicateTranslates(
                in(C_ROW, ImmutableList.of(new Constant(ROW_TYPE, ROW_VALUE_1), nullLiteral(ROW_TYPE))),
                tupleDomain(C_ROW, Domain.singleValue(ROW_TYPE, ROW_VALUE_1)));
        assertPredicateTranslates(
                in(C_ROW, ImmutableList.of(new Constant(ROW_TYPE, ROW_VALUE_1), new Constant(ROW_TYPE, sqlRowOf(ROW_TYPE, 50L, null)))),
                tupleDomain(C_ROW, Domain.singleValue(ROW_TYPE, ROW_VALUE_1)));
        assertPredicateTranslates(
                in(C_ARRAY, ImmutableList.of(new Constant(ARRAY_TYPE, ARRAY_VALUE_1), new Constant(ARRAY_TYPE, arrayBlockOf(DOUBLE, 1.0, Double.NaN)))),
                tupleDomain(C_ARRAY, Domain.singleValue(ARRAY_TYPE, ARRAY_VALUE_1)));
        assertPredicateTranslates(
                in(C_MAP, ImmutableList.of(new Constant(MAP_TYPE, MAP_VALUE_1), new Constant(MAP_TYPE, sqlMapOf(INTEGER, DOUBLE, singletonMap(1L, null))))),
                tupleDomain(C_MAP, Domain.singleValue(MAP_TYPE, MAP_VALUE_1)));
        assertPredicateTranslates(
                in(C_ROW, ImmutableList.of(new Constant(ROW_TYPE, sqlRowOf(ROW_TYPE, 50L, null)), new Constant(ROW_TYPE, sqlRowOf(ROW_TYPE, null, Double.NaN)))),
                TupleDomain.none());
    }

    @Test
    public void testFromStructuralTypeComparisonsWithNullResult()
    {
        // These comparisons are NULL for some values with a nested NULL that their domains contain, e.g. the domain
        // of c_row <> ROW(50, 5e0) contains ROW(50, NULL), for which it is NULL

        assertUnsupportedPredicate(notEqual(C_ROW, new Constant(ROW_TYPE, ROW_VALUE_1)));
        assertUnsupportedPredicate(notEqual(C_ARRAY, new Constant(ARRAY_TYPE, ARRAY_VALUE_1)));
        assertUnsupportedPredicate(notEqual(C_MAP, new Constant(MAP_TYPE, MAP_VALUE_1)));

        assertUnsupportedPredicate(greaterThan(C_ROW, new Constant(ROW_TYPE, ROW_VALUE_1)));
        assertUnsupportedPredicate(greaterThan(C_ARRAY, new Constant(ARRAY_TYPE, ARRAY_VALUE_1)));

        assertUnsupportedPredicate(not(in(C_ROW, ImmutableList.of(new Constant(ROW_TYPE, ROW_VALUE_1)))));
        assertUnsupportedPredicate(not(in(C_ARRAY, ImmutableList.of(new Constant(ARRAY_TYPE, ARRAY_VALUE_1)))));
        assertUnsupportedPredicate(not(in(C_MAP, ImmutableList.of(new Constant(MAP_TYPE, MAP_VALUE_1)))));
    }

    @Test
    public void testFromStructuralTypeIsDistinctFrom()
    {
        // The domain is exact, but translates back to c_row IS NULL OR c_row <> ROW(50, 5e0), which is NULL for
        // ROW(50, NULL)

        assertUnsupportedPredicate(isDistinctFrom(C_ROW, new Constant(ROW_TYPE, ROW_VALUE_1)));
        assertUnsupportedPredicate(isDistinctFrom(C_ARRAY, new Constant(ARRAY_TYPE, ARRAY_VALUE_1)));
        assertUnsupportedPredicate(isDistinctFrom(C_MAP, new Constant(MAP_TYPE, MAP_VALUE_1)));
    }

    @Test
    public void testFromComplementedStructuralTypeEquality()
    {
        // The complement of an equality's domain contains values with a nested NULL, for which the equality is NULL

        Constant row = new Constant(ROW_TYPE, ROW_VALUE_1);
        assertUnsupportedPredicate(or(not(equal(C_ROW, row)), equal(C_ROW, row)));
        // NOT (c_row = ...) is the IR form of <>, so this complements <>, even though it is equivalent to the equality
        assertUnsupportedPredicate(not(not(equal(C_ROW, row))));
    }

    @Test
    public void testFromStructuralTypeInPredicateWithNonConstant()
    {
        // A non-constant value can be equal to any value

        assertUnsupportedPredicate(in(C_ROW, ImmutableList.of(new Constant(ROW_TYPE, ROW_VALUE_1), new Symbol(ROW_TYPE, "c_row_1").toSymbolReference())));
    }

    @Test
    public void testFromStructuralTypeNullPredicates()
    {
        // Unlike a nested NULL, a NULL value is described by the domain's null flag, and = and <> with it are never
        // true

        assertPredicateTranslates(isNull(C_ROW), tupleDomain(C_ROW, Domain.onlyNull(ROW_TYPE)));
        assertPredicateTranslates(isNotNull(C_ROW), tupleDomain(C_ROW, Domain.notNull(ROW_TYPE)));
        assertPredicateTranslates(isNull(C_ARRAY), tupleDomain(C_ARRAY, Domain.onlyNull(ARRAY_TYPE)));
        assertPredicateTranslates(isNotNull(C_ARRAY), tupleDomain(C_ARRAY, Domain.notNull(ARRAY_TYPE)));
        assertPredicateTranslates(isNull(C_MAP), tupleDomain(C_MAP, Domain.onlyNull(MAP_TYPE)));
        assertPredicateTranslates(isNotNull(C_MAP), tupleDomain(C_MAP, Domain.notNull(MAP_TYPE)));

        assertPredicateTranslates(equal(C_ROW, nullLiteral(ROW_TYPE)), TupleDomain.none());
        assertPredicateTranslates(notEqual(C_ROW, nullLiteral(ROW_TYPE)), TupleDomain.none());
        assertPredicateTranslates(isNotDistinctFrom(C_ROW, nullLiteral(ROW_TYPE)), tupleDomain(C_ROW, Domain.onlyNull(ROW_TYPE)));
        assertPredicateTranslates(isDistinctFrom(C_ROW, nullLiteral(ROW_TYPE)), tupleDomain(C_ROW, Domain.notNull(ROW_TYPE)));
    }

    @Test
    public void testFromStructuralTypeLogicalPredicates()
    {
        Constant row1 = new Constant(ROW_TYPE, ROW_VALUE_1);
        Constant row2 = new Constant(ROW_TYPE, ROW_VALUE_2);
        assertPredicateTranslates(or(equal(C_ROW, row1), equal(C_ROW, row2)), tupleDomain(C_ROW, Domain.multipleValues(ROW_TYPE, ImmutableList.of(ROW_VALUE_1, ROW_VALUE_2))));
        assertPredicateTranslates(and(equal(C_ROW, row1), equal(C_ROW, row2)), TupleDomain.none());
        assertPredicateTranslates(
                and(equal(C_ROW, row1), greaterThan(C_BIGINT, bigintLiteral(5L))),
                tupleDomain(C_ROW, Domain.singleValue(ROW_TYPE, ROW_VALUE_1), C_BIGINT, Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 5L)), false)));

        // NOT distributes over OR, so the equality is complemented and only the other column is extracted
        assertPredicateTranslates(
                not(or(equal(C_ROW, row1), greaterThan(C_BIGINT, bigintLiteral(3L)))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 3L)), false)),
                not(equal(C_ROW, row1)));
    }

    @Test
    public void testStructuralTypeRoundTrip()
    {
        // A domain translated to a predicate translates back to the same domain

        TupleDomain<Symbol> singleValues = tupleDomain(ImmutableMap.of(
                C_ROW, Domain.singleValue(ROW_TYPE, ROW_VALUE_1),
                C_ARRAY, Domain.singleValue(ARRAY_TYPE, ARRAY_VALUE_1),
                C_MAP, Domain.singleValue(MAP_TYPE, MAP_VALUE_1)));
        assertPredicateTranslates(toPredicate(singleValues), singleValues);

        TupleDomain<Symbol> multipleValuesOrNull = tupleDomain(ImmutableMap.of(
                C_ROW, Domain.create(ValueSet.of(ROW_TYPE, ROW_VALUE_1, ROW_VALUE_2), true),
                C_ARRAY, Domain.create(ValueSet.of(ARRAY_TYPE, ARRAY_VALUE_1, ARRAY_VALUE_2), true),
                C_MAP, Domain.create(ValueSet.of(MAP_TYPE, MAP_VALUE_1, MAP_VALUE_2), true)));
        assertPredicateTranslates(toPredicate(multipleValuesOrNull), multipleValuesOrNull);
    }

    @Test
    public void testFromInPredicateWithCastsAndNulls()
    {
        assertPredicateIsAlwaysFalse(new In(
                C_BIGINT.toSymbolReference(),
                ImmutableList.of(new Constant(BIGINT, null))));

        assertPredicateIsAlwaysFalse(not(new In(
                cast(C_SMALLINT, BIGINT),
                ImmutableList.of(new Constant(BIGINT, null)))));
    }

    @Test
    public void testFromBetweenPredicate()
    {
        assertPredicateTranslates(
                between(C_BIGINT, bigintLiteral(1L), bigintLiteral(2L)),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 1L, true, 2L, true)), false)));

        assertPredicateIsAlwaysFalse(between(C_BIGINT, bigintLiteral(1L), nullLiteral(BIGINT)));

        // Test complements
        assertPredicateTranslates(
                not(between(C_BIGINT, bigintLiteral(1L), bigintLiteral(2L))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 1L), Range.greaterThan(BIGINT, 2L)), false)));

        assertPredicateTranslates(
                not(between(C_BIGINT, bigintLiteral(1L), nullLiteral(BIGINT))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 1L)), false)));
    }

    @Test
    public void testFromIsNullPredicate()
    {
        assertPredicateTranslates(
                isNull(C_BIGINT),
                tupleDomain(C_BIGINT, Domain.onlyNull(BIGINT)));

        assertPredicateTranslates(
                isNull(C_HYPER_LOG_LOG),
                tupleDomain(C_HYPER_LOG_LOG, Domain.onlyNull(HYPER_LOG_LOG)));

        assertPredicateTranslates(
                not(isNull(C_BIGINT)),
                tupleDomain(C_BIGINT, Domain.notNull(BIGINT)));

        assertPredicateTranslates(
                not(isNull(C_HYPER_LOG_LOG)),
                tupleDomain(C_HYPER_LOG_LOG, Domain.notNull(HYPER_LOG_LOG)));
    }

    @Test
    public void testFromIsNotNullPredicate()
    {
        assertPredicateTranslates(
                isNotNull(C_BIGINT),
                tupleDomain(C_BIGINT, Domain.notNull(BIGINT)));

        assertPredicateTranslates(
                isNotNull(C_HYPER_LOG_LOG),
                tupleDomain(C_HYPER_LOG_LOG, Domain.notNull(HYPER_LOG_LOG)));

        assertPredicateTranslates(
                not(isNotNull(C_BIGINT)),
                tupleDomain(C_BIGINT, Domain.onlyNull(BIGINT)));

        assertPredicateTranslates(
                not(isNotNull(C_HYPER_LOG_LOG)),
                tupleDomain(C_HYPER_LOG_LOG, Domain.onlyNull(HYPER_LOG_LOG)));
    }

    @Test
    public void testFromBooleanLiteralPredicate()
    {
        assertPredicateIsAlwaysTrue(TRUE);
        assertPredicateIsAlwaysFalse(not(TRUE));
        assertPredicateIsAlwaysFalse(FALSE);
        assertPredicateIsAlwaysTrue(not(FALSE));
    }

    @Test
    public void testFromNullLiteralPredicate()
    {
        assertPredicateIsAlwaysFalse(nullLiteral(BOOLEAN));
        assertPredicateIsAlwaysFalse(not(nullLiteral(BOOLEAN)));
    }

    @Test
    public void testConjunctExpression()
    {
        Expression expression = and(
                comparison(GREATER_THAN, C_DOUBLE.toSymbolReference(), doubleLiteral(0)),
                comparison(GREATER_THAN, C_BIGINT.toSymbolReference(), bigintLiteral(0)));
        assertPredicateTranslates(
                expression,
                tupleDomain(
                        C_DOUBLE,
                        Domain.create(ValueSet.ofRanges(Range.greaterThan(DOUBLE, .0)), false),
                        C_BIGINT,
                        Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 0L)), false)));

        assertThat(toPredicate(fromPredicate(expression).tupleDomain())).isEqualTo(and(
                comparison(GREATER_THAN, C_BIGINT.toSymbolReference(), bigintLiteral(0)),
                comparison(GREATER_THAN, C_DOUBLE.toSymbolReference(), doubleLiteral(0))));
    }

    @Test
    public void testMultipleCoercionsOnSymbolSide()
    {
        assertPredicateTranslates(
                comparison(GREATER_THAN, cast(cast(C_SMALLINT, REAL), DOUBLE), doubleLiteral(3.7)),
                tupleDomain(C_SMALLINT, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(SMALLINT, 4L)), false)));
    }

    @Test
    public void testLikePredicate()
    {
        Type varcharType = createUnboundedVarcharType();

        // constant
        testSimpleComparison(
                like(C_VARCHAR, "abc"),
                C_VARCHAR,
                Domain.multipleValues(varcharType, ImmutableList.of(utf8Slice("abc"))));

        // starts with pattern
        assertUnsupportedPredicate(like(C_VARCHAR, "_def"));
        assertUnsupportedPredicate(like(C_VARCHAR, "%def"));

        // _ pattern (unless escaped)
        testSimpleComparison(
                like(C_VARCHAR, "abc_def"),
                C_VARCHAR,
                like(C_VARCHAR, "abc_def"),
                Domain.create(ValueSet.ofRanges(Range.range(varcharType, utf8Slice("abc"), true, utf8Slice("abd"), false)), false));

        testSimpleComparison(
                like(C_VARCHAR, "abc\\_def"),
                C_VARCHAR,
                like(C_VARCHAR, "abc\\_def"),
                Domain.create(ValueSet.ofRanges(Range.range(varcharType, utf8Slice("abc\\"), true, utf8Slice("abc]"), false)), false));

        testSimpleComparison(
                like(C_VARCHAR, "abc\\_def", '\\'),
                C_VARCHAR,
                Domain.multipleValues(varcharType, ImmutableList.of(utf8Slice("abc_def"))));

        testSimpleComparison(
                like(C_VARCHAR, "abc\\_def_", '\\'),
                C_VARCHAR,
                like(C_VARCHAR, "abc\\_def_", '\\'),
                Domain.create(ValueSet.ofRanges(Range.range(varcharType, utf8Slice("abc_def"), true, utf8Slice("abc_deg"), false)), false));

        testSimpleComparison(
                like(C_VARCHAR, "abc^_def_", '^'),
                C_VARCHAR,
                like(C_VARCHAR, "abc^_def_", '^'),
                Domain.create(ValueSet.ofRanges(Range.range(varcharType, utf8Slice("abc_def"), true, utf8Slice("abc_deg"), false)), false));

        // % pattern (unless escaped)
        testSimpleComparison(
                like(C_VARCHAR, "abc%"),
                C_VARCHAR,
                like(C_VARCHAR, "abc%"),
                Domain.create(ValueSet.ofRanges(Range.range(varcharType, utf8Slice("abc"), true, utf8Slice("abd"), false)), false));

        testSimpleComparison(
                like(C_VARCHAR, "abc%def"),
                C_VARCHAR,
                like(C_VARCHAR, "abc%def"),
                Domain.create(ValueSet.ofRanges(Range.range(varcharType, utf8Slice("abc"), true, utf8Slice("abd"), false)), false));

        testSimpleComparison(
                like(C_VARCHAR, "abc\\%def"),
                C_VARCHAR,
                like(C_VARCHAR, "abc\\%def"),
                Domain.create(ValueSet.ofRanges(Range.range(varcharType, utf8Slice("abc\\"), true, utf8Slice("abc]"), false)), false));

        testSimpleComparison(
                like(C_VARCHAR, "abc\\%def", '\\'),
                C_VARCHAR,
                Domain.multipleValues(varcharType, ImmutableList.of(utf8Slice("abc%def"))));

        testSimpleComparison(
                like(C_VARCHAR, "abc\\%def_", '\\'),
                C_VARCHAR,
                like(C_VARCHAR, "abc\\%def_", '\\'),
                Domain.create(ValueSet.ofRanges(Range.range(varcharType, utf8Slice("abc%def"), true, utf8Slice("abc%deg"), false)), false));

        testSimpleComparison(
                like(C_VARCHAR, "abc^%def_", '^'),
                C_VARCHAR,
                like(C_VARCHAR, "abc^%def_", '^'),
                Domain.create(ValueSet.ofRanges(Range.range(varcharType, utf8Slice("abc%def"), true, utf8Slice("abc%deg"), false)), false));

        // non-ASCII literal
        testSimpleComparison(
                like(C_VARCHAR, "abc\u007f\u0123\udbfe"),
                C_VARCHAR,
                Domain.multipleValues(varcharType, ImmutableList.of(utf8Slice("abc\u007f\u0123\udbfe"))));

        // non-ASCII prefix
        testSimpleComparison(
                like(C_VARCHAR, "abc\u0123\ud83d\ude80def~\u007f\u00ff\u0123\uccf0%"),
                C_VARCHAR,
                like(C_VARCHAR, "abc\u0123\ud83d\ude80def~\u007f\u00ff\u0123\uccf0%"),
                Domain.create(
                        ValueSet.ofRanges(Range.range(
                                varcharType,
                                utf8Slice("abc\u0123\ud83d\ude80def~\u007f\u00ff\u0123\uccf0"),
                                true,
                                utf8Slice("abc\u0123\ud83d\ude80def\u007f"),
                                false)),
                        false));

        // dynamic escape
        assertUnsupportedPredicate(like(C_VARCHAR, new Constant(VARCHAR, utf8Slice("abc\\_def")), C_VARCHAR_1.toSymbolReference()));

        // negation with literal
        testSimpleComparison(
                not(like(C_VARCHAR, "abcdef")),
                C_VARCHAR,
                Domain.create(ValueSet.ofRanges(
                                Range.lessThan(varcharType, utf8Slice("abcdef")),
                                Range.greaterThan(varcharType, utf8Slice("abcdef"))),
                        false));

        testSimpleComparison(
                not(like(C_VARCHAR, "abc\\_def", '\\')),
                C_VARCHAR,
                Domain.create(ValueSet.ofRanges(
                                Range.lessThan(varcharType, utf8Slice("abc_def")),
                                Range.greaterThan(varcharType, utf8Slice("abc_def"))),
                        false));

        // negation with pattern
        assertUnsupportedPredicate(not(like(C_VARCHAR, "abc\\_def")));
    }

    @Test
    public void testStartsWithFunction()
    {
        Type varcharType = createUnboundedVarcharType();

        // constant
        testSimpleComparison(
                startsWith(C_VARCHAR, stringLiteral("abc")),
                C_VARCHAR,
                startsWith(C_VARCHAR, stringLiteral("abc")),
                Domain.create(ValueSet.ofRanges(Range.range(varcharType, utf8Slice("abc"), true, utf8Slice("abd"), false)), false));

        testSimpleComparison(
                startsWith(C_VARCHAR, stringLiteral("_abc")),
                C_VARCHAR,
                startsWith(C_VARCHAR, stringLiteral("_abc")),
                Domain.create(ValueSet.ofRanges(Range.range(varcharType, utf8Slice("_abc"), true, utf8Slice("_abd"), false)), false));

        // empty
        assertUnsupportedPredicate(startsWith(C_VARCHAR, stringLiteral("")));
        // complement
        assertUnsupportedPredicate(not(startsWith(C_VARCHAR, stringLiteral("abc"))));

        // non-ASCII
        testSimpleComparison(
                startsWith(C_VARCHAR, stringLiteral("abc\u0123\ud83d\ude80def~\u007f\u00ff\u0123\uccf0")),
                C_VARCHAR,
                startsWith(C_VARCHAR, stringLiteral("abc\u0123\ud83d\ude80def~\u007f\u00ff\u0123\uccf0")),
                Domain.create(
                        ValueSet.ofRanges(Range.range(
                                varcharType,
                                utf8Slice("abc\u0123\ud83d\ude80def~\u007f\u00ff\u0123\uccf0"),
                                true,
                                utf8Slice("abc\u0123\ud83d\ude80def\u007f"),
                                false)),
                        false));
    }

    @Test
    public void testUnsupportedFunctions()
    {
        assertUnsupportedPredicate(new Call(
                functionResolution.resolveFunction("length", fromTypes(VARCHAR)),
                ImmutableList.of(C_VARCHAR.toSymbolReference())));
        Constant replaceArgument = stringLiteral("abc");
        assertUnsupportedPredicate(new Call(
                functionResolution.resolveFunction("replace", fromTypes(C_VARCHAR.type(), replaceArgument.type())),
                ImmutableList.of(C_VARCHAR.toSymbolReference(), replaceArgument)));
    }

    @Test
    public void testCharComparedToVarcharExpression()
    {
        Type charType = createCharType(10);
        // varchar literal is coerced to column (char) type
        testSimpleComparison(equal(C_CHAR, new Constant(charType, utf8Slice("abc"))), C_CHAR, Range.equal(charType, Slices.utf8Slice("abc")));

        // both sides got coerced to char(11)
        charType = createCharType(11);
        assertUnsupportedPredicate(equal(cast(C_CHAR, charType), cast(stringLiteral("abc12345678"), charType)));
    }

    @Test
    public void testCastCharToVarcharComparison()
    {
        Type castType = createVarcharType(10);
        assertPredicateTranslates(
                equal(cast(C_CHAR, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_CHAR, Domain.singleValue(C_CHAR.type(), utf8Slice("abc"))));
        assertPredicateTranslates(
                notEqual(cast(C_CHAR, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_CHAR, Domain.create(ValueSet.of(C_CHAR.type(), utf8Slice("abc")).complement(), false)));
        assertPredicateTranslates(
                comparison(IDENTICAL, cast(C_CHAR, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_CHAR, Domain.singleValue(C_CHAR.type(), utf8Slice("abc"))));
    }

    @Test
    public void testCastCharToVarcharOrderingComparison()
    {
        // With the default coercion, CAST(char AS varchar) trims trailing spaces, so char(5) 'abc' casts to 'abc'.
        // Char comparison pads with spaces while varchar comparison does not, so the cast is not order-preserving and
        // the domain is a superset of the values satisfying the comparison, hence the comparison is also retained.
        Type charType = createCharType(5);
        Type castType = createVarcharType(10);

        // 'abc' does not satisfy the comparison with itself, and no other char(5) value casts to 'abc'
        assertPredicateDerives(
                lessThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.lessThan(charType, utf8Slice("abc"))), false)));
        assertPredicateDerives(
                lessThanOrEqual(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(charType, utf8Slice("abc"))), false)));

        // 'abc' is rounded down to from 'abc  ', and its varchar form 'abc' is below 'abc  '
        assertPredicateDerives(
                lessThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc  "))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(charType, utf8Slice("abc"))), false)));

        // char(5) 'abc' + U+0000 casts to a varchar above 'abc' while sorting below char(5) 'abc', so the lower bound
        // is lowered to the bound with its last character decremented
        assertPredicateDerives(
                greaterThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.greaterThan(charType, utf8Slice("abb"))), false)));
        assertPredicateDerives(
                greaterThanOrEqual(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.greaterThan(charType, utf8Slice("abb"))), false)));

        // No char(5) value extends 'abcde', so the bound needs no extension, and 'abcde' casts to 'abcde' which is
        // below 'abcdefg'
        assertPredicateDerives(
                greaterThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abcdefg"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.greaterThan(charType, utf8Slice("abcde"))), false)));

        // A lower bound ending in a '!' or a non-ASCII character drops that character, and an empty bound is unsupported
        assertPredicateDerives(
                greaterThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("ab!"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.greaterThan(charType, utf8Slice("ab"))), false)));
        assertPredicateDerives(
                greaterThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("ab\u0105"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.greaterThan(charType, utf8Slice("ab"))), false)));
        assertUnsupportedPredicate(greaterThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("   "))));

        // A bound stops before a character below the space: char(5) 'a' sorts above char(5) 'a' + U+0001 while their
        // varchar forms compare the other way around
        assertPredicateDerives(
                lessThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("a\u0001b"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(charType, utf8Slice("a"))), false)));
        assertPredicateDerives(
                greaterThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("a\u0001b"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.greaterThan(charType, utf8Slice("`"))), false)));

        // A cast to a varchar shorter than the char length truncates
        Type shortCastType = createVarcharType(3);
        assertUnsupportedPredicate(lessThan(cast(C_CHAR_5, shortCastType), new Constant(shortCastType, utf8Slice("abc"))));

        // An unbounded cast target never truncates
        assertPredicateDerives(
                lessThan(cast(C_CHAR_5, VARCHAR), new Constant(VARCHAR, utf8Slice("abc"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.lessThan(charType, utf8Slice("abc"))), false)));

        // A two-sided range intersects the bounds of each side, and a side without a usable bound is dropped
        assertPredicateDerives(
                between(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc")), new Constant(castType, utf8Slice("abd"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.range(charType, utf8Slice("abb"), false, utf8Slice("abd"), true)), false)));
        assertPredicateDerives(
                between(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc")), new Constant(castType, utf8Slice("b\u0001"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.range(charType, utf8Slice("abb"), false, utf8Slice("b"), true)), false)));
        assertPredicateDerives(
                between(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("!")), new Constant(castType, utf8Slice("b\u0001"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(charType, utf8Slice("b"))), false)));
    }

    @Test
    public void testCastCharToVarcharOrderingComparisonGuards()
    {
        Type castType = createVarcharType(10);
        // Unlike the legacy extraction, a negated ordering projects the complementary range
        assertPredicateDerives(
                not(lessThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc")))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.greaterThan(createCharType(5), utf8Slice("abb"))), false)));
        assertPredicateDerives(
                not(greaterThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc")))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(createCharType(5), utf8Slice("abc"))), false)));
        assertUnsupportedPredicate(lessThan(cast(cast(C_CHAR_5, createCharType(3)), castType), new Constant(castType, utf8Slice("abc"))));
    }

    @Test
    public void testLegacyCastCharToVarcharOrderingComparisonGuards()
    {
        Type castType = createVarcharType(10);
        assertUnsupportedPredicate(LEGACY_PREIMAGES_SESSION, not(lessThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc")))));
        assertUnsupportedPredicate(LEGACY_PREIMAGES_SESSION, not(greaterThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc")))));
        assertUnsupportedPredicate(LEGACY_PREIMAGES_SESSION, lessThan(cast(cast(C_CHAR_5, createCharType(3)), castType), new Constant(castType, utf8Slice("abc"))));
    }

    @Test
    public void testCastCharToVarcharOrderingComparisonWithLegacyCoercion()
    {
        // With the legacy coercion, CAST(char AS varchar) pads with spaces up to the char length, so char(5) 'abc'
        // casts to 'abc  '
        Type charType = createCharType(5);
        Type castType = createVarcharType(10);

        // 'abc  ' is above 'abc', so char(5) 'abc' does not satisfy the comparison
        assertPredicateTranslates(
                LEGACY_CHAR_VARCHAR_COERCION_SESSION,
                lessThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(charType, utf8Slice("abb" + new String(Character.toChars(Character.MAX_CODE_POINT)).repeat(2)))), false)),
                TRUE);

        // unlike with the default coercion, char(5) 'abc' does not satisfy the comparison with 'abc  ' either
        assertPredicateTranslates(
                LEGACY_CHAR_VARCHAR_COERCION_SESSION,
                lessThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc  "))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.lessThan(charType, utf8Slice("abc"))), false)),
                TRUE);
        assertPredicateTranslates(
                LEGACY_CHAR_VARCHAR_COERCION_SESSION,
                lessThanOrEqual(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc  "))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(charType, utf8Slice("abc"))), false)),
                TRUE);

        assertPredicateTranslates(
                LEGACY_CHAR_VARCHAR_COERCION_SESSION,
                greaterThan(cast(C_CHAR_5, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_CHAR_5, Domain.create(ValueSet.ofRanges(Range.greaterThan(charType, utf8Slice("abb" + new String(Character.toChars(Character.MAX_CODE_POINT)).repeat(2)))), false)),
                TRUE);
    }

    @Test
    public void testCastVarcharToCharComparison()
    {
        // CAST(varchar AS char) truncates and trims trailing spaces, so every value it maps to the constant starts
        // with the constant followed by spaces. The domain is a superset, hence the comparison is also retained.
        Type castType = createCharType(5);
        Domain castsToAbc = Domain.create(ValueSet.ofRanges(Range.range(createVarcharType(10), utf8Slice("abc"), true, utf8Slice("abc !"), false)), false);
        assertPredicateDerives(equal(cast(C_VARCHAR_10, castType), new Constant(castType, utf8Slice("abc"))), tupleDomain(C_VARCHAR_10, castsToAbc));
        assertPredicateDerives(
                LEGACY_CHAR_VARCHAR_COERCION_SESSION,
                equal(cast(C_VARCHAR_10, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_VARCHAR_10, castsToAbc));
        // Trailing spaces are trimmed, so 'abc  ' also casts to 'abc' even when the source fits in the char
        assertPredicateDerives(
                equal(cast(C_VARCHAR_5, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_VARCHAR_5, Domain.create(ValueSet.ofRanges(Range.range(createVarcharType(5), utf8Slice("abc"), true, utf8Slice("abc !"), false)), false)));
        assertPredicateDerives(
                equal(cast(C_VARCHAR_10, castType), new Constant(castType, utf8Slice("\u00ff"))),
                tupleDomain(C_VARCHAR_10, Domain.create(ValueSet.ofRanges(Range.range(createVarcharType(10), utf8Slice("\u00ff"), true, utf8Slice("\u00ff   !"), false)), false)));
        // NOT_EQUAL does not constrain a truncating source
        assertUnsupportedPredicate(notEqual(cast(C_VARCHAR_10, castType), new Constant(castType, utf8Slice("abc"))));
        // Ordering comparisons bound the source
        assertPredicateDerives(
                greaterThan(cast(C_VARCHAR_10, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_VARCHAR_10, Domain.create(ValueSet.ofRanges(Range.greaterThan(createVarcharType(10), utf8Slice("abc"))), false)));
        assertPredicateDerives(
                LEGACY_CHAR_VARCHAR_COERCION_SESSION,
                between(cast(C_VARCHAR_10, castType), new Constant(castType, utf8Slice("abc")), new Constant(castType, utf8Slice("abcde"))),
                tupleDomain(C_VARCHAR_10, Domain.create(ValueSet.ofRanges(Range.range(createVarcharType(10), utf8Slice("abc"), true, utf8Slice("abcdf"), false)), false)));
        assertPredicateDerives(
                between(cast(C_VARCHAR_5, castType), new Constant(castType, utf8Slice("abc")), new Constant(castType, utf8Slice("abcde"))),
                tupleDomain(C_VARCHAR_5, Domain.create(ValueSet.ofRanges(Range.range(createVarcharType(5), utf8Slice("abc"), true, utf8Slice("abcde"), true)), false)));
        // Each IN value contributes its own range
        Expression inList = in(cast(C_VARCHAR_10, castType), castType, ImmutableList.of(utf8Slice("abc"), utf8Slice("x")));
        Domain inListPreimage = Domain.create(ValueSet.ofRanges(
                Range.range(createVarcharType(10), utf8Slice("abc"), true, utf8Slice("abc !"), false),
                Range.range(createVarcharType(10), utf8Slice("x"), true, utf8Slice("x   !"), false)), false);
        assertPredicateDerives(inList, tupleDomain(C_VARCHAR_10, inListPreimage));
        assertPredicateDerives(LEGACY_CHAR_VARCHAR_COERCION_SESSION, inList, tupleDomain(C_VARCHAR_10, inListPreimage));
        assertUnsupportedPredicate(not(inList));
    }

    @Test
    public void testLegacyCastVarcharToCharComparison()
    {
        // CAST(varchar AS char) truncates and trims trailing spaces, so it is not injective, but every value it maps
        // to the constant starts with the constant. The domain is a superset, hence the comparison is also retained.
        Type varcharType = createVarcharType(5);
        Type castType = createCharType(5);
        Domain prefixOfAbc = Domain.create(
                ValueSet.ofRanges(Range.range(varcharType, utf8Slice("abc"), true, utf8Slice("abd"), false)),
                false);
        assertPredicateDerives(
                LEGACY_PREIMAGES_SESSION,
                equal(cast(C_VARCHAR_5, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_VARCHAR_5, prefixOfAbc));
        assertPredicateDerives(
                LEGACY_PREIMAGES_SESSION,
                comparison(IDENTICAL, cast(C_VARCHAR_5, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_VARCHAR_5, prefixOfAbc));

        // The cast semantics do not depend on the char to varchar coercion
        assertPredicateDerives(
                LEGACY_PREIMAGES_LEGACY_CHAR_VARCHAR_COERCION_SESSION,
                equal(cast(C_VARCHAR_5, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_VARCHAR_5, prefixOfAbc));

        // Unbounded source type
        assertPredicateDerives(
                LEGACY_PREIMAGES_SESSION,
                equal(cast(C_VARCHAR, castType), new Constant(castType, utf8Slice("abc"))),
                tupleDomain(C_VARCHAR, Domain.create(
                        ValueSet.ofRanges(Range.range(VARCHAR, utf8Slice("abc"), true, utf8Slice("abd"), false)),
                        false)));

        // No varchar(5) value is long enough to cast to the constant
        Type longCastType = createCharType(10);
        assertPredicateIsAlwaysFalse(LEGACY_PREIMAGES_SESSION, equal(cast(C_VARCHAR_5, longCastType), new Constant(longCastType, utf8Slice("abcdefg"))));

        // NOT_EQUAL does not constrain the source: a value starting with the constant can cast to something else
        assertUnsupportedPredicate(LEGACY_PREIMAGES_SESSION, notEqual(cast(C_VARCHAR_5, castType), new Constant(castType, utf8Slice("abc"))));
        // Ordering comparisons are not translatable because the cast is not order-preserving
        assertUnsupportedPredicate(LEGACY_PREIMAGES_SESSION, greaterThan(cast(C_VARCHAR_5, castType), new Constant(castType, utf8Slice("abc"))));
        assertUnsupportedPredicate(LEGACY_PREIMAGES_SESSION, lessThan(cast(C_VARCHAR_5, castType), new Constant(castType, utf8Slice("abc"))));

        // No range can be derived for an all non-ASCII constant
        assertUnsupportedPredicate(LEGACY_PREIMAGES_SESSION, equal(cast(C_VARCHAR_5, castType), new Constant(castType, utf8Slice("\u00ff"))));
    }

    @Test
    public void testAtTimeZoneComparison()
    {
        long low = packDateTimeWithZone(TIMESTAMP_VALUE, UTC_KEY);
        long high = packDateTimeWithZone(TIMESTAMP_VALUE + 86_400_000, UTC_KEY);
        Constant lowLiteral = new Constant(TIMESTAMP_TZ_MILLIS, low);
        Constant highLiteral = new Constant(TIMESTAMP_TZ_MILLIS, high);

        Expression atTimeZone = atTimeZone(C_TIMESTAMP_TZ.toSymbolReference(), C_VARCHAR.toSymbolReference());

        // the instant-based range is pushable; the original predicate is kept as remainder to
        // preserve the zone argument's null and invalid-zone behavior
        assertPredicateTranslates(
                greaterThan(atTimeZone, lowLiteral),
                tupleDomain(C_TIMESTAMP_TZ, Domain.create(ValueSet.ofRanges(Range.greaterThan(TIMESTAMP_TZ_MILLIS, low)), false)),
                greaterThan(atTimeZone, lowLiteral));

        assertPredicateTranslates(
                equal(atTimeZone, lowLiteral),
                tupleDomain(C_TIMESTAMP_TZ, Domain.create(ValueSet.ofRanges(Range.equal(TIMESTAMP_TZ_MILLIS, low)), false)),
                equal(atTimeZone, lowLiteral));

        assertPredicateTranslates(
                notEqual(atTimeZone, lowLiteral),
                tupleDomain(C_TIMESTAMP_TZ, Domain.create(ValueSet.ofRanges(Range.lessThan(TIMESTAMP_TZ_MILLIS, low), Range.greaterThan(TIMESTAMP_TZ_MILLIS, low)), false)),
                notEqual(atTimeZone, lowLiteral));

        // constant on the left is normalized
        assertPredicateTranslates(
                lessThan(lowLiteral, atTimeZone),
                tupleDomain(C_TIMESTAMP_TZ, Domain.create(ValueSet.ofRanges(Range.greaterThan(TIMESTAMP_TZ_MILLIS, low)), false)),
                lessThan(lowLiteral, atTimeZone));

        // conjuncts intersect into a range over the underlying column
        assertPredicateTranslates(
                and(greaterThanOrEqual(atTimeZone, lowLiteral), lessThanOrEqual(atTimeZone, highLiteral)),
                tupleDomain(C_TIMESTAMP_TZ, Domain.create(ValueSet.ofRanges(Range.range(TIMESTAMP_TZ_MILLIS, low, true, high, true)), false)),
                and(greaterThanOrEqual(atTimeZone, lowLiteral), lessThanOrEqual(atTimeZone, highLiteral)));

        // nested at_timezone calls unwrap down to the underlying column
        Expression nested = atTimeZone(atTimeZone, stringLiteral("UTC"));
        assertPredicateTranslates(
                greaterThan(nested, lowLiteral),
                tupleDomain(C_TIMESTAMP_TZ, Domain.create(ValueSet.ofRanges(Range.greaterThan(TIMESTAMP_TZ_MILLIS, low)), false)),
                greaterThan(nested, lowLiteral));

        // complement and null-constant comparisons are not translated
        assertUnsupportedPredicate(not(greaterThan(atTimeZone, lowLiteral)));
        assertUnsupportedPredicate(equal(atTimeZone, new Constant(TIMESTAMP_TZ_MILLIS, null)));

        // the null-safe comparisons that motivate those guards: for a row with the matching instant
        // and a null zone, at_timezone(ts, zone) is null, so both predicates select the row, while
        // a domain on the column alone would prune it
        assertUnsupportedPredicate(comparison(IDENTICAL, atTimeZone, nullLiteral(TIMESTAMP_TZ_MILLIS)));
        assertUnsupportedPredicate(not(comparison(IDENTICAL, atTimeZone, lowLiteral)));

        // the interval-offset overload derives the same range, with a constant or non-constant offset
        Expression constantOffset = atTimeZone(C_TIMESTAMP_TZ.toSymbolReference(), new Constant(INTERVAL_DAY_TIME, 3_600_000L));
        assertPredicateTranslates(
                greaterThan(constantOffset, lowLiteral),
                tupleDomain(C_TIMESTAMP_TZ, Domain.create(ValueSet.ofRanges(Range.greaterThan(TIMESTAMP_TZ_MILLIS, low)), false)),
                greaterThan(constantOffset, lowLiteral));
        Expression columnOffset = atTimeZone(C_TIMESTAMP_TZ.toSymbolReference(), C_INTERVAL_DAY_TIME.toSymbolReference());
        assertPredicateTranslates(
                greaterThan(columnOffset, lowLiteral),
                tupleDomain(C_TIMESTAMP_TZ, Domain.create(ValueSet.ofRanges(Range.greaterThan(TIMESTAMP_TZ_MILLIS, low)), false)),
                greaterThan(columnOffset, lowLiteral));

        // A non-constant time zone preserves the instant for positive IN.
        List<Expression> timestamps = IntStream.range(0, 50)
                .mapToObj(i -> (Expression) new Constant(TIMESTAMP_TZ_MILLIS, packDateTimeWithZone(TIMESTAMP_VALUE + i * 86_400_000L, UTC_KEY)))
                .collect(toImmutableList());
        Expression atTimeZoneIn = new In(atTimeZone, timestamps);
        ExtractionResult atTimeZoneInResult = fromPredicate(atTimeZoneIn);
        assertThat(atTimeZoneInResult.remainingExpression()).isEqualTo(atTimeZoneIn);
        assertThat(atTimeZoneInResult.tupleDomain()).isEqualTo(tupleDomain(
                C_TIMESTAMP_TZ,
                Domain.multipleValues(
                        TIMESTAMP_TZ_MILLIS,
                        timestamps.stream().map(e -> ((Constant) e).value()).collect(toImmutableList()))));
        assertUnsupportedPredicate(not(atTimeZoneIn));

        // Constant valid zone delegates to AtTimeZonePreimage and extracts exact discrete complement
        Expression constantZoneNotIn = not(new In(atTimeZone(C_TIMESTAMP_TZ.toSymbolReference(), stringLiteral("UTC")), timestamps));
        assertPredicateTranslates(
                constantZoneNotIn,
                tupleDomain(
                        C_TIMESTAMP_TZ,
                        Domain.create(
                                ValueSet.copyOf(
                                                TIMESTAMP_TZ_MILLIS,
                                                timestamps.stream().map(e -> ((Constant) e).value()).collect(toImmutableList()))
                                        .complement(),
                                false)));
    }

    @Test
    public void testLargeVarcharCastToDateInAndNotIn()
    {
        LocalDate start = LocalDate.of(2025, 1, 1);
        List<Expression> dates = IntStream.range(0, 365)
                .mapToObj(i -> (Expression) new Constant(DATE, start.plusDays(i * 2L).toEpochDay()))
                .collect(toImmutableList());

        Expression castDate = cast(C_VARCHAR, DATE);
        Expression notInPredicate = not(new In(castDate, dates));
        ExtractionResult notInResult = fromPredicate(notInPredicate);
        assertThat(notInResult.remainingExpression()).isEqualTo(notInPredicate);
        assertThat(notInResult.tupleDomain().isAll()).isFalse();
        Domain excludedDomain = notInResult.tupleDomain().getDomains().orElseThrow().get(C_VARCHAR);
        assertThat(excludedDomain.isNullAllowed()).isFalse();
        // Canonical excluded spellings are pruned by the conservative domain
        assertThat(excludedDomain.includesNullableValue(utf8Slice("2025-01-01"))).isFalse();
        assertThat(excludedDomain.includesNullableValue(utf8Slice("2025-1-01"))).isFalse();
        assertThat(excludedDomain.includesNullableValue(utf8Slice("2025-01-11"))).isFalse();
        // Non-canonical spellings and non-excluded dates must remain included for the residual NOT IN
        assertThat(excludedDomain.includesNullableValue(utf8Slice(" 2025-01-01 "))).isTrue();
        assertThat(excludedDomain.includesNullableValue(utf8Slice("+2025-01-01"))).isTrue();
        assertThat(excludedDomain.includesNullableValue(utf8Slice("2025-1-1"))).isTrue();
        assertThat(excludedDomain.includesNullableValue(utf8Slice("2025-01-02"))).isTrue();
        assertThat(excludedDomain.includesNullableValue(utf8Slice("2024-06-15"))).isTrue();
        assertThat(excludedDomain.includesNullableValue(null)).isFalse();

        // NOT IN with NULL constant is always false/null
        List<Expression> datesWithNull = new ArrayList<>(dates);
        datesWithNull.add(nullLiteral(DATE));
        assertPredicateIsAlwaysFalse(not(new In(castDate, datesWithNull)));

        // NOT IN with mixed constants and non-constant item still extracts constant domain and preserves NOT IN
        List<Expression> mixedItems = new ArrayList<>(dates.subList(0, 20));
        mixedItems.add(C_DATE.toSymbolReference());
        Expression mixedNotIn = not(new In(castDate, mixedItems));
        ExtractionResult mixedNotInResult = fromPredicate(mixedNotIn);
        assertThat(mixedNotInResult.remainingExpression()).isEqualTo(mixedNotIn);
        Domain mixedDomain = mixedNotInResult.tupleDomain().getDomains().orElseThrow().get(C_VARCHAR);
        assertThat(mixedDomain.includesNullableValue(utf8Slice("2025-01-01"))).isFalse();
        assertThat(mixedDomain.includesNullableValue(utf8Slice(" 2025-01-01 "))).isTrue();

        // Positive IN preserves IN and extracts conservative domain
        Expression inPredicate = new In(castDate, dates);
        ExtractionResult inResult = fromPredicate(inPredicate);
        assertThat(inResult.remainingExpression()).isEqualTo(inPredicate);
        Domain includedDomain = inResult.tupleDomain().getDomains().orElseThrow().get(C_VARCHAR);
        assertThat(includedDomain.isNullAllowed()).isFalse();
        assertThat(includedDomain.includesNullableValue(utf8Slice("2025-01-01"))).isTrue();
        assertThat(includedDomain.includesNullableValue(utf8Slice(" 2025-01-01 "))).isTrue();
        assertThat(includedDomain.includesNullableValue(utf8Slice("2025-1-1"))).isTrue();
        assertThat(includedDomain.includesNullableValue(utf8Slice("2024-06-15"))).isFalse();

        // Positive IN with NULL constant still extracts conservative domain and preserves IN
        Expression inWithNull = new In(castDate, datesWithNull);
        ExtractionResult inWithNullResult = fromPredicate(inWithNull);
        assertThat(inWithNullResult.remainingExpression()).isEqualTo(inWithNull);
        assertThat(inWithNullResult.tupleDomain()).isEqualTo(inResult.tupleDomain());

        // Positive IN with a non-constant item cannot narrow the domain
        assertUnsupportedPredicate(new In(castDate, mixedItems));

        // Legacy mode preserves IN/NOT IN as well
        Expression legacyIn = new In(castDate, dates.subList(0, 3));
        ExtractionResult legacyInResult = fromPredicate(LEGACY_PREIMAGES_SESSION, legacyIn);
        assertThat(legacyInResult.remainingExpression()).isEqualTo(legacyIn);
        assertThat(legacyInResult.tupleDomain().isAll()).isFalse();
        assertUnsupportedPredicate(LEGACY_PREIMAGES_SESSION, notInPredicate);
    }

    @Test
    public void testUnprojectableLargeInPredicate()
    {
        AtomicInteger equalOperatorResolutions = new AtomicInteger();
        Metadata countingMetadata = new AbstractMockMetadata()
        {
            private final Metadata delegate = PLANNER_CONTEXT.getMetadata();

            @Override
            public ResolvedFunction resolveBuiltinFunction(CharVarcharCoercion charVarcharCoercion, String name, List<? extends Type> parameterTypes)
            {
                return delegate.resolveBuiltinFunction(charVarcharCoercion, name, parameterTypes);
            }

            @Override
            public ResolvedFunction resolveOperator(CharVarcharCoercion charVarcharCoercion, OperatorType operatorType, List<? extends Type> argumentTypes)
            {
                if (operatorType == OperatorType.EQUAL) {
                    equalOperatorResolutions.incrementAndGet();
                }
                return delegate.resolveOperator(charVarcharCoercion, operatorType, argumentTypes);
            }

            @Override
            public ResolvedFunction getCoercion(CharVarcharCoercion charVarcharCoercion, Type fromType, Type toType)
            {
                return delegate.getCoercion(charVarcharCoercion, fromType, toType);
            }

            @Override
            public Optional<DomainProjection> getDomainProjection(Session session, ResolvedFunction function)
            {
                return delegate.getDomainProjection(session, function);
            }
        };
        PlannerContext countingContext = plannerContextBuilder().withMetadata(countingMetadata).build();

        List<Expression> values = IntStream.range(0, 5000)
                .mapToObj(i -> (Expression) new Constant(VARCHAR, utf8Slice("v" + i)))
                .collect(toImmutableList());
        Expression lower = new Call(
                functionResolution.resolveFunction("lower", fromTypes(VARCHAR)),
                ImmutableList.of(C_VARCHAR.toSymbolReference()));
        Expression lowerIn = new In(lower, values);
        Expression lowerNotIn = not(lowerIn);
        assertThat(DomainTranslator.getExtractionResult(countingContext, TEST_SESSION, lowerIn))
                .isEqualTo(new ExtractionResult(TupleDomain.all(), lowerIn));
        assertThat(DomainTranslator.getExtractionResult(countingContext, TEST_SESSION, lowerNotIn))
                .isEqualTo(new ExtractionResult(TupleDomain.all(), lowerNotIn));
        assertThat(equalOperatorResolutions.get()).isEqualTo(0);

        // Cast over an unprojectable function also short-circuits without resolving EQUAL
        Expression castOverLower = cast(lower, createVarcharType(10));
        List<Expression> boundedValues = IntStream.range(0, 5000)
                .mapToObj(i -> (Expression) new Constant(createVarcharType(10), utf8Slice("v" + i)))
                .collect(toImmutableList());
        Expression castLowerIn = new In(castOverLower, boundedValues);
        Expression castLowerNotIn = not(castLowerIn);
        assertThat(DomainTranslator.getExtractionResult(countingContext, TEST_SESSION, castLowerIn))
                .isEqualTo(new ExtractionResult(TupleDomain.all(), castLowerIn));
        assertThat(DomainTranslator.getExtractionResult(countingContext, TEST_SESSION, castLowerNotIn))
                .isEqualTo(new ExtractionResult(TupleDomain.all(), castLowerNotIn));
        assertThat(equalOperatorResolutions.get()).isEqualTo(0);

        // Positive IN over a projectable expression with a non-constant item also short-circuits
        Expression positiveMixed = new In(
                cast(C_VARCHAR, DATE),
                ImmutableList.of(new Constant(DATE, LocalDate.of(2025, 1, 1).toEpochDay()), C_DATE.toSymbolReference()));
        assertThat(DomainTranslator.getExtractionResult(countingContext, TEST_SESSION, positiveMixed))
                .isEqualTo(new ExtractionResult(TupleDomain.all(), positiveMixed));
        assertThat(equalOperatorResolutions.get()).isEqualTo(0);

        // Structural NOT IN is handled directly without resolving EQUAL
        Expression structuralWithNull = not(in(C_ROW, ImmutableList.of(new Constant(ROW_TYPE, ROW_VALUE_1), nullLiteral(ROW_TYPE))));
        Expression structuralWithoutNull = not(in(C_ROW, ImmutableList.of(new Constant(ROW_TYPE, ROW_VALUE_1), new Constant(ROW_TYPE, ROW_VALUE_2))));
        assertThat(DomainTranslator.getExtractionResult(countingContext, TEST_SESSION, structuralWithNull))
                .isEqualTo(new ExtractionResult(TupleDomain.none(), TRUE));
        assertThat(DomainTranslator.getExtractionResult(countingContext, TEST_SESSION, structuralWithoutNull))
                .isEqualTo(new ExtractionResult(TupleDomain.all(), structuralWithoutNull));
        assertThat(equalOperatorResolutions.get()).isEqualTo(0);

        // Expandable IN resolves EQUAL once for the entire list rather than once per element
        LocalDate start = LocalDate.of(2025, 1, 1);
        List<Expression> dates = IntStream.range(0, 50)
                .mapToObj(i -> (Expression) new Constant(DATE, start.plusDays(i * 2L).toEpochDay()))
                .collect(toImmutableList());
        Expression expandableNotIn = not(new In(cast(C_VARCHAR, DATE), dates));
        ExtractionResult expandableResult = DomainTranslator.getExtractionResult(countingContext, TEST_SESSION, expandableNotIn);
        assertThat(expandableResult.remainingExpression()).isEqualTo(expandableNotIn);
        assertThat(expandableResult.tupleDomain().isAll()).isFalse();
        assertThat(equalOperatorResolutions.get()).isEqualTo(1);
    }

    @Test
    public void testDateTruncLargeInAndNotIn()
    {
        Expression dateTrunc = new Call(
                functionResolution.resolveFunction("date_trunc", fromTypes(VARCHAR, C_TIMESTAMP.type())),
                ImmutableList.of(new Constant(VARCHAR, utf8Slice("day")), C_TIMESTAMP.toSymbolReference()));
        LocalDate start = LocalDate.of(2025, 1, 1);

        // Small scattered NOT IN (N <= 10) keeps exact multi-range domain
        List<Expression> smallScattered = IntStream.range(0, 5)
                .mapToObj(i -> (Expression) new Constant(C_TIMESTAMP.type(), start.plusDays(i * 2L).atStartOfDay().toEpochSecond(ZoneOffset.UTC) * 1_000_000L))
                .collect(toImmutableList());
        ExtractionResult smallResult = fromPredicate(not(new In(dateTrunc, smallScattered)));
        assertThat(smallResult.remainingExpression()).isEqualTo(TRUE);
        assertThat(smallResult.tupleDomain().getDomains().orElseThrow().get(C_TIMESTAMP).getValues().getRanges().getRangeCount()).isEqualTo(6);

        // Consecutive excluded days leave two ranges.
        List<Expression> consecutive = IntStream.range(0, 100)
                .mapToObj(i -> (Expression) new Constant(C_TIMESTAMP.type(), start.plusDays(i).atStartOfDay().toEpochSecond(ZoneOffset.UTC) * 1_000_000L))
                .collect(toImmutableList());
        ExtractionResult consecutiveResult = fromPredicate(not(new In(dateTrunc, consecutive)));
        assertThat(consecutiveResult.remainingExpression()).isEqualTo(TRUE);
        assertThat(consecutiveResult.tupleDomain()).isEqualTo(tupleDomain(
                C_TIMESTAMP,
                Domain.create(
                        ValueSet.ofRanges(
                                Range.lessThan(C_TIMESTAMP.type(), start.atStartOfDay().toEpochSecond(ZoneOffset.UTC) * 1_000_000L),
                                Range.greaterThanOrEqual(C_TIMESTAMP.type(), start.plusDays(100).atStartOfDay().toEpochSecond(ZoneOffset.UTC) * 1_000_000L)),
                        false)));

        // Scattered excluded days retain the exact full multi-range domain so
        // enforcing connectors can eliminate the filter completely
        List<Expression> largeScattered = IntStream.range(0, 500)
                .mapToObj(i -> (Expression) new Constant(C_TIMESTAMP.type(), start.plusDays(i * 2L).atStartOfDay().toEpochSecond(ZoneOffset.UTC) * 1_000_000L))
                .collect(toImmutableList());
        Expression largeNotIn = not(new In(dateTrunc, largeScattered));
        ExtractionResult largeNotInResult = fromPredicate(largeNotIn);
        assertThat(largeNotInResult.remainingExpression()).isEqualTo(TRUE);
        Domain largeNotInDomain = largeNotInResult.tupleDomain().getDomains().orElseThrow().get(C_TIMESTAMP);
        assertThat(largeNotInDomain.isNullAllowed()).isFalse();
        assertThat(largeNotInDomain.getValues().getRanges().getRangeCount()).isEqualTo(501);
        assertThat(largeNotInDomain.includesNullableValue(start.atStartOfDay().toEpochSecond(ZoneOffset.UTC) * 1_000_000L + 123_000L)).isFalse();
        assertThat(largeNotInDomain.includesNullableValue(start.plusDays(1).atStartOfDay().toEpochSecond(ZoneOffset.UTC) * 1_000_000L + 123_000L)).isTrue();

        // Large scattered NOT IN with NULL constant is always false/null
        List<Expression> largeScatteredWithNull = new ArrayList<>(largeScattered);
        largeScatteredWithNull.add(nullLiteral(C_TIMESTAMP.type()));
        assertPredicateIsAlwaysFalse(not(new In(dateTrunc, largeScatteredWithNull)));

        // Scattered included days retain all 500 ranges with an exact TRUE residual.
        Expression largeIn = new In(dateTrunc, largeScattered);
        ExtractionResult largeInResult = fromPredicate(largeIn);
        assertThat(largeInResult.remainingExpression()).isEqualTo(TRUE);
        Domain largeInDomain = largeInResult.tupleDomain().getDomains().orElseThrow().get(C_TIMESTAMP);
        assertThat(largeInDomain.isNullAllowed()).isFalse();
        assertThat(largeInDomain.getValues().getRanges().getRangeCount()).isEqualTo(500);
        assertThat(largeInDomain.includesNullableValue(start.atStartOfDay().toEpochSecond(ZoneOffset.UTC) * 1_000_000L + 123_000L)).isTrue();
        assertThat(largeInDomain.includesNullableValue(start.plusDays(1).atStartOfDay().toEpochSecond(ZoneOffset.UTC) * 1_000_000L + 123_000L)).isFalse();
    }

    @Test
    public void testConstantLeftHandSideInPredicate()
    {
        assertPredicateTranslates(
                not(new In(bigintLiteral(1L), ImmutableList.of(C_BIGINT.toSymbolReference(), C_BIGINT_1.toSymbolReference()))),
                tupleDomain(
                        C_BIGINT,
                        Domain.create(ValueSet.of(BIGINT, 1L).complement(), false),
                        C_BIGINT_1,
                        Domain.create(ValueSet.of(BIGINT, 1L).complement(), false)),
                TRUE);

        Expression add = new Call(
                functionResolution.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)),
                ImmutableList.of(C_BIGINT_1.toSymbolReference(), bigintLiteral(1L)));
        assertPredicateTranslates(
                not(new In(bigintLiteral(1L), ImmutableList.of(C_BIGINT.toSymbolReference(), add))),
                tupleDomain(C_BIGINT, Domain.create(ValueSet.of(BIGINT, 1L).complement(), false)),
                not(equal(bigintLiteral(1L), add)));
    }

    private Expression atTimeZone(Expression timestamp, Expression zone)
    {
        return new Call(
                functionResolution.resolveFunction("at_timezone", fromTypes(timestamp.type(), zone.type())),
                ImmutableList.of(timestamp, zone));
    }

    private void assertPredicateIsAlwaysTrue(Expression expression)
    {
        assertPredicateTranslates(expression, TupleDomain.all(), TRUE);
    }

    private void assertPredicateIsAlwaysFalse(Expression expression)
    {
        assertPredicateTranslates(expression, TupleDomain.none(), TRUE);
    }

    private void assertUnsupportedPredicate(Expression expression)
    {
        assertPredicateTranslates(expression, TupleDomain.all(), expression);
    }

    private void assertPredicateIsAlwaysFalse(Session session, Expression expression)
    {
        assertPredicateTranslates(session, expression, TupleDomain.none(), TRUE);
    }

    private void assertUnsupportedPredicate(Session session, Expression expression)
    {
        assertPredicateTranslates(session, expression, TupleDomain.all(), expression);
    }

    private void assertPredicateTranslates(Expression expression, TupleDomain<Symbol> tupleDomain)
    {
        assertPredicateTranslates(expression, tupleDomain, TRUE);
    }

    private void assertPredicateDerives(Expression expression, TupleDomain<Symbol> tupleDomain)
    {
        assertPredicateDerives(TEST_SESSION, expression, tupleDomain);
    }

    private void assertPredicateDerives(Session session, Expression expression, TupleDomain<Symbol> tupleDomain)
    {
        assertPredicateTranslates(session, expression, tupleDomain, expression);
    }

    private void assertPredicateTranslates(Expression expression, TupleDomain<Symbol> tupleDomain, Expression remainingExpression)
    {
        assertPredicateTranslates(TEST_SESSION, expression, tupleDomain, remainingExpression);
    }

    private void assertPredicateTranslates(Session session, Expression expression, TupleDomain<Symbol> tupleDomain, Expression remainingExpression)
    {
        ExtractionResult result = fromPredicate(session, expression);
        assertThat(result.tupleDomain()).isEqualTo(tupleDomain);
        assertThat(result.remainingExpression()).isEqualTo(remainingExpression);
    }

    private ExtractionResult fromPredicate(Expression originalPredicate)
    {
        return fromPredicate(TEST_SESSION, originalPredicate);
    }

    private ExtractionResult fromPredicate(Session session, Expression originalPredicate)
    {
        return DomainTranslator.getExtractionResult(functionResolution.getPlannerContext(), session, originalPredicate);
    }

    private Expression toPredicate(TupleDomain<Symbol> tupleDomain)
    {
        return domainTranslator.toPredicate(getCharVarcharCoercion(TEST_SESSION), tupleDomain);
    }

    private static Expression unprocessableExpression1(Symbol symbol)
    {
        // Reference-vs-reference comparison that DomainTranslator cannot extract a domain from.
        // Uses GREATER_THAN_OR_EQUAL so that, after canonicalization, it stays distinct from
        // unprocessableExpression2 (a > a and a < a would otherwise both canonicalize to a < a).
        return comparison(GREATER_THAN_OR_EQUAL, symbol.toSymbolReference(), symbol.toSymbolReference());
    }

    private static Expression unprocessableExpression2(Symbol symbol)
    {
        return comparison(LESS_THAN, symbol.toSymbolReference(), symbol.toSymbolReference());
    }

    private Expression randPredicate(Symbol symbol, Type type)
    {
        Call rand = functionResolution
                .functionCallBuilder("rand")
                .build();
        return comparison(GREATER_THAN, symbol.toSymbolReference(), cast(rand, type));
    }

    private static Expression equal(Symbol symbol, Expression expression)
    {
        return equal(symbol.toSymbolReference(), expression);
    }

    private static Expression notEqual(Symbol symbol, Expression expression)
    {
        return notEqual(symbol.toSymbolReference(), expression);
    }

    private static Expression greaterThan(Symbol symbol, Expression expression)
    {
        return greaterThan(symbol.toSymbolReference(), expression);
    }

    private static Expression greaterThanOrEqual(Symbol symbol, Expression expression)
    {
        return greaterThanOrEqual(symbol.toSymbolReference(), expression);
    }

    private static Expression lessThan(Symbol symbol, Expression expression)
    {
        return lessThan(symbol.toSymbolReference(), expression);
    }

    private static Expression lessThanOrEqual(Symbol symbol, Expression expression)
    {
        return lessThanOrEqual(symbol.toSymbolReference(), expression);
    }

    private static Expression isDistinctFrom(Symbol symbol, Expression expression)
    {
        return isDistinctFrom(symbol.toSymbolReference(), expression);
    }

    private static Expression isNotDistinctFrom(Symbol symbol, Expression expression)
    {
        return comparison(IDENTICAL, symbol.toSymbolReference(), expression);
    }

    private Call like(Symbol symbol, String pattern)
    {
        return new Call(
                functionResolution.resolveFunction(LIKE_FUNCTION_NAME, fromTypes(VARCHAR, LikePatternType.LIKE_PATTERN)),
                ImmutableList.of(symbol.toSymbolReference(), new Constant(LikePatternType.LIKE_PATTERN, LikePattern.compile(pattern, Optional.empty()))));
    }

    private Call like(Symbol symbol, Expression pattern, Expression escape)
    {
        Call likePattern = new Call(
                functionResolution.resolveFunction(LIKE_PATTERN_FUNCTION_NAME, fromTypes(VARCHAR, VARCHAR)),
                ImmutableList.of(pattern, escape));
        return new Call(
                functionResolution.resolveFunction(LIKE_FUNCTION_NAME, fromTypes(VARCHAR, LikePatternType.LIKE_PATTERN)),
                ImmutableList.of(symbol.toSymbolReference(), likePattern));
    }

    private Call like(Symbol symbol, String pattern, Character escape)
    {
        return new Call(
                functionResolution.resolveFunction(LIKE_FUNCTION_NAME, fromTypes(VARCHAR, LikePatternType.LIKE_PATTERN)),
                ImmutableList.of(symbol.toSymbolReference(), new Constant(LikePatternType.LIKE_PATTERN, LikePattern.compile(pattern, Optional.of(escape)))));
    }

    private Call startsWith(Symbol symbol, Expression expression)
    {
        return new Call(
                functionResolution.resolveFunction("starts_with", fromTypes(symbol.type(), expression.type())),
                ImmutableList.of(symbol.toSymbolReference(), expression));
    }

    private static Expression isNotNull(Symbol symbol)
    {
        return isNotNull(symbol.toSymbolReference());
    }

    private static IsNull isNull(Symbol symbol)
    {
        return new IsNull(symbol.toSymbolReference());
    }

    private In in(Symbol symbol, List<?> values)
    {
        return in(symbol.toSymbolReference(), symbol.type(), values);
    }

    private static Expression between(Symbol symbol, Expression min, Expression max)
    {
        return TestingIr.between(symbol.toSymbolReference(), min, max);
    }

    private static Expression isNotNull(Expression expression)
    {
        return not(new IsNull(expression));
    }

    private In in(Expression expression, Type type, List<?> values)
    {
        return new In(
                expression,
                values.stream()
                        .map(value -> value instanceof Expression valueExpression ?
                                valueExpression :
                                new Constant(type, value))
                        .collect(toImmutableList()));
    }

    private static Expression between(Expression expression, Expression min, Expression max)
    {
        return TestingIr.between(expression, min, max);
    }

    private static Expression equal(Expression left, Expression right)
    {
        return comparison(EQUAL, left, right);
    }

    private static Expression notEqual(Expression left, Expression right)
    {
        return comparison(NOT_EQUAL, left, right);
    }

    private static Expression greaterThan(Expression left, Expression right)
    {
        return comparison(GREATER_THAN, left, right);
    }

    private static Expression greaterThanOrEqual(Expression left, Expression right)
    {
        return comparison(GREATER_THAN_OR_EQUAL, left, right);
    }

    private static Expression lessThan(Expression left, Expression expression)
    {
        return comparison(LESS_THAN, left, expression);
    }

    private static Expression lessThanOrEqual(Expression left, Expression right)
    {
        return comparison(LESS_THAN_OR_EQUAL, left, right);
    }

    private static Expression isDistinctFrom(Expression left, Expression right)
    {
        return not(comparison(IDENTICAL, left, right));
    }

    private static Expression not(Expression expression)
    {
        return IrExpressions.not(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), expression);
    }

    private static Expression comparison(ComparisonOperator operator, Expression expression1, Expression expression2)
    {
        return TestingIr.comparison(operator, expression1, expression2);
    }

    private static Constant bigintLiteral(long value)
    {
        return new Constant(BIGINT, value);
    }

    private static Constant doubleLiteral(double value)
    {
        return new Constant(DOUBLE, value);
    }

    private static Expression realLiteral(float value)
    {
        return new Constant(REAL, toReal(value));
    }

    private static Constant stringLiteral(String value)
    {
        Slice slice = utf8Slice(value);
        return new Constant(createVarcharType(slice.length()), slice);
    }

    private static Expression nullLiteral(Type type)
    {
        return new Constant(type, null);
    }

    private static Expression cast(Symbol symbol, Type type)
    {
        return cast(symbol.toSymbolReference(), type);
    }

    private static Expression cast(Expression expression, Type type)
    {
        return new Cast(expression, type);
    }

    private Expression colorLiteral(long value)
    {
        return new Constant(COLOR, value);
    }

    private void testSimpleComparison(Expression expression, Symbol symbol, Range expectedDomainRange)
    {
        testSimpleComparison(expression, symbol, Domain.create(ValueSet.ofRanges(expectedDomainRange), false));
    }

    private void testSimpleComparison(Expression expression, Symbol symbol, Domain expectedDomain)
    {
        testSimpleComparison(expression, symbol, TRUE, expectedDomain);
    }

    private void testSimpleComparison(Expression expression, Symbol symbol, Expression expectedRemainingExpression, Domain expectedDomain)
    {
        ExtractionResult result = fromPredicate(expression);
        assertThat(result.remainingExpression()).isEqualTo(expectedRemainingExpression);
        TupleDomain<Symbol> actual = result.tupleDomain();
        TupleDomain<Symbol> expected = tupleDomain(symbol, expectedDomain);
        if (!actual.equals(expected)) {
            fail(format("for comparison [%s] expected [%s] but found [%s]", expression, expected, actual));
        }
    }

    private static <T> TupleDomain<T> tupleDomain(T key, Domain domain)
    {
        return tupleDomain(Map.of(key, domain));
    }

    private static <T> TupleDomain<T> tupleDomain(T key1, Domain domain1, T key2, Domain domain2)
    {
        return tupleDomain(Map.of(key1, domain1, key2, domain2));
    }

    private static <T> TupleDomain<T> tupleDomain(Map<T, Domain> domains)
    {
        return TupleDomain.withColumnDomains(domains);
    }
}
