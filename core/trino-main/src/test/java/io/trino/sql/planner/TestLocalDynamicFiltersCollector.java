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
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.connector.TestingColumnHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.sql.DynamicFilters;
import io.trino.sql.InterpretedFunctionInvoker;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.planner.plan.DynamicFilterId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.ALLOW_UNSAFE_PUSHDOWN;
import static io.trino.SystemSessionProperties.FUNCTION_PREIMAGES_ENABLED;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_DAY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.type.DateTimes.parseTimestamp;
import static io.trino.type.DateTimes.parseTimestampWithTimeZone;
import static io.trino.type.Reals.toReal;
import static java.time.LocalDate.parse;
import static org.assertj.core.api.Assertions.assertThat;

public class TestLocalDynamicFiltersCollector
{
    @Test
    public void testSingleEquality()
    {
        LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(TEST_SESSION);
        DynamicFilterId filterId = new DynamicFilterId("filter");
        collector.register(ImmutableSet.of(filterId));

        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol = symbolAllocator.newSymbol("symbol", BIGINT);
        ColumnHandle column = new TestingColumnHandle("column");
        DynamicFilter filter = createDynamicFilter(
                collector,
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, symbol.toSymbolReference())),
                ImmutableMap.of(symbol, column));

        assertThat(filter.getColumnsCovered())
                .describedAs("columns covered")
                .isEqualTo(Set.of(column));

        // Filter is blocked and not completed.
        CompletableFuture<?> isBlocked = filter.isBlocked();
        assertThat(filter.isComplete()).isFalse();
        assertThat(filter.isAwaitable()).isTrue();
        assertThat(isBlocked.isDone()).isFalse();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.all());

        Domain domain = Domain.singleValue(BIGINT, 7L);
        collector.collectDynamicFilterDomains(ImmutableMap.of(filterId, domain));

        // Unblocked and completed.
        assertThat(filter.isComplete()).isTrue();
        assertThat(filter.isAwaitable()).isFalse();
        assertThat(isBlocked.isDone()).isTrue();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(column, domain)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDynamicFilterCoercion(boolean preimagesEnabled)
    {
        Session coercionSession = Session.builder(TEST_SESSION)
                .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, Boolean.toString(preimagesEnabled))
                .build();
        LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(coercionSession);
        DynamicFilterId filterId = new DynamicFilterId("filter");
        collector.register(ImmutableSet.of(filterId));

        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol = symbolAllocator.newSymbol("symbol", INTEGER);
        ColumnHandle column = new TestingColumnHandle("column");
        DynamicFilter filter = createDynamicFilter(
                collector,
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, new Cast(symbol.toSymbolReference(), BIGINT))),
                ImmutableMap.of(symbol, column));

        assertThat(filter.getColumnsCovered())
                .describedAs("columns covered")
                .isEqualTo(Set.of(column));

        // Filter is blocked and not completed.
        CompletableFuture<?> isBlocked = filter.isBlocked();
        assertThat(filter.isComplete()).isFalse();
        assertThat(filter.isAwaitable()).isTrue();
        assertThat(isBlocked.isDone()).isFalse();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.all());

        Domain domain = Domain.singleValue(BIGINT, 7L);
        collector.collectDynamicFilterDomains(ImmutableMap.of(filterId, domain));

        // Unblocked and completed.
        assertThat(filter.isComplete()).isTrue();
        assertThat(filter.isAwaitable()).isFalse();
        assertThat(isBlocked.isDone()).isTrue();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(column, Domain.singleValue(INTEGER, 7L))));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testNaNDynamicFilterCoercion(boolean preimagesEnabled)
    {
        Session coercionSession = Session.builder(TEST_SESSION)
                .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, Boolean.toString(preimagesEnabled))
                .build();
        for (boolean nullAllowed : List.of(false, true)) {
            LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(coercionSession);
            DynamicFilterId filterId = new DynamicFilterId("filter");
            collector.register(ImmutableSet.of(filterId));
            Symbol symbol = new Symbol(REAL, "value");
            ColumnHandle column = new TestingColumnHandle("column");
            DynamicFilter filter = createDynamicFilter(
                    collector,
                    ImmutableList.of(new DynamicFilters.Descriptor(filterId, new Cast(symbol.toSymbolReference(), DOUBLE), EQUAL, nullAllowed)),
                    ImmutableMap.of(symbol, column));
            collector.collectDynamicFilterDomains(ImmutableMap.of(filterId, Domain.multipleValues(DOUBLE, List.of(Double.NaN, 2.0), nullAllowed)));
            assertThat(filter.isComplete()).isTrue();
            Domain expected = preimagesEnabled
                    ? Domain.multipleValues(REAL, List.of(toReal(Float.NaN), toReal(2)), nullAllowed)
                    : (nullAllowed ? Domain.all(REAL) : Domain.notNull(REAL));
            assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(column, expected)));
        }
    }

    @Test
    public void testConservativeCastPruning()
    {
        // A cast preimage only needs to be a superset, because the join verifies the matches. It also keeps
        // the probe values on which the cast fails, so that the cast raises their failure.
        LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(TEST_SESSION);
        DynamicFilterId filterId = new DynamicFilterId("filter");
        collector.register(ImmutableSet.of(filterId));
        Symbol symbol = emptySymbolAllocator().newSymbol("symbol", DATE);
        ColumnHandle column = new TestingColumnHandle("column");
        DynamicFilter filter = createDynamicFilter(
                collector,
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, new Cast(symbol.toSymbolReference(), createTimestampType(3)))),
                ImmutableMap.of(symbol, column));

        long day = LocalDate.of(2005, 9, 10).toEpochDay();
        collector.collectDynamicFilterDomains(ImmutableMap.of(filterId, Domain.singleValue(createTimestampType(3), day * MICROSECONDS_PER_DAY)));

        Domain probe = filter.getCurrentPredicate().getDomains().orElseThrow().get(column);
        assertThat(probe.includesNullableValue(day)).isTrue();
        assertThat(probe.includesNullableValue(day + 1)).isFalse();
        assertThat(probe.includesNullableValue((long) Integer.MAX_VALUE)).isTrue();
    }

    @Test
    public void testFallibleCastWithEmptyMatchDomain()
    {
        // No build value matches, but the probe values on which the cast fails must still reach it, so the probe
        // domain is not empty
        LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(TEST_SESSION);
        DynamicFilterId filterId = new DynamicFilterId("filter");
        collector.register(ImmutableSet.of(filterId));
        Symbol symbol = emptySymbolAllocator().newSymbol("symbol", DATE);
        ColumnHandle column = new TestingColumnHandle("column");
        DynamicFilter filter = createDynamicFilter(
                collector,
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, new Cast(symbol.toSymbolReference(), createTimestampType(3)))),
                ImmutableMap.of(symbol, column));

        collector.collectDynamicFilterDomains(ImmutableMap.of(filterId, Domain.none(createTimestampType(3))));

        Domain probe = filter.getCurrentPredicate().getDomains().orElseThrow().get(column);
        assertThat(probe.isNone()).isFalse();
        assertThat(probe.includesNullableValue(LocalDate.of(2005, 9, 10).toEpochDay())).isFalse();
        assertThat(probe.includesNullableValue((long) Integer.MAX_VALUE)).isTrue();
    }

    @Test
    public void testVarcharToDateCastPruningAllowingUnsafePushdown()
    {
        // Allowing unsafe pushdown accepts pruning strings on which the cast fails
        LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(Session.builder(TEST_SESSION).setSystemProperty(ALLOW_UNSAFE_PUSHDOWN, "true").build());
        DynamicFilterId filterId = new DynamicFilterId("filter");
        collector.register(ImmutableSet.of(filterId));
        Symbol symbol = emptySymbolAllocator().newSymbol("symbol", VARCHAR);
        ColumnHandle column = new TestingColumnHandle("column");
        DynamicFilter filter = createDynamicFilter(
                collector,
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, new Cast(symbol.toSymbolReference(), DATE))),
                ImmutableMap.of(symbol, column));

        collector.collectDynamicFilterDomains(ImmutableMap.of(filterId, Domain.singleValue(DATE, LocalDate.of(2005, 9, 10).toEpochDay())));

        Domain probe = filter.getCurrentPredicate().getDomains().orElseThrow().get(column);
        assertThat(probe.includesNullableValue(utf8Slice("2005-09-10"))).isTrue();
        assertThat(probe.includesNullableValue(utf8Slice("2005-9-10"))).isTrue();
        assertThat(probe.includesNullableValue(utf8Slice(" 2005-09-10"))).isTrue();
        assertThat(probe.includesNullableValue(utf8Slice("2005-09-11"))).isFalse();
        assertThat(probe.includesNullableValue(utf8Slice("2006-01-01"))).isFalse();
    }

    @Test
    public void testVarcharToDateCastDoesNotPrune()
    {
        // Strings that are not dates make the cast fail, so no probe value can be pruned
        LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(TEST_SESSION);
        DynamicFilterId filterId = new DynamicFilterId("filter");
        collector.register(ImmutableSet.of(filterId));
        Symbol symbol = emptySymbolAllocator().newSymbol("symbol", VARCHAR);
        ColumnHandle column = new TestingColumnHandle("column");
        DynamicFilter filter = createDynamicFilter(
                collector,
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, new Cast(symbol.toSymbolReference(), DATE))),
                ImmutableMap.of(symbol, column));

        collector.collectDynamicFilterDomains(ImmutableMap.of(filterId, Domain.singleValue(DATE, LocalDate.of(2005, 9, 10).toEpochDay())));

        assertThat(filter.getCurrentPredicate().getDomains().orElseThrow()).doesNotContainKey(column);
    }

    @Test
    public void testTimestampCoercionAcrossOverlap()
    {
        Session session = Session.builder(TEST_SESSION)
                .setTimeZoneKey(getTimeZoneKey("Europe/Warsaw"))
                .build();
        InterpretedFunctionInvoker invoker = new InterpretedFunctionInvoker(PLANNER_CONTEXT.getFunctionManager());
        for (int precision : List.of(0, 3, 6, 9, 12)) {
            String fraction = precision == 0 ? "" : "." + "0".repeat(precision);
            TimestampType source = createTimestampType(precision);
            TimestampWithTimeZoneType target = createTimestampWithTimeZoneType(precision);
            var cast = PLANNER_CONTEXT.getMetadata().getCoercion(getCharVarcharCoercion(session), source, target);
            // Both occurrences of the repeated local hour, including their endpoints.
            for (String time : List.of("00:30:00", "01:30:00", "00:00:00", "00:59:59", "01:00:00", "01:59:59")) {
                Domain collected = Domain.singleValue(target, parseTimestampWithTimeZone(precision, "2025-10-26 " + time + fraction + " UTC"));
                for (ComparisonOperator operator : List.of(GREATER_THAN, GREATER_THAN_OR_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL, EQUAL)) {
                    LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(session);
                    DynamicFilterId filterId = new DynamicFilterId("filter");
                    collector.register(ImmutableSet.of(filterId));
                    Symbol symbol = new Symbol(source, "symbol");
                    ColumnHandle column = new TestingColumnHandle("column");
                    DynamicFilters.Descriptor descriptor = new DynamicFilters.Descriptor(filterId, new Cast(symbol.toSymbolReference(), target), operator);
                    DynamicFilter filter = createDynamicFilter(collector, ImmutableList.of(descriptor), ImmutableMap.of(symbol, column));
                    collector.collectDynamicFilterDomains(ImmutableMap.of(filterId, collected));

                    Domain comparison = descriptor.applyComparison(collected);
                    for (String localTime : List.of("01:59:59", "02:00:00", "02:15:00", "02:45:00", "03:00:00")) {
                        Object input = parseTimestamp(precision, "2025-10-26 " + localTime + fraction);
                        Object result = invoker.invoke(cast, session.toConnectorSession(), input);
                        if (comparison.includesNullableValue(result)) {
                            assertThat(filter.getCurrentPredicate().contains(TupleDomain.withColumnDomains(ImmutableMap.of(column, Domain.singleValue(source, input)))))
                                    .as("timestamp(%s) %s %s UTC, input %s", precision, operator, time, localTime)
                                    .isTrue();
                        }
                    }
                    assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.all());
                }
            }
        }
    }

    @Test
    public void testDateCoercionAtMidnightTransition()
    {
        Session session = Session.builder(TEST_SESSION)
                .setTimeZoneKey(getTimeZoneKey("Africa/Casablanca"))
                .build();
        List<Object> inputs = List.of(parse("2011-04-01").toEpochDay(), parse("2011-04-02").toEpochDay(), parse("2011-04-03").toEpochDay(), parse("2011-04-04").toEpochDay());
        for (int precision : List.of(0, 3, 6, 9, 12)) {
            String fraction = precision == 0 ? "" : "." + "0".repeat(precision);
            assertCastDynamicFilterPreservesMatches(
                    session,
                    DATE,
                    createTimestampWithTimeZoneType(precision),
                    inputs,
                    parseTimestampWithTimeZone(precision, "2011-04-03 00:00:00" + fraction + " UTC"));
        }
    }

    @Test
    public void testDateCoercionAcrossSkippedDay()
    {
        Session session = Session.builder(TEST_SESSION)
                .setTimeZoneKey(getTimeZoneKey("Pacific/Apia"))
                .build();
        List<Object> inputs = List.of(parse("2011-12-29").toEpochDay(), parse("2011-12-30").toEpochDay(), parse("2011-12-31").toEpochDay(), parse("2012-01-01").toEpochDay());
        for (int precision : List.of(0, 3, 6, 9, 12)) {
            String fraction = precision == 0 ? "" : "." + "0".repeat(precision);
            assertCastDynamicFilterPreservesMatches(
                    session,
                    DATE,
                    createTimestampWithTimeZoneType(precision),
                    inputs,
                    parseTimestampWithTimeZone(precision, "2011-12-30 10:00:00" + fraction + " UTC"));
        }
    }

    @Test
    public void testTimestampCoercionWithHistoricalZoneRules()
    {
        Session session = Session.builder(TEST_SESSION)
                .setTimeZoneKey(getTimeZoneKey("Africa/Bamako"))
                .build();
        for (int precision : List.of(0, 3, 6, 9, 12)) {
            String fraction = precision == 0 ? "" : "." + "0".repeat(precision);
            List<Object> inputs = List.of(
                    parseTimestamp(precision, "1911-12-31 23:59:59" + fraction),
                    parseTimestamp(precision, "1912-01-01 00:00:00" + fraction),
                    parseTimestamp(precision, "1912-01-01 00:15:00" + fraction),
                    parseTimestamp(precision, "1912-01-01 00:47:00" + fraction),
                    parseTimestamp(precision, "1912-01-01 01:05:00" + fraction));
            assertCastDynamicFilterPreservesMatches(
                    session,
                    createTimestampType(precision),
                    createTimestampWithTimeZoneType(precision),
                    inputs,
                    parseTimestampWithTimeZone(precision, "1912-01-01 00:47:00" + fraction + " UTC"));
        }
    }

    private void assertCastDynamicFilterPreservesMatches(Session session, Type source, Type target, List<Object> inputs, Object boundary)
    {
        var cast = PLANNER_CONTEXT.getMetadata().getCoercion(getCharVarcharCoercion(session), source, target);
        InterpretedFunctionInvoker invoker = new InterpretedFunctionInvoker(PLANNER_CONTEXT.getFunctionManager());
        for (ComparisonOperator operator : List.of(EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL)) {
            LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(session);
            DynamicFilterId filterId = new DynamicFilterId("filter");
            collector.register(ImmutableSet.of(filterId));
            Symbol symbol = new Symbol(source, "symbol");
            ColumnHandle column = new TestingColumnHandle("column");
            DynamicFilters.Descriptor descriptor = new DynamicFilters.Descriptor(filterId, new Cast(symbol.toSymbolReference(), target), operator);
            DynamicFilter filter = createDynamicFilter(collector, ImmutableList.of(descriptor), ImmutableMap.of(symbol, column));
            Domain collected = Domain.singleValue(target, boundary);
            collector.collectDynamicFilterDomains(ImmutableMap.of(filterId, collected));
            Domain comparison = descriptor.applyComparison(collected);
            int matches = 0;
            for (Object input : inputs) {
                if (comparison.includesNullableValue(invoker.invoke(cast, session.toConnectorSession(), input))) {
                    matches++;
                    assertThat(filter.getCurrentPredicate().contains(TupleDomain.withColumnDomains(ImmutableMap.of(column, Domain.singleValue(source, input)))))
                            .as("%s to %s %s, input %s, zone %s", source, target, operator, input, session.getTimeZoneKey())
                            .isTrue();
                }
            }
            assertThat(matches).isPositive();
        }
    }

    @Test
    public void testInfinityComparisonsComplete()
    {
        for (Type type : List.of(REAL, DOUBLE, NUMBER)) {
            Range universe = FloatingPointValueSet.allOrderedValues(type).getSpan();
            Object minimum = universe.getLowBoundedValue();
            Object maximum = universe.getHighBoundedValue();
            for (ComparisonOperator operator : List.of(LESS_THAN, LESS_THAN_OR_EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL)) {
                boolean upperBound = operator == LESS_THAN || operator == LESS_THAN_OR_EQUAL;
                Object limit = upperBound ? maximum : minimum;
                for (Domain buildDomain : List.of(
                        Domain.singleValue(type, limit),
                        Domain.create(ValueSet.ofRanges(upperBound ? Range.greaterThan(type, minimum) : Range.lessThan(type, maximum)), false))) {
                    LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(TEST_SESSION);
                    DynamicFilterId filterId = new DynamicFilterId("filter");
                    collector.register(ImmutableSet.of(filterId));
                    Symbol symbol = new Symbol(type, "value");
                    ColumnHandle column = new TestingColumnHandle("column");
                    DynamicFilter filter = createDynamicFilter(
                            collector,
                            ImmutableList.of(new DynamicFilters.Descriptor(filterId, symbol.toSymbolReference(), operator)),
                            ImmutableMap.of(symbol, column));
                    CompletableFuture<?> blocked = filter.isBlocked();
                    assertThat(blocked.isDone()).isFalse();
                    collector.collectDynamicFilterDomains(ImmutableMap.of(filterId, buildDomain));
                    assertThat(blocked.isDone()).isTrue();
                    assertThat(filter.isComplete()).isTrue();
                    assertThat(filter.isAwaitable()).isFalse();
                    Domain result = filter.getCurrentPredicate().getDomains().orElseThrow().get(column);
                    assertThat(result.includesNullableValue(minimum)).isEqualTo(operator != GREATER_THAN);
                    assertThat(result.includesNullableValue(maximum)).isEqualTo(operator != LESS_THAN);
                    assertThat(result.includesNullableValue(FloatingPointValueSet.nanValue(type))).isFalse();
                    assertThat(result.includesNullableValue(null)).isFalse();
                }
            }
        }
    }

    @Test
    public void testDynamicFilterCancellation()
    {
        LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(TEST_SESSION);
        DynamicFilterId filterId = new DynamicFilterId("filter");
        collector.register(ImmutableSet.of(filterId));

        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol = symbolAllocator.newSymbol("symbol", BIGINT);
        ColumnHandle column = new TestingColumnHandle("column");
        DynamicFilter filter = createDynamicFilter(
                collector,
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, symbol.toSymbolReference())),
                ImmutableMap.of(symbol, column));

        // Filter is blocked and not completed.
        CompletableFuture<?> isBlocked = filter.isBlocked();
        assertThat(filter.isComplete()).isFalse();
        assertThat(isBlocked.isDone()).isFalse();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.all());
        // DynamicFilter future cancellation should not affect LocalDynamicFiltersCollector
        assertThat(isBlocked.cancel(false)).isFalse();
        assertThat(isBlocked.isDone()).isFalse();
        assertThat(filter.isComplete()).isFalse();

        Domain domain = Domain.singleValue(BIGINT, 7L);
        collector.collectDynamicFilterDomains(ImmutableMap.of(filterId, domain));

        // Unblocked and completed.
        assertThat(filter.isComplete()).isTrue();
        assertThat(isBlocked.isDone()).isTrue();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(column, domain)));
    }

    @Test
    public void testMultipleProbeColumns()
    {
        LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(TEST_SESSION);
        DynamicFilterId filterId = new DynamicFilterId("filter");
        collector.register(ImmutableSet.of(filterId));

        // Same build-side column being matched to multiple probe-side columns.
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("symbol1", BIGINT);
        Symbol symbol2 = symbolAllocator.newSymbol("symbol2", BIGINT);
        ColumnHandle column1 = new TestingColumnHandle("column1");
        ColumnHandle column2 = new TestingColumnHandle("column2");
        DynamicFilter filter = createDynamicFilter(
                collector,
                ImmutableList.of(
                        new DynamicFilters.Descriptor(filterId, symbol1.toSymbolReference()),
                        new DynamicFilters.Descriptor(filterId, symbol2.toSymbolReference())),
                ImmutableMap.of(symbol1, column1, symbol2, column2));

        assertThat(filter.getColumnsCovered())
                .describedAs("columns covered")
                .isEqualTo(Set.of(column1, column2));

        // Filter is blocked and not completed.
        CompletableFuture<?> isBlocked = filter.isBlocked();
        assertThat(filter.isComplete()).isFalse();
        assertThat(filter.isAwaitable()).isTrue();
        assertThat(isBlocked.isDone()).isFalse();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.all());

        Domain domain = Domain.singleValue(BIGINT, 7L);
        collector.collectDynamicFilterDomains(ImmutableMap.of(filterId, domain));

        // Unblocked and completed.
        assertThat(filter.isComplete()).isTrue();
        assertThat(filter.isAwaitable()).isFalse();
        assertThat(isBlocked.isDone()).isTrue();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(column1, domain, column2, domain)));
    }

    @Test
    public void testComparison()
    {
        LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(TEST_SESSION);
        DynamicFilterId filterId1 = new DynamicFilterId("filter1");
        DynamicFilterId filterId2 = new DynamicFilterId("filter2");
        collector.register(ImmutableSet.of(filterId1, filterId2));
        SymbolAllocator symbolAllocator = emptySymbolAllocator();

        Symbol symbol = symbolAllocator.newSymbol("symbol", BIGINT);
        ColumnHandle column = new TestingColumnHandle("column");
        DynamicFilter filter = createDynamicFilter(
                collector,
                ImmutableList.of(
                        new DynamicFilters.Descriptor(filterId1, symbol.toSymbolReference(), GREATER_THAN),
                        new DynamicFilters.Descriptor(filterId2, symbol.toSymbolReference(), LESS_THAN)),
                ImmutableMap.of(symbol, column));

        assertThat(filter.getColumnsCovered())
                .describedAs("columns covered")
                .isEqualTo(Set.of(column));

        // Filter is blocked and not completed.
        CompletableFuture<?> isBlocked = filter.isBlocked();
        assertThat(filter.isComplete()).isFalse();
        assertThat(isBlocked.isDone()).isFalse();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.all());

        collector.collectDynamicFilterDomains(ImmutableMap.of(
                filterId1, Domain.multipleValues(BIGINT, ImmutableList.of(1L, 2L, 3L)),
                filterId2, Domain.multipleValues(BIGINT, ImmutableList.of(4L, 5L, 6L))));

        // Unblocked and completed.
        assertThat(filter.isComplete()).isTrue();
        assertThat(isBlocked.isDone()).isTrue();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                column, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 1L, false, 6L, false)), false))));
    }

    @Test
    public void testIsNotDistinctFrom()
    {
        LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(TEST_SESSION);
        DynamicFilterId filterId1 = new DynamicFilterId("filter1");
        DynamicFilterId filterId2 = new DynamicFilterId("filter2");
        DynamicFilterId filterId3 = new DynamicFilterId("filter3");
        collector.register(ImmutableSet.of(filterId1, filterId2, filterId3));
        SymbolAllocator symbolAllocator = emptySymbolAllocator();

        Symbol symbol1 = symbolAllocator.newSymbol("symbol1", BIGINT);
        Symbol symbol2 = symbolAllocator.newSymbol("symbol2", BIGINT);
        Symbol symbol3 = symbolAllocator.newSymbol("symbol3", BIGINT);
        Symbol symbol4 = symbolAllocator.newSymbol("symbol4", BIGINT);
        ColumnHandle column1 = new TestingColumnHandle("column1");
        ColumnHandle column2 = new TestingColumnHandle("column2");
        ColumnHandle column3 = new TestingColumnHandle("column3");
        ColumnHandle column4 = new TestingColumnHandle("column4");
        DynamicFilter filter = createDynamicFilter(
                collector,
                ImmutableList.of(
                        new DynamicFilters.Descriptor(filterId1, symbol1.toSymbolReference(), EQUAL, true),
                        new DynamicFilters.Descriptor(filterId2, symbol2.toSymbolReference(), EQUAL, true),
                        new DynamicFilters.Descriptor(filterId3, symbol3.toSymbolReference(), EQUAL, true),
                        new DynamicFilters.Descriptor(filterId2, symbol4.toSymbolReference(), EQUAL, false)),
                ImmutableMap.of(symbol1, column1, symbol2, column2, symbol3, column3, symbol4, column4));

        assertThat(filter.getColumnsCovered())
                .describedAs("columns covered")
                .isEqualTo(Set.of(column1, column2, column3, column4));

        // Filter is blocked and not completed.
        CompletableFuture<?> isBlocked = filter.isBlocked();
        assertThat(filter.isComplete()).isFalse();
        assertThat(isBlocked.isDone()).isFalse();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.all());

        // The collected domains record whether the build side had nulls
        collector.collectDynamicFilterDomains(ImmutableMap.of(
                filterId1, Domain.multipleValues(BIGINT, ImmutableList.of(4L, 5L, 6L)),
                filterId2, Domain.multipleValues(BIGINT, ImmutableList.of(4L, 5L, 6L), true),
                filterId3, Domain.onlyNull(BIGINT)));

        // Unblocked and completed.
        assertThat(filter.isComplete()).isTrue();
        assertThat(isBlocked.isDone()).isTrue();
        // IS NOT DISTINCT FROM matches probe-side nulls only when the build side has nulls, and = never matches them
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                column1, Domain.multipleValues(BIGINT, ImmutableList.of(4L, 5L, 6L)),
                column2, Domain.multipleValues(BIGINT, ImmutableList.of(4L, 5L, 6L), true),
                column3, Domain.onlyNull(BIGINT),
                column4, Domain.multipleValues(BIGINT, ImmutableList.of(4L, 5L, 6L)))));
    }

    @Test
    public void testMultipleBuildColumnsSingleProbeColumn()
    {
        LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(TEST_SESSION);
        DynamicFilterId filter1 = new DynamicFilterId("filter1");
        DynamicFilterId filter2 = new DynamicFilterId("filter2");
        collector.register(ImmutableSet.of(filter1));
        collector.register(ImmutableSet.of(filter2));

        // Multiple build-side columns matching the same probe-side column.
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol = symbolAllocator.newSymbol("symbol", BIGINT);
        ColumnHandle column = new TestingColumnHandle("column");
        DynamicFilter filter = createDynamicFilter(
                collector,
                ImmutableList.of(
                        new DynamicFilters.Descriptor(filter1, symbol.toSymbolReference()),
                        new DynamicFilters.Descriptor(filter2, symbol.toSymbolReference())),
                ImmutableMap.of(symbol, column));

        assertThat(filter.getColumnsCovered())
                .describedAs("columns covered")
                .isEqualTo(Set.of(column));

        // Filter is blocking and not completed.
        CompletableFuture<?> isBlocked = filter.isBlocked();
        assertThat(filter.isComplete()).isFalse();
        assertThat(filter.isAwaitable()).isTrue();
        assertThat(isBlocked.isDone()).isFalse();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.all());

        collector.collectDynamicFilterDomains(
                ImmutableMap.of(filter1, Domain.multipleValues(BIGINT, ImmutableList.of(1L, 2L, 3L))));

        // Unblocked, but not completed.
        assertThat(filter.isComplete()).isFalse();
        assertThat(filter.isAwaitable()).isTrue();
        assertThat(isBlocked.isDone()).isTrue();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(
                ImmutableMap.of(column, Domain.multipleValues(BIGINT, ImmutableList.of(1L, 2L, 3L)))));

        // Create a new blocking future, waiting for next completion.
        isBlocked = filter.isBlocked();
        assertThat(isBlocked.isDone()).isFalse();
        assertThat(filter.isComplete()).isFalse();
        assertThat(filter.isAwaitable()).isTrue();

        collector.collectDynamicFilterDomains(
                ImmutableMap.of(filter2, Domain.multipleValues(BIGINT, ImmutableList.of(2L, 3L, 4L))));

        // Unblocked and completed.
        assertThat(filter.isComplete()).isTrue();
        assertThat(filter.isAwaitable()).isFalse();
        assertThat(isBlocked.isDone()).isTrue();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(
                ImmutableMap.of(column, Domain.multipleValues(BIGINT, ImmutableList.of(2L, 3L)))));
    }

    @Test
    public void testUnusedDynamicFilter()
    {
        LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(TEST_SESSION);
        DynamicFilterId unusedFilterId = new DynamicFilterId("unused");
        DynamicFilterId usedFilterId = new DynamicFilterId("used");
        collector.register(ImmutableSet.of(unusedFilterId));
        collector.register(ImmutableSet.of(usedFilterId));

        // One of the dynamic filters is not used for the the table scan.
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol usedSymbol = symbolAllocator.newSymbol("used", BIGINT);
        ColumnHandle usedColumn = new TestingColumnHandle("used");
        DynamicFilter filter = createDynamicFilter(
                collector,
                ImmutableList.of(new DynamicFilters.Descriptor(usedFilterId, usedSymbol.toSymbolReference())),
                ImmutableMap.of(usedSymbol, usedColumn));

        // Filter is blocking and not completed.
        CompletableFuture<?> isBlocked = filter.isBlocked();
        assertThat(filter.isComplete()).isFalse();
        assertThat(filter.isAwaitable()).isTrue();
        assertThat(isBlocked.isDone()).isFalse();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.all());

        collector.collectDynamicFilterDomains(ImmutableMap.of(unusedFilterId, Domain.singleValue(BIGINT, 1L)));

        // This dynamic filter is unused here - has no effect on blocking/completion of the above future.
        assertThat(filter.isComplete()).isFalse();
        assertThat(isBlocked.isDone()).isFalse();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.all());

        collector.collectDynamicFilterDomains(ImmutableMap.of(usedFilterId, Domain.singleValue(BIGINT, 2L)));

        // Unblocked and completed.
        assertThat(filter.isComplete()).isTrue();
        assertThat(filter.isAwaitable()).isFalse();
        assertThat(isBlocked.isDone()).isTrue();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(usedColumn, Domain.singleValue(BIGINT, 2L))));
    }

    @Test
    public void testUnregisteredDynamicFilter()
    {
        // One dynamic filter is not collected locally (e.g. due to a distributed join)
        LocalDynamicFiltersCollector collector = new LocalDynamicFiltersCollector(TEST_SESSION);
        DynamicFilterId registeredFilterId = new DynamicFilterId("registered");
        DynamicFilterId unregisteredFilterId = new DynamicFilterId("unregistered");
        collector.register(ImmutableSet.of(registeredFilterId));

        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol registeredSymbol = symbolAllocator.newSymbol("registered", BIGINT);
        Symbol unregisteredSymbol = symbolAllocator.newSymbol("unregistered", BIGINT);
        ColumnHandle registeredColumn = new TestingColumnHandle("registered");
        ColumnHandle unregisteredColumn = new TestingColumnHandle("unregistered");
        DynamicFilter filter = createDynamicFilter(
                collector,
                ImmutableList.of(
                        new DynamicFilters.Descriptor(registeredFilterId, registeredSymbol.toSymbolReference()),
                        new DynamicFilters.Descriptor(unregisteredFilterId, unregisteredSymbol.toSymbolReference())),
                ImmutableMap.of(registeredSymbol, registeredColumn, unregisteredSymbol, unregisteredColumn));

        // Filter is blocked and not completed.
        CompletableFuture<?> isBlocked = filter.isBlocked();
        assertThat(filter.isComplete()).isFalse();
        assertThat(filter.isAwaitable()).isTrue();
        assertThat(isBlocked.isDone()).isFalse();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.all());

        collector.collectDynamicFilterDomains(ImmutableMap.of(registeredFilterId, Domain.singleValue(BIGINT, 2L)));

        // Unblocked and completed (don't wait for filter2)
        assertThat(filter.isComplete()).isTrue();
        assertThat(filter.isAwaitable()).isFalse();
        assertThat(isBlocked.isDone()).isTrue();
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(registeredColumn, Domain.singleValue(BIGINT, 2L))));
    }

    private DynamicFilter createDynamicFilter(
            LocalDynamicFiltersCollector collector,
            List<DynamicFilters.Descriptor> descriptors,
            Map<Symbol, ColumnHandle> columnsMap)
    {
        return collector.createDynamicFilter(descriptors, columnsMap, PLANNER_CONTEXT);
    }
}
