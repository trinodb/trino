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
package io.trino.operator.scalar.timestamptz;

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.scalar.PartialEvaluationAssertions;
import io.trino.operator.scalar.PartialEvaluationAssertions.Typed;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.LongTimeWithTimeZone;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.Type;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrExpressionOptimizer;
import io.trino.sql.planner.Symbol;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.operator.scalar.PartialEvaluationAssertions.project;
import static io.trino.operator.scalar.timetz.AtTimeZone.AT_TIMEZONE_FUNCTION_NAME;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateTimeEncoding.packTimeWithTimeZone;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TimeWithTimeZoneType.TIME_TZ_MILLIS;
import static io.trino.spi.type.TimeWithTimeZoneType.TIME_TZ_PICOS;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_PICOS;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestAtTimeZone
{
    private QueryAssertions assertions;

    @BeforeAll
    public void init()
    {
        Session session = testSessionBuilder()
                .setTimeZoneKey(getTimeZoneKey("Pacific/Apia"))
                .build();
        assertions = new QueryAssertions(session);
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    public void testAtTimeZone()
    {
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56 +07:09', 'America/Los_Angeles')")).matches("TIMESTAMP '2020-04-30 22:25:56 America/Los_Angeles'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.1 +07:09', 'America/Los_Angeles')")).matches("TIMESTAMP '2020-04-30 22:25:56.1 America/Los_Angeles'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.12 +07:09', 'America/Los_Angeles')")).matches("TIMESTAMP '2020-04-30 22:25:56.12 America/Los_Angeles'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.123 +07:09', 'America/Los_Angeles')")).matches("TIMESTAMP '2020-04-30 22:25:56.123 America/Los_Angeles'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.1234 +07:09', 'America/Los_Angeles')")).matches("TIMESTAMP '2020-04-30 22:25:56.1234 America/Los_Angeles'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.12345 +07:09', 'America/Los_Angeles')")).matches("TIMESTAMP '2020-04-30 22:25:56.12345 America/Los_Angeles'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.123456 +07:09', 'America/Los_Angeles')")).matches("TIMESTAMP '2020-04-30 22:25:56.123456 America/Los_Angeles'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.1234567 +07:09', 'America/Los_Angeles')")).matches("TIMESTAMP '2020-04-30 22:25:56.1234567 America/Los_Angeles'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.12345678 +07:09', 'America/Los_Angeles')")).matches("TIMESTAMP '2020-04-30 22:25:56.12345678 America/Los_Angeles'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.123456789 +07:09', 'America/Los_Angeles')")).matches("TIMESTAMP '2020-04-30 22:25:56.123456789 America/Los_Angeles'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.1234567891 +07:09', 'America/Los_Angeles')")).matches("TIMESTAMP '2020-04-30 22:25:56.1234567891 America/Los_Angeles'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.12345678912 +07:09', 'America/Los_Angeles')")).matches("TIMESTAMP '2020-04-30 22:25:56.12345678912 America/Los_Angeles'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.123456789123 +07:09', 'America/Los_Angeles')")).matches("TIMESTAMP '2020-04-30 22:25:56.123456789123 America/Los_Angeles'");
    }

    @Test
    public void testAtTimeZoneWithOffset()
    {
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56 +07:09', INTERVAL '03:04' HOUR TO MINUTE)")).matches("TIMESTAMP '2020-05-01 08:29:56 +03:04'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.1 +07:09', INTERVAL '03:04' HOUR TO MINUTE)")).matches("TIMESTAMP '2020-05-01 08:29:56.1 +03:04'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.12 +07:09', INTERVAL '03:04' HOUR TO MINUTE)")).matches("TIMESTAMP '2020-05-01 08:29:56.12 +03:04'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.123 +07:09', INTERVAL '03:04' HOUR TO MINUTE)")).matches("TIMESTAMP '2020-05-01 08:29:56.123 +03:04'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.1234 +07:09', INTERVAL '03:04' HOUR TO MINUTE)")).matches("TIMESTAMP '2020-05-01 08:29:56.1234 +03:04'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.12345 +07:09', INTERVAL '03:04' HOUR TO MINUTE)")).matches("TIMESTAMP '2020-05-01 08:29:56.12345 +03:04'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.123456 +07:09', INTERVAL '03:04' HOUR TO MINUTE)")).matches("TIMESTAMP '2020-05-01 08:29:56.123456 +03:04'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.1234567 +07:09', INTERVAL '03:04' HOUR TO MINUTE)")).matches("TIMESTAMP '2020-05-01 08:29:56.1234567 +03:04'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.12345678 +07:09', INTERVAL '03:04' HOUR TO MINUTE)")).matches("TIMESTAMP '2020-05-01 08:29:56.12345678 +03:04'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.123456789 +07:09', INTERVAL '03:04' HOUR TO MINUTE)")).matches("TIMESTAMP '2020-05-01 08:29:56.123456789 +03:04'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.1234567891 +07:09', INTERVAL '03:04' HOUR TO MINUTE)")).matches("TIMESTAMP '2020-05-01 08:29:56.1234567891 +03:04'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.12345678912 +07:09', INTERVAL '03:04' HOUR TO MINUTE)")).matches("TIMESTAMP '2020-05-01 08:29:56.12345678912 +03:04'");
        assertThat(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56.123456789123 +07:09', INTERVAL '03:04' HOUR TO MINUTE)")).matches("TIMESTAMP '2020-05-01 08:29:56.123456789123 +03:04'");
    }

    @Test
    public void testEmptyTimeZone()
    {
        // constant folded at planning time
        assertTrinoExceptionThrownBy(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56 +07:09', '')")::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("'' is not a valid time zone");

        // evaluated at runtime
        assertTrinoExceptionThrownBy(assertions.expression("at_timezone(TIMESTAMP '2020-05-01 12:34:56 +07:09', zone)")
                .binding("zone", "VARCHAR ''")::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("'' is not a valid time zone");
    }

    @Test
    public void testTimeZoneFunctionsPartialEvaluation()
    {
        PartialEvaluationAssertions parity = new PartialEvaluationAssertions(new TestingFunctionResolution(assertions.getQueryRunner()));
        List<String> zones = List.of("UTC", "America/Los_Angeles", "Pacific/Apia", "+08:45", "-05:00");
        long epochMillis = 1_588_336_496_123L;
        long packedTsTz = packDateTimeWithZone(epochMillis, getTimeZoneKey("+07:09"));
        LongTimestampWithTimeZone longTsTz = LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, 456_789_123, getTimeZoneKey("+07:09"));
        long packedTimeTz = packTimeWithTimeZone(45_296_123_000_000L, 429);
        LongTimeWithTimeZone longTimeTz = new LongTimeWithTimeZone(45_296_123_456_789_123L, 429);
        long epochMicros = epochMillis * 1_000L;
        LongTimestamp longTimestamp = new LongTimestamp(epochMicros, 456_000);

        for (String zone : zones) {
            Typed zoneValue = new Typed(VARCHAR, utf8Slice(zone));

            parity.assertParity("at_timezone", Set.of(1), new Typed(TIMESTAMP_TZ_MILLIS, packedTsTz), zoneValue);
            parity.assertParity("at_timezone", Set.of(1), new Typed(TIMESTAMP_TZ_MILLIS, null), zoneValue);
            parity.assertParity("at_timezone", Set.of(1), new Typed(TIMESTAMP_TZ_PICOS, longTsTz), zoneValue);
            parity.assertParity("at_timezone", Set.of(1), new Typed(TIMESTAMP_TZ_PICOS, null), zoneValue);

            parity.assertParity("with_timezone", Set.of(1), new Typed(TIMESTAMP_MILLIS, epochMicros), zoneValue);
            parity.assertParity("with_timezone", Set.of(1), new Typed(TIMESTAMP_MICROS, epochMicros), zoneValue);
            parity.assertParity("with_timezone", Set.of(1), new Typed(TIMESTAMP_NANOS, longTimestamp), zoneValue);
            parity.assertParity("with_timezone", Set.of(1), new Typed(TIMESTAMP_MILLIS, null), zoneValue);

            parity.assertParity(AT_TIMEZONE_FUNCTION_NAME, Set.of(1), new Typed(TIME_TZ_MILLIS, packedTimeTz), zoneValue);
            parity.assertParity(AT_TIMEZONE_FUNCTION_NAME, Set.of(1), new Typed(TIME_TZ_PICOS, longTimeTz), zoneValue);
            parity.assertParity(AT_TIMEZONE_FUNCTION_NAME, Set.of(1), new Typed(TIME_TZ_MILLIS, null), zoneValue);

            parity.assertParity("from_unixtime", Set.of(1), new Typed(DOUBLE, 1_588_336_496.123), zoneValue);
            parity.assertParity("from_unixtime", Set.of(1), new Typed(DOUBLE, null), zoneValue);
        }

        parity.assertParity("from_unixtime", Set.of(1, 2), new Typed(DOUBLE, 1_588_336_496.123), new Typed(BIGINT, 5L), new Typed(BIGINT, 30L));
        parity.assertParity("from_unixtime", Set.of(1, 2), new Typed(DOUBLE, 1_588_336_496.123), new Typed(BIGINT, -8L), new Typed(BIGINT, 0L));
        parity.assertParity("from_unixtime", Set.of(1, 2), new Typed(DOUBLE, null), new Typed(BIGINT, 5L), new Typed(BIGINT, 30L));

        // Invalid constant zones must not fail at planning time when input is NULL,
        // and must fail identically at runtime on non-NULL input
        assertThat(assertions.expression("at_timezone(ts, 'Mars/Olympus')")
                .binding("ts", "CAST(NULL AS timestamp(3) with time zone)"))
                .isNull(TIMESTAMP_TZ_MILLIS);
        assertThat(assertions.expression("with_timezone(ts, 'Mars/Olympus')")
                .binding("ts", "CAST(NULL AS timestamp(3))"))
                .isNull(TIMESTAMP_TZ_MILLIS);
        assertThat(assertions.expression("t AT TIME ZONE 'Mars/Olympus'")
                .binding("t", "CAST(NULL AS time(3) with time zone)"))
                .isNull(TIME_TZ_MILLIS);
        assertThat(assertions.expression("from_unixtime(u, 'Mars/Olympus')")
                .binding("u", "CAST(NULL AS double)"))
                .isNull(TIMESTAMP_TZ_MILLIS);
        assertThat(assertions.expression("from_unixtime(u, 25, 0)")
                .binding("u", "CAST(NULL AS double)"))
                .isNull(TIMESTAMP_TZ_MILLIS);

        assertTrinoExceptionThrownBy(assertions.expression("at_timezone(ts, 'Mars/Olympus')")
                .binding("ts", "TIMESTAMP '2020-05-01 12:34:56.123 +07:09'")::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("'Mars/Olympus' is not a valid time zone");
        assertTrinoExceptionThrownBy(assertions.expression("with_timezone(ts, 'Mars/Olympus')")
                .binding("ts", "TIMESTAMP '2020-05-01 12:34:56.123'")::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("'Mars/Olympus' is not a valid time zone");
        assertTrinoExceptionThrownBy(assertions.expression("from_unixtime(u, 'Mars/Olympus')")
                .binding("u", "1588336496.123")::evaluate)
                .hasMessageContaining("Time zone not supported");
        assertTrinoExceptionThrownBy(assertions.expression("from_unixtime(u, 25, 0)")
                .binding("u", "1588336496.123")::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT);
    }

    @Test
    public void testTimeZoneFunctionsShareTemplateAcrossDifferentZones()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(assertions.getQueryRunner());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        List<String> zones = List.of("UTC", "America/Los_Angeles", "Pacific/Apia", "+08:45");

        long epochMillis = 1_588_336_496_123L;
        long packedTsTz = packDateTimeWithZone(epochMillis, getTimeZoneKey("UTC"));
        assertSharesSingleTemplate(
                functions,
                optimizer,
                "at_timezone",
                TIMESTAMP_TZ_MILLIS,
                writeNativeValue(TIMESTAMP_TZ_MILLIS, packedTsTz),
                zones,
                true);

        long epochMicros = epochMillis * 1_000L;
        assertSharesSingleTemplate(
                functions,
                optimizer,
                "with_timezone",
                TIMESTAMP_MILLIS,
                writeNativeValue(TIMESTAMP_MILLIS, epochMicros),
                zones,
                false);

        long packedTimeTz = packTimeWithTimeZone(45_296_123_000_000L, 0);
        assertSharesSingleTemplate(
                functions,
                optimizer,
                AT_TIMEZONE_FUNCTION_NAME,
                TIME_TZ_MILLIS,
                writeNativeValue(TIME_TZ_MILLIS, packedTimeTz),
                zones,
                true);

        assertSharesSingleTemplate(
                functions,
                optimizer,
                "from_unixtime",
                DOUBLE,
                writeNativeValue(DOUBLE, 1_588_336_496.123),
                zones,
                false);
    }

    private static void assertSharesSingleTemplate(
            TestingFunctionResolution functions,
            IrExpressionOptimizer optimizer,
            String functionName,
            Type inputType,
            Block input,
            List<String> zones,
            boolean expectedNeverFails)
    {
        PageFunctionCompiler compiler = functions.getPageFunctionCompiler(100);
        Reference inputColumn = new Reference(inputType, "x");
        Map<Symbol, Integer> layout = Map.of(new Symbol(inputType, "x"), 0);

        for (String zone : zones) {
            Type zoneType = createVarcharType(zone.length());
            ResolvedFunction resolved = functions.resolveFunction(functionName, fromTypes(inputType, zoneType));
            Expression zoneArgument = new Cast(new Constant(zoneType, utf8Slice(zone)), VARCHAR);
            Expression expr = new Call(resolved, List.of(inputColumn, zoneArgument));
            Expression optimized = optimizer.process(expr, testSession(), emptySymbolAllocator(), ImmutableMap.of()).orElseThrow();
            assertThat(optimized).isInstanceOfSatisfying(Call.class, call -> {
                assertThat(call.function().neverFails()).isEqualTo(expectedNeverFails);
                assertThat(call.function().partialApplication())
                        .hasValueSatisfying(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(1));
            });
            Block result = project(compiler, optimized, layout, new Page(input));
            assertThat(result.getPositionCount()).isEqualTo(1);
            assertThat(result.isNull(0)).isFalse();
        }

        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
        assertThat(compiler.getProjectionTemplateCache().getRequestCount()).isEqualTo(zones.size());
        assertThat(compiler.getProjectionTemplateCache().getHitRate()).isEqualTo(0.75);
    }
}
