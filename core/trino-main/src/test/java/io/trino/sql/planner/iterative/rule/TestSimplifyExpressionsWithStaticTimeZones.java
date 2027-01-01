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
package io.trino.sql.planner.iterative.rule;

import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.planner.ExpressionExtractor;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

final class TestSimplifyExpressionsWithStaticTimeZones
        extends BasePlanTest
{
    private static final TimeZoneKey WARSAW = getTimeZoneKey("Europe/Warsaw");

    @Override
    protected PlanTester createPlanTester()
    {
        Session session = testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema("test_schema")
                .build();
        PlanTester planTester = PlanTester.create(session);
        planTester.createCatalog(
                TEST_CATALOG_NAME,
                MockConnectorFactory.builder()
                        .withGetColumns(_ -> List.of(
                                new ColumnMetadata("k", BIGINT),
                                columnWithTimeZone("utc_ts", TIMESTAMP_TZ_MILLIS, Optional.of(UTC_KEY)),
                                columnWithTimeZone("warsaw_ts", TIMESTAMP_TZ_MICROS, Optional.of(WARSAW)),
                                columnWithTimeZone("unknown_ts", TIMESTAMP_TZ_MILLIS, Optional.empty())))
                        .build(),
                Map.of());
        return planTester;
    }

    private static ColumnMetadata columnWithTimeZone(String name, Type type, Optional<TimeZoneKey> timeZone)
    {
        return ColumnMetadata.builder()
                .setName(name)
                .setType(type)
                .setTimeZone(timeZone)
                .build();
    }

    @Test
    void testColumnInZone()
    {
        assertNoAtTimeZone("SELECT at_timezone(utc_ts, 'UTC') FROM t");
        assertNoAtTimeZone("SELECT utc_ts AT TIME ZONE 'UTC' FROM t");
        assertNoAtTimeZone("SELECT at_timezone(warsaw_ts, 'Europe/Warsaw') FROM t");
    }

    @Test
    void testColumnInOtherZone()
    {
        assertAtTimeZone("SELECT at_timezone(utc_ts, 'Europe/Warsaw') FROM t");
        assertAtTimeZone("SELECT at_timezone(warsaw_ts, 'UTC') FROM t");
    }

    @Test
    void testColumnInUnknownZone()
    {
        assertAtTimeZone("SELECT at_timezone(unknown_ts, 'UTC') FROM t");
    }

    @Test
    void testFilter()
    {
        assertNoAtTimeZone("SELECT k FROM t WHERE hour(at_timezone(utc_ts, 'UTC')) = 1");
        assertAtTimeZone("SELECT k FROM t WHERE hour(at_timezone(utc_ts, 'Asia/Tokyo')) = 1");
    }

    @Test
    void testJoinCondition()
    {
        assertNoAtTimeZone("SELECT a.k FROM t a JOIN t b ON a.k = b.k AND hour(at_timezone(coalesce(a.utc_ts, b.utc_ts), 'UTC')) = 1");
        assertAtTimeZone("SELECT a.k FROM t a JOIN t b ON a.k = b.k AND hour(at_timezone(coalesce(a.utc_ts, b.utc_ts), 'Asia/Tokyo')) = 1");
    }

    @Test
    void testAcrossPlanNodes()
    {
        assertNoAtTimeZone("SELECT at_timezone(max(utc_ts), 'UTC') FROM t");
        assertNoAtTimeZone("SELECT at_timezone(b.warsaw_ts, 'Europe/Warsaw') FROM t a JOIN t b ON a.k = b.k");
        assertNoAtTimeZone("SELECT at_timezone(x, 'UTC') FROM (SELECT utc_ts x FROM t UNION ALL SELECT utc_ts FROM t)");
        assertAtTimeZone("SELECT at_timezone(x, 'UTC') FROM (SELECT utc_ts x FROM t UNION ALL SELECT warsaw_ts FROM t)");
    }

    @Test
    void testNested()
    {
        assertNoAtTimeZone("SELECT date_trunc('day', at_timezone(utc_ts, 'UTC')) FROM t");
        assertNoAtTimeZone("SELECT at_timezone(at_timezone(utc_ts, 'UTC'), 'UTC') FROM t");
        assertNoAtTimeZone("SELECT at_timezone(date_trunc('day', utc_ts), 'UTC') FROM t");
    }

    private void assertNoAtTimeZone(@Language("SQL") String sql)
    {
        assertThat(hasAtTimeZone(sql)).as(sql).isFalse();
    }

    private void assertAtTimeZone(@Language("SQL") String sql)
    {
        assertThat(hasAtTimeZone(sql)).as(sql).isTrue();
    }

    private boolean hasAtTimeZone(@Language("SQL") String sql)
    {
        return ExpressionExtractor.extractExpressions(plan(sql).getRoot()).stream()
                .flatMap(IrUtils::preOrder)
                .anyMatch(expression -> expression instanceof Call call && call.function().name().equals(builtinFunctionName("at_timezone")));
    }
}
