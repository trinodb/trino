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

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.SqlTimestampWithTimeZone;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.Type;
import io.trino.sql.planner.StaticTimeZones.Zone;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.time.ZonedDateTime;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/// Checks the zones [StaticTimeZones] derives for query outputs against the zones of the values the
/// queries return
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
final class TestStaticTimeZonesOfResults
{
    private static final TimeZoneKey WARSAW = getTimeZoneKey("Europe/Warsaw");
    private static final long EPOCH_MILLIS = 1_588_336_496_789L;

    private final QueryRunner runner = createQueryRunner();

    private static QueryRunner createQueryRunner()
    {
        Session session = testSessionBuilder()
                .setCatalog("mock")
                .setSchema("default")
                .build();
        QueryRunner runner = new StandaloneQueryRunner(session);
        runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withGetColumns(_ -> List.of(
                        new ColumnMetadata("k", BIGINT),
                        columnWithTimeZone("utc_ts", TIMESTAMP_TZ_MILLIS, UTC_KEY),
                        columnWithTimeZone("warsaw_ts", TIMESTAMP_TZ_MILLIS, WARSAW),
                        columnWithTimeZone("warsaw_ts_micros", TIMESTAMP_TZ_MICROS, WARSAW)))
                .withData(_ -> List.of(
                        row(1, EPOCH_MILLIS),
                        row(1, EPOCH_MILLIS + 3_600_000),
                        row(2, EPOCH_MILLIS + 86_400_000)))
                .build()));
        runner.createCatalog("mock", "mock", ImmutableMap.of());
        return runner;
    }

    private static ColumnMetadata columnWithTimeZone(String name, Type type, TimeZoneKey timeZone)
    {
        return ColumnMetadata.builder()
                .setName(name)
                .setType(type)
                .setTimeZone(Optional.of(timeZone))
                .build();
    }

    private static List<Object> row(long k, long epochMillis)
    {
        return List.of(
                k,
                packDateTimeWithZone(epochMillis, UTC_KEY),
                packDateTimeWithZone(epochMillis, WARSAW),
                LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, 456_000_000, WARSAW));
    }

    @AfterAll
    void tearDown()
    {
        runner.close();
    }

    @Test
    void testTableScan()
    {
        assertZone("SELECT utc_ts FROM t", UTC_KEY);
        assertZone("SELECT warsaw_ts_micros FROM t", WARSAW);
    }

    @Test
    void testScalarFunctions()
    {
        assertZone("SELECT date_trunc('day', warsaw_ts) FROM t", WARSAW);
        assertZone("SELECT date_add('day', k, warsaw_ts) FROM t", WARSAW);
        assertZone("SELECT warsaw_ts_micros + INTERVAL '1' DAY FROM t", WARSAW);
        assertZone("SELECT INTERVAL '1' MONTH + warsaw_ts FROM t", WARSAW);
        assertZone("SELECT warsaw_ts - INTERVAL '1' MONTH FROM t", WARSAW);
        assertZone("SELECT utc_ts AT TIME ZONE 'Asia/Tokyo' FROM t", getTimeZoneKey("Asia/Tokyo"));
    }

    @Test
    void testNestedTypes()
    {
        assertZone("SELECT ROW(k, warsaw_ts) FROM t", WARSAW);
        assertZone("SELECT ARRAY[warsaw_ts, date_trunc('day', warsaw_ts)][2] FROM t", WARSAW);
        assertZone("SELECT element_at(map(ARRAY[k], ARRAY[warsaw_ts]), k) FROM t", WARSAW);
        assertZone("SELECT x FROM t CROSS JOIN UNNEST(ARRAY[warsaw_ts, warsaw_ts]) u(x)", WARSAW);
    }

    @Test
    void testAggregation()
    {
        assertZone("SELECT min(warsaw_ts) FROM t", WARSAW);
        assertZone("SELECT max(warsaw_ts) FROM t GROUP BY k", WARSAW);
        assertZone("SELECT arbitrary(warsaw_ts) FROM t GROUP BY k", WARSAW);
        assertZone("SELECT warsaw_ts FROM t GROUP BY warsaw_ts", WARSAW);
        assertZone("SELECT warsaw_ts FROM t GROUP BY GROUPING SETS ((warsaw_ts), ())", WARSAW);
        assertZone("SELECT max(warsaw_ts, 2) FROM t", WARSAW);
        assertZone("SELECT min_by(warsaw_ts, k) FROM t", WARSAW);
        assertZone("SELECT max_by(warsaw_ts, k, 2) FROM t", WARSAW);
        assertZone("SELECT array_agg(warsaw_ts) FROM t", WARSAW);
        assertZone("SELECT map_agg(k, warsaw_ts) FROM t", WARSAW);
    }

    @Test
    void testWindow()
    {
        assertZone("SELECT lag(warsaw_ts) OVER (ORDER BY warsaw_ts) FROM t", WARSAW);
        assertZone("SELECT first_value(warsaw_ts) OVER (PARTITION BY k ORDER BY warsaw_ts) FROM t", WARSAW);
        assertZone("SELECT max(warsaw_ts) OVER (PARTITION BY k) FROM t", WARSAW);
        assertZone("SELECT lead(warsaw_ts, 2, date_trunc('day', warsaw_ts)) OVER (ORDER BY warsaw_ts) FROM t", WARSAW);
        assertZone("SELECT nth_value(warsaw_ts, 2) OVER (ORDER BY warsaw_ts) FROM t", WARSAW);
    }

    @Test
    void testSetOperationsAndJoins()
    {
        assertZone("SELECT warsaw_ts FROM t UNION ALL SELECT warsaw_ts_micros FROM t", WARSAW);
        assertZone("SELECT b.warsaw_ts FROM t a JOIN t b ON a.k = b.k", WARSAW);
        assertZone("SELECT b.utc_ts FROM t a LEFT JOIN t b ON a.k = b.k + 1", UTC_KEY);
    }

    private void assertZone(@Language("SQL") String sql, TimeZoneKey zone)
    {
        assertThat(derivedZone(sql)).as(sql).isEqualTo(new Zone.Known(zone));
        assertThat(resultZones(sql)).as(sql).containsOnly(zone);
    }

    /// Zone of the only output column of the plan of `sql`
    private Zone derivedZone(@Language("SQL") String sql)
    {
        return runner.inTransaction(session -> {
            PlanNode root = runner.createPlan(session, sql).getRoot();
            OutputNode output = (OutputNode) root;
            return new CachingStaticTimeZoneProvider(session, runner.getPlannerContext().getMetadata(), Optional.empty()).getZone(root, getOnlyElement(output.getOutputSymbols()));
        });
    }

    /// Zones of the `timestamp with time zone` values `sql` returns
    private Set<TimeZoneKey> resultZones(@Language("SQL") String sql)
    {
        Set<TimeZoneKey> zones = new HashSet<>();
        for (MaterializedRow row : runner.execute(sql).getMaterializedRows()) {
            collectZones(row.getFields(), zones);
        }
        return zones;
    }

    private static void collectZones(Object value, Set<TimeZoneKey> zones)
    {
        switch (value) {
            case null -> {}
            case SqlTimestampWithTimeZone timestamp -> zones.add(timestamp.getTimeZoneKey());
            case ZonedDateTime timestamp -> zones.add(getTimeZoneKey(timestamp.getZone().getId()));
            case Collection<?> elements -> elements.forEach(element -> collectZones(element, zones));
            case Map<?, ?> map -> map.forEach((key, entryValue) -> {
                collectZones(key, zones);
                collectZones(entryValue, zones);
            });
            default -> {}
        }
    }
}
