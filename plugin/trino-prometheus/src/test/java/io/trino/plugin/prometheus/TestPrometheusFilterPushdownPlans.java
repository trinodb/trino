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
package io.trino.plugin.prometheus;

import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.sql.planner.assertions.BasePushdownPlanTest;
import io.trino.testing.PlanTester;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.time.Instant;
import java.util.Optional;

import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.plugin.prometheus.PrometheusClient.TIMESTAMP_COLUMN_TYPE;
import static io.trino.plugin.prometheus.PrometheusSplitManager.decimalSecondString;
import static io.trino.plugin.prometheus.PrometheusSplitManager.generateTimesForSplits;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.TimeUnit.DAYS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestPrometheusFilterPushdownPlans
        extends BasePushdownPlanTest
{
    private PrometheusHttpServer prometheusHttpServer;

    @Override
    protected PlanTester createPlanTester()
    {
        Session session = testSessionBuilder()
                .setCatalog("prometheus")
                .setSchema("default")
                .setSystemProperty("iterative_optimizer_timeout", "20s")
                .build();

        prometheusHttpServer = new PrometheusHttpServer();
        PlanTester planTester = PlanTester.create(session);
        try {
            planTester.installPlugin(new PrometheusPlugin());
            planTester.createCatalog(
                    "prometheus",
                    "prometheus",
                    ImmutableMap.of("prometheus.uri", prometheusHttpServer.resolve("/prometheus-data/prometheus-metrics.json").toString()));
        }
        catch (Throwable e) {
            closeAllSuppress(e, planTester, prometheusHttpServer::stop);
            throw e;
        }
        return planTester;
    }

    @AfterAll
    public void stopServer()
    {
        prometheusHttpServer.stop();
    }

    @Test
    public void testFilterAboveProjectedFilter()
    {
        // The projection keeps the two filters apart, so each one is pushed into the scan on its own
        ConnectorTableHandle expected = new PrometheusTableHandle("default", "up", Optional.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                new PrometheusColumnHandle("timestamp", TIMESTAMP_COLUMN_TYPE, 1), Domain.create(
                        ValueSet.ofRanges(
                                Range.range(TIMESTAMP_COLUMN_TYPE, utc("2026-12-01T00:00:00Z"), false, utc("2026-12-10T00:00:00Z"), false),
                                Range.greaterThan(TIMESTAMP_COLUMN_TYPE, utc("2026-12-20T00:00:00Z"))),
                        false)))));

        assertPlan(
                """
                SELECT * FROM (
                    SELECT timestamp AT TIME ZONE 'America/Los_Angeles' local_time, value
                    FROM up
                    WHERE timestamp > TIMESTAMP '2026-12-01 00:00:00 UTC')
                WHERE local_time < TIMESTAMP '2026-12-10 00:00:00 UTC' OR local_time > TIMESTAMP '2026-12-20 00:00:00 UTC'
                """,
                anyTree(tableScan(expected::equals, TupleDomain.all(), ImmutableMap.of())));
    }

    @Test
    public void testFiltersWithOneCommonTimestamp()
    {
        PrometheusTableHandle expected = new PrometheusTableHandle("default", "up", Optional.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                new PrometheusColumnHandle("timestamp", TIMESTAMP_COLUMN_TYPE, 1), Domain.singleValue(TIMESTAMP_COLUMN_TYPE, utc("2026-12-01T00:00:00Z"))))));

        assertPlan(
                """
                SELECT * FROM (
                    SELECT timestamp AT TIME ZONE 'America/Los_Angeles' local_time, value
                    FROM up
                    WHERE timestamp BETWEEN TIMESTAMP '2026-12-01 00:00:00 UTC' AND TIMESTAMP '2026-12-10 00:00:00 UTC')
                WHERE local_time <= TIMESTAMP '2026-12-01 00:00:00 UTC' OR local_time > TIMESTAMP '2026-12-10 00:00:00 UTC'
                """,
                anyTree(tableScan(expected::equals, TupleDomain.all(), ImmutableMap.of())));

        // The scan has to read the sample at this time
        assertThat(generateTimesForSplits(Instant.parse("2026-12-31T00:00:00Z"), new Duration(21, DAYS), new Duration(1, DAYS), expected))
                .containsExactly(decimalSecondString(Instant.parse("2026-12-01T00:00:00Z").toEpochMilli()));
    }

    private static long utc(String instant)
    {
        return packDateTimeWithZone(Instant.parse(instant).toEpochMilli(), UTC_KEY);
    }
}
