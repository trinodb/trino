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
package io.trino.sql.query;

import com.google.common.collect.ConcurrentHashMultiset;
import com.google.common.collect.Multiset;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.ConnectorViewDefinition.ViewColumn;
import io.trino.spi.connector.ReferencingView;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.statistics.TableStatistics;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import io.trino.testing.TestingAccessControlManager;
import io.trino.testing.services.junit.SequentialMethods;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static io.trino.SystemSessionProperties.CONCURRENT_METADATA_ENABLED;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.SELECT_COLUMN;
import static io.trino.testing.TestingAccessControlManager.privilege;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
@SequentialMethods // tests share the call counters
final class TestConcurrentMetadata
{
    private static final int TABLE_COUNT = 10;
    private static final int MAX_TOTAL_CONCURRENCY = 8;
    private static final long ROUND_TRIP_MILLIS = 200;
    private static final String JOINED_TABLES = "t0" + IntStream.range(1, TABLE_COUNT)
            .mapToObj(i -> " JOIN t%s ON t%s.x = t%s.x".formatted(i, i - 1, i))
            .collect(joining());

    private final CallTracker tableHandleCalls = new CallTracker();
    private final CallTracker statisticsCalls = new CallTracker();
    private final Set<List<ReferencingView>> tableHandleReferencingViews = ConcurrentHashMap.newKeySet();
    private final Multiset<SchemaTableName> viewLookups = ConcurrentHashMultiset.create();
    private final Set<String> managingCatalogUsers = ConcurrentHashMap.newKeySet();
    private final AtomicInteger flakyFailures = new AtomicInteger();
    private final QueryAssertions assertions = new QueryAssertions(new StandaloneQueryRunner(
            testSessionBuilder()
                    .setCatalog("mock")
                    .setSchema("default")
                    .build(),
            server -> server.addProperty("concurrent-metadata.max-total-concurrency", String.valueOf(MAX_TOTAL_CONCURRENCY))));
    private final Session concurrentSession = Session.builder(assertions.getDefaultSession())
            .setSystemProperty(CONCURRENT_METADATA_ENABLED, "true")
            .build();
    private final Session sequentialSession = Session.builder(assertions.getDefaultSession())
            .setSystemProperty(CONCURRENT_METADATA_ENABLED, "false")
            .build();

    TestConcurrentMetadata()
    {
        QueryRunner runner = assertions.getQueryRunner();
        runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withConcurrentMetadata()
                .withListSchemaNames(_ -> List.of("default"))
                .withGetTableHandle((_, name) -> tableHandleCalls.call(name, () -> switch (name.getTableName()) {
                    case "missing" -> null;
                    case "failing" -> throw new TrinoException(GENERIC_USER_ERROR, "Failing table");
                    case "flaky" -> {
                        if (flakyFailures.getAndDecrement() > 0) {
                            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Flaky table");
                        }
                        yield new MockConnectorTableHandle(name);
                    }
                    default -> new MockConnectorTableHandle(name);
                }))
                .withGetTableHandleObserver((_, referencingViews) -> tableHandleReferencingViews.add(referencingViews))
                .withGetViewObserver((name, _) -> viewLookups.add(name))
                .withGetColumns(_ -> List.of(new ColumnMetadata("x", BIGINT)))
                .withGetTableStatistics(name -> statisticsCalls.call(name, TableStatistics::empty))
                .withGetViews((_, _) -> Map.of(
                        new SchemaTableName("default", "joined_view"), view("SELECT t0.x FROM " + JOINED_TABLES),
                        new SchemaTableName("default", "nested_view"), view("SELECT v.x FROM joined_view v JOIN outer_table o ON v.x = o.x")))
                .build()));
        runner.createCatalog("mock", "mock", Map.of());
        runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withName("managing")
                .withConcurrentMetadata()
                .withManagesViewSecurity(true)
                .withSessionObserver(session -> managingCatalogUsers.add(session.getUser()))
                .withGetMaterializedViews((session, _) -> {
                    managingCatalogUsers.add(session.getUser());
                    return Map.of();
                })
                .withRedirectTable((session, _) -> {
                    managingCatalogUsers.add(session.getUser());
                    return Optional.empty();
                })
                .withGetTableHandle((_, name) -> tableHandleCalls.call(name, () -> new MockConnectorTableHandle(name)))
                .withGetColumns(_ -> List.of(new ColumnMetadata("x", BIGINT)))
                .withGetViews((_, _) -> Map.of(new SchemaTableName("default", "definer_view"), new ConnectorViewDefinition(
                        "SELECT t0.x FROM " + JOINED_TABLES,
                        Optional.of("managing"),
                        Optional.of("default"),
                        List.of(new ViewColumn("x", BIGINT.getTypeId(), Optional.empty())),
                        Optional.empty(),
                        Optional.of("view_owner"),
                        false,
                        List.of())))
                .build()));
        runner.createCatalog("managing", "managing", Map.of());
        runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withName("unavailable")
                .withMetadataWrapper(_ -> {
                    throw new TrinoException(GENERIC_INTERNAL_ERROR, "Catalog is unavailable");
                })
                .build()));
        runner.createCatalog("unavailable", "unavailable", Map.of());
    }

    private static ConnectorViewDefinition view(String sql)
    {
        return new ConnectorViewDefinition(
                sql,
                Optional.of("mock"),
                Optional.of("default"),
                List.of(new ViewColumn("x", BIGINT.getTypeId(), Optional.empty())),
                Optional.empty(),
                Optional.empty(),
                true,
                List.of());
    }

    @AfterAll
    void teardown()
    {
        assertions.close();
    }

    @Test
    void testTableLookupsOverlap()
    {
        @Language("SQL") String query = "EXPLAIN SELECT count(*) FROM " + JOINED_TABLES;
        try {
            setRoundTripMillis(ROUND_TRIP_MILLIS);
            assertions.execute(concurrentSession, query);
            // the tables are looked up and their statistics fetched at the same time, up to the limit across all
            // queries, and the rest one at a time, each table once
            assertThat(tableHandleCalls.maxInFlight()).isEqualTo(MAX_TOTAL_CONCURRENCY);
            assertThat(statisticsCalls.maxInFlight()).isEqualTo(MAX_TOTAL_CONCURRENCY);
            assertThat(tableHandleCalls.callsPerTable()).hasSize(TABLE_COUNT).containsOnly(1);
            assertThat(statisticsCalls.callsPerTable()).hasSize(TABLE_COUNT).containsOnly(1);

            setRoundTripMillis(ROUND_TRIP_MILLIS);
            assertions.execute(sequentialSession, query);
            assertThat(tableHandleCalls.maxInFlight()).isEqualTo(1);
            assertThat(statisticsCalls.maxInFlight()).isEqualTo(1);
        }
        finally {
            setRoundTripMillis(0);
        }
    }

    @Test
    void testViewTableLookupsOverlap()
    {
        try {
            setRoundTripMillis(ROUND_TRIP_MILLIS);
            tableHandleReferencingViews.clear();
            assertions.execute(concurrentSession, "EXPLAIN SELECT * FROM joined_view");
            assertThat(tableHandleCalls.maxInFlight()).isEqualTo(MAX_TOTAL_CONCURRENCY);
            assertThat(tableHandleCalls.callsPerTable()).hasSize(TABLE_COUNT).containsOnly(1);
            assertThat(tableHandleReferencingViews)
                    .containsExactly(List.of(new ReferencingView(new CatalogSchemaTableName("mock", "default", "joined_view"), true)));
        }
        finally {
            setRoundTripMillis(0);
        }
    }

    @Test
    void testDefinerViewLookupsUseInvokerIdentity()
    {
        try {
            setRoundTripMillis(ROUND_TRIP_MILLIS);
            managingCatalogUsers.clear();

            assertions.execute(concurrentSession, "EXPLAIN SELECT * FROM managing.default.definer_view");

            assertThat(tableHandleCalls.maxInFlight()).isEqualTo(MAX_TOTAL_CONCURRENCY);
            assertThat(tableHandleCalls.callsPerTable()).hasSize(TABLE_COUNT).containsOnly(1);
            assertThat(managingCatalogUsers).containsExactly(concurrentSession.getUser());
        }
        finally {
            setRoundTripMillis(0);
        }
    }

    @Test
    void testNestedViewRelationsAreLookedUpOnce()
    {
        tableHandleCalls.reset(0);
        viewLookups.clear();

        assertions.execute(concurrentSession, "EXPLAIN SELECT * FROM nested_view");

        // the analysis reuses what was prefetched with the views each relation is read through
        assertThat(tableHandleCalls.callsPerTable()).hasSize(TABLE_COUNT + 1).containsOnly(1);
        // every relation is checked for being a view, the two views and all the tables
        assertThat(viewLookups.elementSet()).hasSize(TABLE_COUNT + 3);
        assertThat(viewLookups.entrySet()).allMatch(entry -> entry.getCount() == 1);
    }

    @Test
    void testFailedLookupIsRepeated()
    {
        tableHandleCalls.reset(0);
        flakyFailures.set(1);
        assertions.execute(concurrentSession, "EXPLAIN SELECT * FROM t0, flaky");
        assertThat(tableHandleCalls.calls(new SchemaTableName("default", "flaky"))).isEqualTo(2);
    }

    @Test
    void testUnavailableCatalogOfUnreadTables()
    {
        // the target exists, so the query never reads the tables of the unavailable catalog
        for (Session session : List.of(concurrentSession, sequentialSession)) {
            assertions.execute(session, "CREATE TABLE IF NOT EXISTS t0 AS SELECT * FROM unavailable.default.a, unavailable.default.b");
        }
    }

    @Test
    void testFailuresKeepQueryOrder()
    {
        assertSameFailure("SELECT * FROM t0, failing, missing", "Failing table");
        assertSameFailure("SELECT * FROM t0, missing, failing", ".*Table 'mock.default.missing' does not exist");
        assertSameFailure("SELECT * FROM t0 WHERE x IN (SELECT x FROM failing) AND x IN (SELECT x FROM missing)", "Failing table");
    }

    @Test
    void testAccessControlKeepsQueryOrder()
    {
        TestingAccessControlManager accessControl = assertions.getQueryRunner().getAccessControl();
        accessControl.deny(privilege("t1.x", SELECT_COLUMN));
        try {
            // tables are resolved before access to their columns is checked
            assertSameFailure("SELECT * FROM t1, missing", ".*Table 'mock.default.missing' does not exist");
            assertSameFailure("SELECT * FROM t1, t2", "Access Denied: Cannot select from columns .* mock.default.t1");
        }
        finally {
            accessControl.reset();
        }
    }

    private void assertSameFailure(@Language("SQL") String query, String expectedMessage)
    {
        for (Session session : List.of(concurrentSession, sequentialSession)) {
            assertThat(assertions.query(session, query))
                    .failure()
                    .hasMessageMatching(expectedMessage);
        }
    }

    private void setRoundTripMillis(long roundTripMillis)
    {
        tableHandleCalls.reset(roundTripMillis);
        statisticsCalls.reset(roundTripMillis);
    }

    private static class CallTracker
    {
        private final Multiset<SchemaTableName> calls = ConcurrentHashMultiset.create();
        private final AtomicInteger inFlight = new AtomicInteger();
        private final AtomicInteger maxInFlight = new AtomicInteger();
        private volatile long roundTripMillis;

        public <T> T call(SchemaTableName table, Supplier<T> call)
        {
            calls.add(table);
            maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
            try {
                Thread.sleep(roundTripMillis);
                return call.get();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
            finally {
                inFlight.decrementAndGet();
            }
        }

        public void reset(long roundTripMillis)
        {
            calls.clear();
            maxInFlight.set(0);
            this.roundTripMillis = roundTripMillis;
        }

        public int maxInFlight()
        {
            return maxInFlight.get();
        }

        public int calls(SchemaTableName table)
        {
            return calls.count(table);
        }

        public List<Integer> callsPerTable()
        {
            return calls.entrySet().stream()
                    .map(Multiset.Entry::getCount)
                    .toList();
        }
    }
}
