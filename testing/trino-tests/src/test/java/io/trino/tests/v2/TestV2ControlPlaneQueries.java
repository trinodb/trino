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
package io.trino.tests.v2;

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.io.Resources;
import com.google.inject.Key;
import io.airlift.log.Logger;
import io.trino.Session;
import io.trino.execution.v2.control.ControlledTaskHost;
import io.trino.execution.v2.control.V2ControlPlane;
import io.trino.execution.v2.control.V2WorkerTaskHost;
import io.trino.plugin.tpcds.TpcdsPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.Throwables.getStackTraceAsString;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.execution.v2.V2SessionProperties.V2_CONTROL_PLANE_ENABLED;
import static io.trino.execution.v2.V2SessionProperties.V2_CONTROL_PLANE_STRICT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Runs the TPC-H and TPC-DS queries over the V2 control plane on two workers, and compares each answer
 * with that of the default scheduler. A query the control plane does not admit runs on the default
 * scheduler, so the test also checks that every query is admitted, except those with a fragment V2
 * does not run.
 */
@Execution(SAME_THREAD)
public class TestV2ControlPlaneQueries
        extends AbstractTestQueryFramework
{
    private static final Logger log = Logger.get(TestV2ControlPlaneQueries.class);
    private static final int TPCDS_ATTEMPTS = 10;
    // Statements that divide by a sum or count that is zero in the tiny schema, so both schedulers fail them
    private static final Set<String> FAILING = ImmutableSet.of("tpcds/q12", "tpcds/q90");
    // Statements with a fragment V2 does not run, so the control plane declines the whole query
    private static final Set<String> DECLINED = ImmutableSet.of("tpcds/q23a", "tpcds/q23b", "tpcds/q39a", "tpcds/q39b", "tpcds/q75");

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema("tiny")
                .build();
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(2)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                // The control plane does not admit fragments with several consumers
                .addExtraProperty("optimizer.share-common-fragments", "false")
                .build();
        try {
            queryRunner.installPlugin(new TpchPlugin());
            // the control plane does not place tasks by connector partitioning yet. With doubles, q15
            // compares two sums added in different orders for equality, and either engine may lose its row.
            queryRunner.createCatalog("tpch", "tpch", ImmutableMap.of(
                    "tpch.splits-per-node", "4",
                    "tpch.partitioning-enabled", "false",
                    "tpch.double-type-mapping", "DECIMAL"));
            queryRunner.installPlugin(new TpcdsPlugin());
            queryRunner.createCatalog("tpcds", "tpcds", ImmutableMap.of("tpcds.splits-per-node", "4"));
            return queryRunner;
        }
        catch (Exception e) {
            queryRunner.close();
            throw e;
        }
    }

    @ParameterizedTest
    @MethodSource("statements")
    @Timeout(60)
    public void testQuery(String name)
    {
        String sql = sql(name);
        V2ControlPlane controlPlane = getDistributedQueryRunner().getCoordinator().getInstance(Key.get(V2ControlPlane.class));
        Session session = Session.builder(getSession())
                .setSystemProperty(V2_CONTROL_PLANE_ENABLED, "true")
                .build();
        if (DECLINED.contains(name)) {
            Session strict = Session.builder(session)
                    .setSystemProperty(V2_CONTROL_PLANE_STRICT, "true")
                    .build();
            assertThatThrownBy(() -> computeActual(strict, sql)).hasMessageStartingWith("V2 control plane rejected the query: ");
            return;
        }
        if (FAILING.contains(name)) {
            assertThatThrownBy(() -> withGeneratorRetry(() -> computeActual(sql))).hasMessage("Division by zero");
            long before = controlPlane.getAdmitted().getTotalCount();
            assertThatThrownBy(() -> withGeneratorRetry(() -> computeActual(session, sql))).hasMessage("Division by zero");
            assertAdmitted(name, controlPlane, before);
            return;
        }
        MaterializedResult expected = withGeneratorRetry(() -> computeActual(sql));
        long before = controlPlane.getAdmitted().getTotalCount();
        MaterializedResult actual = withGeneratorRetry(() -> computeActual(session, sql));
        assertAdmitted(name, controlPlane, before);

        List<MaterializedRow> actualRows = actual.getMaterializedRows();
        List<MaterializedRow> expectedRows = expected.getMaterializedRows();
        assertThat(actualRows).describedAs("%s: row count", name).hasSameSizeAs(expectedRows);
        assertThat(ResultRows.unmatched(actualRows, expectedRows))
                .describedAs("%s: rows of the control plane that the default scheduler did not return", name)
                .isEmpty();
    }

    private static void assertAdmitted(String name, V2ControlPlane controlPlane, long admittedBefore)
    {
        // queries run one at a time, so an admission counted here is of this query
        assertThat(controlPlane.getAdmitted().getTotalCount())
                .describedAs("%s: admitted by the control plane", name)
                .isGreaterThan(admittedBefore);
    }

    @AfterAll
    public void verifyCleanup()
    {
        // every controlled task ended, and its worker forgot it once the coordinator read its final information
        assertEventually(() -> {
            for (TestingTrinoServer server : getDistributedQueryRunner().getServers()) {
                assertThat(((V2WorkerTaskHost) server.getInstance(Key.get(ControlledTaskHost.class))).hostedTasks()).isEmpty();
                assertThat(server.getTaskManager().getAllTaskInfo())
                        .allSatisfy(task -> assertThat(task.taskStatus().state().isDone()).isTrue());
            }
        });
    }

    public static List<String> statements()
    {
        Stream<String> tpch = IntStream.rangeClosed(1, 22)
                .mapToObj(query -> "tpch/q%02d".formatted(query));
        Stream<String> tpcds = IntStream.range(1, 100)
                .boxed()
                .flatMap(query -> switch (query) {
                    case 14, 23, 24, 39 -> Stream.of("tpcds/q%02da".formatted(query), "tpcds/q%02db".formatted(query));
                    default -> Stream.of("tpcds/q%02d".formatted(query));
                });
        return Stream.concat(tpch, tpcds).collect(toImmutableList());
    }

    /**
     * The TPC-DS generator formats its values with a decimal format that has a race, which fails a scan, or
     * hands the connector a value with blank digits that it cannot parse.
     */
    private static <T> T withGeneratorRetry(Supplier<T> query)
    {
        for (int attempt = 1; ; attempt++) {
            try {
                return query.get();
            }
            catch (RuntimeException e) {
                String failure = getStackTraceAsString(e);
                boolean generatorRace = failure.contains("\"java.text.DecimalFormatSymbols.getLocale()\" is null") ||
                        failure.contains("at io.trino.plugin.tpcds.TpcdsRecordSet$TpcdsRecordCursor.getLong(");
                if (attempt == TPCDS_ATTEMPTS || !generatorRace) {
                    throw e;
                }
                log.info("Query hit the TPC-DS generator race on attempt %s", attempt);
            }
        }
    }

    private static String sql(String name)
    {
        List<String> parts = Splitter.on('/').splitToList(name);
        return read("/sql/trino/%s/%s.sql".formatted(parts.get(0), parts.get(1)), ImmutableMap.of(
                "database", parts.get(0),
                "schema", "tiny",
                "prefix", "",
                "scale", "0.01"));
    }

    private static String read(String resource, Map<String, String> variables)
    {
        try {
            String sql = Resources.toString(Resources.getResource(TestV2ControlPlaneQueries.class, resource), UTF_8);
            for (Map.Entry<String, String> variable : variables.entrySet()) {
                sql = sql.replace("${%s}".formatted(variable.getKey()), variable.getValue());
            }
            return sql.strip().replaceAll(";$", "");
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
