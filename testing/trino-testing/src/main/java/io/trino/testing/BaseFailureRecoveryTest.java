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
package io.trino.testing;

import com.google.common.base.Joiner;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.graph.Traverser;
import com.google.inject.Module;
import com.google.inject.Scopes;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.client.StageStats;
import io.trino.client.StatementStats;
import io.trino.execution.FailureInjector;
import io.trino.execution.FailureInjector.InjectedFailureType;
import io.trino.execution.TestingFailureInjectionConfig;
import io.trino.execution.TestingFailureInjector;
import io.trino.operator.RetryPolicy;
import io.trino.spi.ErrorType;
import io.trino.spi.QueryId;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.tpch.TpchTable;
import org.assertj.core.api.AbstractThrowableAssert;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static com.google.common.base.Functions.identity;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Streams.stream;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.trino.execution.FailureInjector.FAILURE_INJECTION_MESSAGE;
import static io.trino.execution.FailureInjector.InjectedFailureType.TASK_FAILURE;
import static io.trino.execution.FailureInjector.InjectedFailureType.TASK_GET_RESULTS_REQUEST_FAILURE;
import static io.trino.execution.FailureInjector.InjectedFailureType.TASK_GET_RESULTS_REQUEST_TIMEOUT;
import static io.trino.execution.FailureInjector.InjectedFailureType.TASK_MANAGEMENT_REQUEST_FAILURE;
import static io.trino.execution.FailureInjector.InjectedFailureType.TASK_MANAGEMENT_REQUEST_TIMEOUT;
import static io.trino.plugin.base.TemporaryTables.temporaryTableNamePrefix;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tpch.TpchTable.CUSTOMER;
import static io.trino.tpch.TpchTable.NATION;
import static io.trino.tpch.TpchTable.ORDERS;
import static io.trino.tpch.TpchTable.SUPPLIER;
import static java.lang.Integer.parseInt;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.joining;
import static java.util.stream.Collectors.toMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.data.Percentage.withPercentage;

public abstract class BaseFailureRecoveryTest
        extends AbstractTestQueryFramework
{
    private static final Duration MAX_ERROR_DURATION = new Duration(5, SECONDS);
    private static final Duration REQUEST_TIMEOUT = new Duration(5, SECONDS);

    private final RetryPolicy retryPolicy;
    private ExecutorService timeoutCheckExecutor;

    protected BaseFailureRecoveryTest(RetryPolicy retryPolicy)
    {
        this.retryPolicy = requireNonNull(retryPolicy, "retryPolicy is null");
    }

    protected RetryPolicy getRetryPolicy()
    {
        return retryPolicy;
    }

    protected int getTimeoutCheckParallelism()
    {
        return 12;
    }

    @Override
    protected final QueryRunner createQueryRunner()
            throws Exception
    {
        int timeoutCheckParallelism = getTimeoutCheckParallelism();
        if (timeoutCheckParallelism > 1) {
            timeoutCheckExecutor = Executors.newFixedThreadPool(timeoutCheckParallelism, daemonThreadsNamed("failure-recovery-timeout-%s"));
            closeAfterClass(() -> timeoutCheckExecutor.shutdownNow());
        }
        return createQueryRunner(
                ImmutableList.of(NATION, ORDERS, CUSTOMER, SUPPLIER),
                ImmutableMap.<String, String>builder()
                        .put("query.remote-task.max-error-duration", MAX_ERROR_DURATION.toString())
                        .put("exchange.max-error-duration", MAX_ERROR_DURATION.toString())
                        .put("retry-policy", retryPolicy.toString())
                        .put("retry-initial-delay", "0s")
                        .put("query-retry-attempts", "1")
                        .put("failure-injection.request-timeout", new Duration(REQUEST_TIMEOUT.toMillis() * 2, MILLISECONDS).toString())
                        // making http timeouts shorter so tests which simulate communication timeouts finish in reasonable amount of time
                        .put("exchange.http-client.idle-timeout", REQUEST_TIMEOUT.toString())
                        // exercise HTTP transport so TaskResource GET_RESULTS failure injection runs on local tasks too
                        .put("exchange.local-bypass-enabled", "false")
                        .put("fault-tolerant-execution-max-partition-count", "5")
                        // to trigger spilling
                        .put("exchange.deduplication-buffer-size", "1kB")
                        .put("fault-tolerant-execution-task-memory", "1GB")
                        // test task compression aggressively
                        .put("fault-tolerant-execution-task-descriptor-storage-high-water-mark", "1kB")
                        .put("fault-tolerant-execution-task-descriptor-storage-low-water-mark", "200B")
                        .buildOrThrow(),
                ImmutableMap.of(
                        // making http timeouts shorter so tests which simulate communication timeouts finish in reasonable amount of time
                        "scheduler.http-client.idle-timeout", REQUEST_TIMEOUT.toString()),
                binder -> {
                    configBinder(binder).bindConfig(TestingFailureInjectionConfig.class);
                    newOptionalBinder(binder, FailureInjector.class).setBinding().to(TestingFailureInjector.class).in(Scopes.SINGLETON);
                });
    }

    protected abstract QueryRunner createQueryRunner(
            List<TpchTable<?>> requiredTpchTables,
            Map<String, String> configProperties,
            Map<String, String> coordinatorProperties,
            Module failureInjectionModule)
            throws Exception;

    protected abstract boolean areWriteRetriesSupported();

    protected void testSelect(String query)
    {
        testSelect(query, Optional.empty());
    }

    protected void testSelect(String query, Optional<Session> session)
    {
        testSelect(query, session, _ -> {});
    }

    protected void testSelect(String query, Optional<Session> session, Consumer<QueryId> queryAssertion)
    {
        Supplier<ExecutionResult> expectedForSession = memoizeExpected(query, session);
        Supplier<ExecutionResult> expectedForDefaultSession = session.isEmpty()
                ? expectedForSession
                : memoizeExpected(query, Optional.empty());

        assertThatQuery(query)
                .withSession(session)
                .withExpectedResult(expectedForSession)
                .experiencing(TASK_MANAGEMENT_REQUEST_FAILURE)
                .at(leafStage())
                .failsWithoutRetries(failure -> failure.hasMessageFindingMatch("Error 500 Internal Server Error|Error closing remote buffer, expected 204 got 500"))
                .finishesSuccessfully(queryAssertion);

        assertThatQuery(query)
                .withSession(session)
                .withExpectedResult(expectedForSession)
                .experiencing(TASK_FAILURE, Optional.of(ErrorType.INTERNAL_ERROR))
                .at(leafStage())
                .failsWithoutRetries(failure -> failure.hasMessageContaining(FAILURE_INJECTION_MESSAGE))
                .finishesSuccessfully(queryAssertion);

        assertThatQuery(query)
                .withSession(session)
                .withExpectedResult(expectedForSession)
                .experiencing(TASK_FAILURE, Optional.of(ErrorType.EXTERNAL))
                .at(distributedStage())
                .failsWithoutRetries(failure -> failure.hasMessageContaining(FAILURE_INJECTION_MESSAGE))
                .finishesSuccessfully(queryAssertion);

        if (getRetryPolicy() == RetryPolicy.QUERY) {
            assertThatQuery(query)
                    .withSession(session)
                    .withExpectedResult(expectedForSession)
                    .experiencing(TASK_GET_RESULTS_REQUEST_FAILURE)
                    .at(boundaryDistributedStage())
                    .failsWithoutRetries(failure -> failure.hasMessageFindingMatch("Error 500 Internal Server Error|Error closing remote buffer, expected 204 got 500"))
                    .finishesSuccessfully(queryAssertion);
        }

        // Prime expected result before running timeout checks concurrently
        ExecutionResult expectedDefaultResult = expectedForDefaultSession.get();
        ImmutableList.Builder<Runnable> timeoutChecks = ImmutableList.builder();
        timeoutChecks.add(() -> assertThatQuery(query)
                .withExpectedResult(() -> expectedDefaultResult)
                .experiencing(TASK_MANAGEMENT_REQUEST_TIMEOUT)
                .at(distributedStage())
                .failsWithoutRetries(failure -> failure.hasMessageContaining("Encountered too many errors talking to a worker node")));
        timeoutChecks.add(() -> assertThatQuery(query)
                .withExpectedResult(() -> expectedDefaultResult)
                .experiencing(TASK_MANAGEMENT_REQUEST_TIMEOUT)
                .at(distributedStage())
                .finishesSuccessfully());

        if (getRetryPolicy() == RetryPolicy.QUERY) {
            timeoutChecks.add(() -> assertThatQuery(query)
                    .withExpectedResult(() -> expectedDefaultResult)
                    .experiencing(TASK_GET_RESULTS_REQUEST_TIMEOUT)
                    // using boundary stage so we observe task failures
                    .at(boundaryDistributedStage())
                    .failsWithoutRetries(failure -> failure.hasMessageFindingMatch("Encountered too many errors talking to a worker node|Error closing remote buffer")));
            timeoutChecks.add(() -> assertThatQuery(query)
                    .withExpectedResult(() -> expectedDefaultResult)
                    .experiencing(TASK_GET_RESULTS_REQUEST_TIMEOUT)
                    // using boundary stage so we observe task failures
                    .at(boundaryDistributedStage())
                    .finishesSuccessfully());
        }
        runConcurrently(timeoutChecks.build());
    }

    @Test
    protected void testCreateTable()
    {
        testTableModification(
                Optional.empty(),
                "CREATE TABLE <table> AS SELECT * FROM orders",
                Optional.of("DROP TABLE <table>"));
    }

    @Test
    protected void testInsert()
    {
        testTableModification(
                Optional.of("CREATE TABLE <table> AS SELECT * FROM orders WITH NO DATA"),
                "INSERT INTO <table> SELECT * FROM orders",
                Optional.of("DROP TABLE <table>"));
    }

    @Test
    protected void testDelete()
    {
        testTableModification(
                Optional.of("CREATE TABLE <table> AS SELECT * FROM orders"),
                "DELETE FROM <table> WHERE orderkey = 1",
                Optional.of("DROP TABLE <table>"));
    }

    @Test
    protected void testDeleteWithSubquery()
    {
        testNonSelect(
                Optional.empty(),
                Optional.of("CREATE TABLE <table> AS SELECT * FROM orders"),
                "DELETE FROM <table> WHERE custkey IN (SELECT custkey FROM customer WHERE nationkey = 1)",
                Optional.of("DROP TABLE <table>"),
                true,
                Optional.of("orderkey"));
    }

    @Test
    protected void testUpdate()
    {
        testTableModification(
                Optional.of("CREATE TABLE <table> AS SELECT * FROM orders"),
                "UPDATE <table> SET shippriority = 101 WHERE custkey = 1",
                Optional.of("DROP TABLE <table>"));
    }

    @Test
    protected void testUpdateWithSubquery()
    {
        testNonSelect(
                Optional.empty(),
                Optional.of("CREATE TABLE <table> AS SELECT * FROM orders"),
                "UPDATE <table> SET shippriority = 101 WHERE custkey = (SELECT min(custkey) FROM customer)",
                Optional.of("DROP TABLE <table>"),
                true,
                Optional.of("orderkey"));
    }

    @Test
    protected void testAnalyzeTable()
    {
        testNonSelect(
                Optional.empty(),
                Optional.of("CREATE TABLE <table> AS SELECT * FROM orders"),
                "ANALYZE <table>",
                Optional.of("DROP TABLE <table>"),
                false);
    }

    @Test
    protected void testMerge()
    {
        testNonSelect(
                Optional.empty(),
                Optional.of("CREATE TABLE <table> AS SELECT * FROM orders"),
                """
                MERGE INTO <table> t
                USING (SELECT orderkey, 'X' clerk FROM <table>) s
                ON t.orderkey = s.orderkey
                WHEN MATCHED AND s.orderkey > 1000
                    THEN UPDATE SET clerk = t.clerk || s.clerk
                WHEN MATCHED AND s.orderkey <= 1000
                    THEN DELETE
                """,
                Optional.of("DROP TABLE <table>"),
                true,
                Optional.of("orderkey"));
    }

    @Test
    protected void testRefreshMaterializedView()
    {
        testTableModification(
                Optional.of("CREATE MATERIALIZED VIEW <table> AS SELECT * FROM orders"),
                "REFRESH MATERIALIZED VIEW <table>",
                Optional.of("DROP MATERIALIZED VIEW <table>"));
    }

    @Test
    protected void testExplainAnalyze()
    {
        testSelect("EXPLAIN ANALYZE SELECT orderStatus, count(*) FROM orders GROUP BY orderStatus");
        // distributed sort runs only with query-level retries, so this checks that its merging
        // exchange does not end up on the coordinator boundary. The failure-free reference run
        // always uses retry_policy NONE, so under task-level retries the two runs plan different
        // stage trees and the stage id picked for failure injection is not found
        if (getRetryPolicy() == RetryPolicy.QUERY) {
            testSelect("EXPLAIN ANALYZE SELECT orderkey FROM orders ORDER BY orderkey");
        }
    }

    @Test
    protected void testExplainAnalyzeInsert()
    {
        testTableModification(
                Optional.of("CREATE TABLE <table> AS SELECT * FROM orders WITH NO DATA"),
                "EXPLAIN ANALYZE INSERT INTO <table> SELECT * FROM orders",
                Optional.of("DROP TABLE <table>"));
    }

    @Test
    protected void testOrderBy()
    {
        String query = "SELECT * FROM orders ORDER BY orderkey";
        if (getRetryPolicy() == RetryPolicy.QUERY) {
            testSelect(query);
        }

        // Under task-level retries the stage tree below the root differs from the retry_policy NONE reference run
        assertThatQuery(query)
                .experiencing(TASK_FAILURE, Optional.of(ErrorType.INTERNAL_ERROR))
                .at(rootStage())
                .failsWithoutRetries(failure -> failure.hasMessageContaining(FAILURE_INJECTION_MESSAGE))
                .finishesSuccessfullyInOrder();

        assertThatQuery(query)
                .experiencing(TASK_FAILURE, Optional.of(ErrorType.EXTERNAL))
                .at(rootStage())
                .failsWithoutRetries(failure -> failure.hasMessageContaining(FAILURE_INJECTION_MESSAGE))
                .finishesSuccessfullyInOrder();
    }

    @Test
    protected void testRequestTimeouts()
    {
        if (areWriteRetriesSupported()) {
            String query = "INSERT INTO <table> SELECT * FROM orders";
            Optional<String> setupQuery = Optional.of("CREATE TABLE <table> AS SELECT * FROM orders WITH NO DATA");
            Optional<String> cleanupQuery = Optional.of("DROP TABLE <table>");
            ExecutionResult expectedResult = memoizeExpected(query, Optional.empty(), setupQuery, cleanupQuery, Optional.empty()).get();
            runConcurrently(ImmutableList.of(
                    () -> assertThatQuery(query)
                            .withSetupQuery(setupQuery)
                            .withCleanupQuery(cleanupQuery)
                            .withExpectedResult(() -> expectedResult)
                            .experiencing(TASK_GET_RESULTS_REQUEST_TIMEOUT)
                            .at(leafStage())
                            .failsWithoutRetries(failure -> failure.hasMessageFindingMatch("Encountered too many errors talking to a worker node|Error closing remote buffer")),
                    () -> assertThatQuery(query)
                            .withSetupQuery(setupQuery)
                            .withCleanupQuery(cleanupQuery)
                            .withExpectedResult(() -> expectedResult)
                            .experiencing(TASK_GET_RESULTS_REQUEST_TIMEOUT)
                            .at(leafStage())
                            // get results timeout for leaf stage will not result in accounted task failure if failure recovery is enabled
                            .finishesSuccessfullyWithoutTaskFailures()));
        }
    }

    protected void testTableModification(Optional<String> setupQuery, String query, Optional<String> cleanupQuery)
    {
        testTableModification(Optional.empty(), setupQuery, query, cleanupQuery);
    }

    protected void testTableModification(Optional<Session> session, Optional<String> setupQuery, String query, Optional<String> cleanupQuery)
    {
        testNonSelect(session, setupQuery, query, cleanupQuery, true);
    }

    protected void testNonSelect(Optional<Session> session, Optional<String> setupQuery, String query, Optional<String> cleanupQuery, boolean writesData)
    {
        testNonSelect(session, setupQuery, query, cleanupQuery, writesData, Optional.empty());
    }

    protected void testNonSelect(Optional<Session> session, Optional<String> setupQuery, String query, Optional<String> cleanupQuery, boolean writesData, Optional<String> primaryKey)
    {
        if (writesData && !areWriteRetriesSupported()) {
            // if retries are not supported assert on that and skip actual failures simulation
            assertThatQuery(query)
                    .withSession(session)
                    .withSetupQuery(setupQuery)
                    .withCleanupQuery(cleanupQuery)
                    .withPrimaryKey(primaryKey)
                    .failsDespiteRetries(failure -> failure.hasMessageMatching("This connector does not support query retries"))
                    .cleansUpTemporaryTables();
            return;
        }

        Supplier<ExecutionResult> expectedForSession = memoizeExpected(query, session, setupQuery, cleanupQuery, primaryKey);
        Supplier<ExecutionResult> expectedForDefaultSession = session.isEmpty()
                ? expectedForSession
                : memoizeExpected(query, Optional.empty(), setupQuery, cleanupQuery, primaryKey);

        if (retryPolicy == RetryPolicy.TASK) {
            assertThatQuery(query)
                    .withSession(session)
                    .withSetupQuery(setupQuery)
                    .withCleanupQuery(cleanupQuery)
                    .withPrimaryKey(primaryKey)
                    .withExpectedResult(expectedForSession)
                    .experiencing(TASK_FAILURE, Optional.of(ErrorType.INTERNAL_ERROR))
                    .at(boundaryCoordinatorStage())
                    .finishesSuccessfully()
                    .cleansUpTemporaryTables();
        }
        else {
            assertThatQuery(query)
                    .withSession(session)
                    .withSetupQuery(setupQuery)
                    .withCleanupQuery(cleanupQuery)
                    .withPrimaryKey(primaryKey)
                    .withExpectedResult(expectedForSession)
                    .experiencing(TASK_FAILURE, Optional.of(ErrorType.INTERNAL_ERROR))
                    .at(boundaryCoordinatorStage())
                    .failsAlways(failure -> failure.hasMessageContaining(FAILURE_INJECTION_MESSAGE))
                    .cleansUpTemporaryTables();
        }

        if (retryPolicy == RetryPolicy.TASK) {
            assertThatQuery(query)
                    .withSession(session)
                    .withSetupQuery(setupQuery)
                    .withCleanupQuery(cleanupQuery)
                    .withPrimaryKey(primaryKey)
                    .withExpectedResult(expectedForSession)
                    .experiencing(TASK_FAILURE, Optional.of(ErrorType.INTERNAL_ERROR))
                    .at(rootStage())
                    .finishesSuccessfully()
                    .cleansUpTemporaryTables();
        }
        else {
            assertThatQuery(query)
                    .withSession(session)
                    .withSetupQuery(setupQuery)
                    .withCleanupQuery(cleanupQuery)
                    .withPrimaryKey(primaryKey)
                    .withExpectedResult(expectedForSession)
                    .experiencing(TASK_FAILURE, Optional.of(ErrorType.INTERNAL_ERROR))
                    .at(rootStage())
                    .failsAlways(failure -> failure.hasMessageContaining(FAILURE_INJECTION_MESSAGE))
                    .cleansUpTemporaryTables();
        }

        assertThatQuery(query)
                .withSession(session)
                .withSetupQuery(setupQuery)
                .withCleanupQuery(cleanupQuery)
                .withPrimaryKey(primaryKey)
                .withExpectedResult(expectedForSession)
                .experiencing(TASK_FAILURE, Optional.of(ErrorType.INTERNAL_ERROR))
                .at(boundaryDistributedStage())
                .failsWithoutRetries(failure -> failure.hasMessageContaining(FAILURE_INJECTION_MESSAGE))
                .finishesSuccessfully()
                .cleansUpTemporaryTables();

        if (getRetryPolicy() == RetryPolicy.QUERY) {
            assertThatQuery(query)
                    .withSession(session)
                    .withSetupQuery(setupQuery)
                    .withCleanupQuery(cleanupQuery)
                    .withPrimaryKey(primaryKey)
                    .withExpectedResult(expectedForSession)
                    .experiencing(TASK_GET_RESULTS_REQUEST_FAILURE)
                    .at(boundaryDistributedStage())
                    .failsWithoutRetries(failure -> failure.hasMessageFindingMatch("Error 500 Internal Server Error|Error closing remote buffer, expected 204 got 500"))
                    .finishesSuccessfully()
                    .cleansUpTemporaryTables();
        }

        // Prime expected result before running timeout checks concurrently
        ExecutionResult expectedDefaultResult = expectedForDefaultSession.get();
        ImmutableList.Builder<Runnable> timeoutChecks = ImmutableList.builder();
        timeoutChecks.add(() -> assertThatQuery(query)
                .withSetupQuery(setupQuery)
                .withCleanupQuery(cleanupQuery)
                .withPrimaryKey(primaryKey)
                .withExpectedResult(() -> expectedDefaultResult)
                .experiencing(TASK_MANAGEMENT_REQUEST_TIMEOUT)
                .at(boundaryDistributedStage())
                .failsWithoutRetries(failure -> failure.hasMessageContaining("Encountered too many errors talking to a worker node"))
                .cleansUpTemporaryTables());
        timeoutChecks.add(() -> assertThatQuery(query)
                .withSetupQuery(setupQuery)
                .withCleanupQuery(cleanupQuery)
                .withPrimaryKey(primaryKey)
                .withExpectedResult(() -> expectedDefaultResult)
                .experiencing(TASK_MANAGEMENT_REQUEST_TIMEOUT)
                .at(boundaryDistributedStage())
                .finishesSuccessfully()
                .cleansUpTemporaryTables());

        if (getRetryPolicy() == RetryPolicy.QUERY) {
            timeoutChecks.add(() -> assertThatQuery(query)
                    .withSetupQuery(setupQuery)
                    .withCleanupQuery(cleanupQuery)
                    .withPrimaryKey(primaryKey)
                    .withExpectedResult(() -> expectedDefaultResult)
                    .experiencing(TASK_GET_RESULTS_REQUEST_TIMEOUT)
                    .at(boundaryDistributedStage())
                    .failsWithoutRetries(failure -> failure.hasMessageFindingMatch("Encountered too many errors talking to a worker node|Error closing remote buffer"))
                    .cleansUpTemporaryTables());
            timeoutChecks.add(() -> assertThatQuery(query)
                    .withSetupQuery(setupQuery)
                    .withCleanupQuery(cleanupQuery)
                    .withPrimaryKey(primaryKey)
                    .withExpectedResult(() -> expectedDefaultResult)
                    .experiencing(TASK_GET_RESULTS_REQUEST_TIMEOUT)
                    .at(boundaryDistributedStage())
                    .finishesSuccessfully()
                    .cleansUpTemporaryTables());
        }
        runConcurrently(timeoutChecks.build());
    }

    private void runConcurrently(List<Runnable> tasks)
    {
        if (timeoutCheckExecutor == null || tasks.size() <= 1) {
            tasks.forEach(Runnable::run);
            return;
        }
        List<CompletableFuture<Void>> futures = tasks.stream()
                .map(task -> CompletableFuture.runAsync(task, timeoutCheckExecutor))
                .collect(toImmutableList());
        Throwable firstFailure = null;
        for (CompletableFuture<Void> future : futures) {
            try {
                future.join();
            }
            catch (CompletionException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                if (firstFailure == null) {
                    firstFailure = cause;
                }
                else if (firstFailure != cause) {
                    firstFailure.addSuppressed(cause);
                }
            }
        }
        if (firstFailure != null) {
            throwIfUnchecked(firstFailure);
            throw new RuntimeException(firstFailure);
        }
    }

    private Supplier<ExecutionResult> memoizeExpected(String query, Optional<Session> session)
    {
        return Suppliers.memoize(() -> assertThatQuery(query).withSession(session).executeExpectedDirect());
    }

    private Supplier<ExecutionResult> memoizeExpected(
            String query,
            Optional<Session> session,
            Optional<String> setupQuery,
            Optional<String> cleanupQuery,
            Optional<String> primaryKey)
    {
        return Suppliers.memoize(() -> {
            FailureRecoveryAssert recoveryAssert = assertThatQuery(query)
                    .withSession(session)
                    .withSetupQuery(setupQuery)
                    .withCleanupQuery(cleanupQuery)
                    .withPrimaryKey(primaryKey);
            ExecutionResult result = recoveryAssert.executeExpectedDirect();
            recoveryAssert.cleansUpTemporaryTables();
            return result;
        });
    }

    protected FailureRecoveryAssert assertThatQuery(String query)
    {
        return new FailureRecoveryAssert(query);
    }

    // Provided as a protected method here in case this is not a one-sized-fits-all solution
    protected void checkTemporaryTables(Set<String> queryIds)
    {
        if (!checkNoRemainingTmpTables()) {
            return;
        }

        assertEventually(
                new Duration(30, SECONDS),
                new Duration(1, SECONDS),
                () -> {
                    // queryId -> temporary table names
                    Map<String, Set<String>> remainingTemporaryTables = new HashMap<>();
                    // queryId -> assertion messages
                    Map<String, Set<String>> assertionErrorMessages = new HashMap<>();
                    for (String queryId : queryIds) {
                        String temporaryTablePrefix = temporaryTableNamePrefix(queryId);
                        MaterializedResult temporaryTablesResult = getQueryRunner()
                                .execute("SHOW TABLES LIKE '%s%%' ESCAPE '\\'".formatted(temporaryTablePrefix.replace("_", "\\_")));
                        // Unfortunately, information_schema is not strictly consistent with recently dropped tables,
                        // and for some connectors, it can return tables that have been recently dropped. Therefore,
                        // we can't rely simply on SHOW TABLES LIKE returning no results - we have to try to query the table
                        for (MaterializedRow temporaryTableRow : temporaryTablesResult.getMaterializedRows()) {
                            String temporaryTableName = (String) temporaryTableRow.getField(0);
                            try {
                                assertThatThrownBy(() -> getQueryRunner().execute("SELECT 1 FROM %s WHERE 1 = 0".formatted(temporaryTableName)))
                                        .hasMessageContaining(".%s' does not exist", temporaryTableName);
                            }
                            catch (AssertionError e) {
                                remainingTemporaryTables.computeIfAbsent(queryId, _ -> new HashSet<>()).add(temporaryTableName);
                                assertionErrorMessages.computeIfAbsent(queryId, _ -> new HashSet<>()).add(e.getMessage());
                            }
                        }
                    }

                    assertThat(remainingTemporaryTables.isEmpty())
                            .as("There should be no remaining tmp_trino tables that are queryable. They are:\n%s",
                                    remainingTemporaryTables.entrySet().stream()
                                            .map(entry -> "\tFor queryId [%s] (prefix [%s]) remaining tables: [%s]\n\t\tWith errors: [%s]".formatted(
                                                    entry.getKey(),
                                                    temporaryTableNamePrefix(entry.getKey()),
                                                    Joiner.on(",").join(entry.getValue()),
                                                    Joiner.on("],\n[").join(assertionErrorMessages.get(entry.getKey())).replace("\n", "\n\t\t\t")))
                                            .collect(joining("\n")))
                            .isTrue();
                });
    }

    protected boolean checkNoRemainingTmpTables()
    {
        return true;
    }

    protected void addPrimaryKeyForMergeTarget(Session session, String tableName, String primaryKey) {}

    protected class FailureRecoveryAssert
    {
        private final String query;
        private Session session = getQueryRunner().getDefaultSession();
        private Optional<Function<MaterializedResult, Integer>> stageSelector = Optional.empty();
        private Optional<InjectedFailureType> failureType = Optional.empty();
        private Optional<ErrorType> errorType = Optional.empty();
        private Optional<String> setup = Optional.empty();
        private Optional<String> cleanup = Optional.empty();
        private Set<String> queryIds = new HashSet<>();
        private Optional<String> primaryKey = Optional.empty();
        private Supplier<ExecutionResult> expectedResultSupplier;

        public FailureRecoveryAssert(String query)
        {
            this.query = requireNonNull(query, "query is null");
        }

        public FailureRecoveryAssert withSession(Optional<Session> session)
        {
            requireNonNull(session, "session is null");
            session.ifPresent(value -> this.session = value);
            return this;
        }

        public FailureRecoveryAssert withSetupQuery(Optional<String> query)
        {
            setup = requireNonNull(query, "query is null");
            return this;
        }

        public FailureRecoveryAssert withCleanupQuery(Optional<String> query)
        {
            cleanup = requireNonNull(query, "query is null");
            return this;
        }

        public FailureRecoveryAssert withPrimaryKey(Optional<String> primaryKey)
        {
            this.primaryKey = requireNonNull(primaryKey, "primaryKey is null");
            return this;
        }

        public FailureRecoveryAssert experiencing(InjectedFailureType failureType)
        {
            return experiencing(failureType, Optional.empty());
        }

        public FailureRecoveryAssert experiencing(InjectedFailureType failureType, Optional<ErrorType> errorType)
        {
            this.failureType = Optional.of(requireNonNull(failureType, "failureType is null"));
            this.errorType = requireNonNull(errorType, "errorType is null");
            if (failureType == TASK_FAILURE) {
                checkArgument(errorType.isPresent(), "error type must be present when injection type is task failure");
            }
            else {
                checkArgument(errorType.isEmpty(), "error type must not be present when injection type is not task failure");
            }
            return this;
        }

        public FailureRecoveryAssert at(Function<MaterializedResult, Integer> stageSelector)
        {
            this.stageSelector = Optional.of(requireNonNull(stageSelector, "stageSelector is null"));
            return this;
        }

        private FailureRecoveryAssert withExpectedResult(Supplier<ExecutionResult> expectedResultSupplier)
        {
            this.expectedResultSupplier = requireNonNull(expectedResultSupplier, "expectedResultSupplier is null");
            return this;
        }

        private ExecutionResult executeExpectedDirect()
        {
            return execute(noRetries(session), query, Optional.empty());
        }

        private ExecutionResult executeExpected()
        {
            if (expectedResultSupplier == null) {
                expectedResultSupplier = Suppliers.memoize(this::executeExpectedDirect);
            }
            return expectedResultSupplier.get();
        }

        private ExecutionResult executeActual(OptionalInt failureStageId)
        {
            return executeActual(session, failureStageId);
        }

        private ExecutionResult executeActualNoRetries(OptionalInt failureStageId)
        {
            return executeActual(noRetries(session), failureStageId);
        }

        private ExecutionResult executeActual(Session session, OptionalInt failureStageId)
        {
            String token = UUID.randomUUID().toString();
            if (failureType.isPresent()) {
                getQueryRunner().injectTaskFailure(
                        token,
                        failureStageId.orElseThrow(() -> new IllegalArgumentException("failure stageId not provided")),
                        0,
                        0,
                        failureType.get(),
                        errorType);

                return execute(session, query, Optional.of(token));
            }
            // no failure injected
            return execute(session, query, Optional.of(token));
        }

        private ExecutionResult execute(Session session, String query, Optional<String> traceToken)
        {
            String tableName = "table_" + randomNameSuffix();
            setup.ifPresent(sql -> getQueryRunner().execute(noRetries(session), resolveTableName(sql, tableName)));

            primaryKey.ifPresent(key -> addPrimaryKeyForMergeTarget(session, tableName, key));

            MaterializedResultWithPlan resultWithPlan = null;
            RuntimeException failure = null;
            String queryId = null;
            try {
                resultWithPlan = getDistributedQueryRunner().executeWithPlan(withTraceToken(session, traceToken), resolveTableName(query, tableName));
                queryId = resultWithPlan.queryId().id();
            }
            catch (RuntimeException e) {
                failure = e;
                if (e instanceof QueryFailedException queryFailedException) {
                    queryId = queryFailedException.getQueryId().id();
                }
            }

            if (queryId != null) {
                queryIds.add(queryId);
            }

            MaterializedResult result = resultWithPlan == null ? null : resultWithPlan.result();
            Optional<MaterializedResult> updatedTableContent = Optional.empty();
            if (result != null && result.getUpdateCount().isPresent()) {
                updatedTableContent = Optional.of(getQueryRunner().execute(noRetries(session), "SELECT * FROM " + tableName));
            }

            Optional<MaterializedResult> updatedTableStatistics = Optional.empty();
            if (result != null && result.getUpdateType().isPresent() && result.getUpdateType().get().equals("ANALYZE")) {
                updatedTableStatistics = Optional.of(getQueryRunner().execute(noRetries(session), "SHOW STATS FOR " + tableName));
            }

            try {
                cleanup.ifPresent(sql -> getQueryRunner().execute(noRetries(session), resolveTableName(sql, tableName)));
            }
            catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                }
                else if (failure != e) {
                    failure.addSuppressed(e);
                }
            }

            if (failure != null) {
                throw failure;
            }

            return new ExecutionResult(resultWithPlan, updatedTableContent, updatedTableStatistics);
        }

        public void isCoordinatorOnly()
        {
            verifyFailureTypeAndStageSelector();
            ExecutionResult result = executeExpected();
            StageStats rootStage = result.getQueryResult().getStatementStats().get().getRootStage();
            List<StageStats> subStages = rootStage.getSubStages();

            assertThat(rootStage.isCoordinatorOnly()).isTrue();
            assertThat(subStages).isEmpty();
        }

        public FailureRecoveryAssert cleansUpTemporaryTables()
        {
            checkTemporaryTables(queryIds);
            return this;
        }

        public FailureRecoveryAssert finishesSuccessfully()
        {
            return finishesSuccessfully(_ -> {});
        }

        public FailureRecoveryAssert finishesSuccessfullyWithoutTaskFailures()
        {
            return finishesSuccessfully(_ -> {}, false, false);
        }

        public FailureRecoveryAssert finishesSuccessfullyInOrder()
        {
            return finishesSuccessfully(_ -> {}, true, true);
        }

        private FailureRecoveryAssert finishesSuccessfully(Consumer<QueryId> queryAssertion)
        {
            return finishesSuccessfully(queryAssertion, true, false);
        }

        public FailureRecoveryAssert finishesSuccessfully(Consumer<QueryId> queryAssertion, boolean expectTaskFailures, boolean ordered)
        {
            verifyFailureTypeAndStageSelector();
            ExecutionResult expected = executeExpected();
            MaterializedResult expectedQueryResult = expected.getQueryResult();
            OptionalInt failureStageId = getFailureStageId(() -> expectedQueryResult);
            ExecutionResult actual = executeActual(failureStageId);
            int failedTasksCount = getStageStats(actual.getQueryResult(), failureStageId.orElseThrow()).getFailedTasks();
            if (expectTaskFailures) {
                assertThat(failedTasksCount).withFailMessage("expected some task failures").isGreaterThan(0);
            }
            else {
                assertThat(failedTasksCount).withFailMessage("expected no task failures; got %s", failedTasksCount).isEqualTo(0);
            }
            MaterializedResult actualQueryResult = actual.getQueryResult();

            boolean isAnalyze = expectedQueryResult.getUpdateType().isPresent() && expectedQueryResult.getUpdateType().get().equals("ANALYZE");
            boolean isUpdate = expectedQueryResult.getUpdateCount().isPresent();
            boolean isExplain = query.trim().toUpperCase(ENGLISH).startsWith("EXPLAIN");
            if (isAnalyze) {
                assertThat(actualQueryResult.getUpdateCount()).isEqualTo(expectedQueryResult.getUpdateCount());
                assertThat(expected.getUpdatedTableStatistics()).isPresent();
                assertThat(actual.getUpdatedTableStatistics()).isPresent();

                MaterializedResult expectedUpdatedTableStatisticsResult = expected.getUpdatedTableStatistics().get();
                MaterializedResult actualUpdatedTableStatisticsResult = actual.getUpdatedTableStatistics().get();
                assertThat(actualUpdatedTableStatisticsResult.getTypes())
                        .describedAs("Column types")
                        .isEqualTo(expectedUpdatedTableStatisticsResult.getTypes());
                assertThat(actualUpdatedTableStatisticsResult.getColumnNames())
                        .describedAs("Column names")
                        .isEqualTo(expectedUpdatedTableStatisticsResult.getColumnNames());
                Map<String, MaterializedRow> expectedUpdatedTableStatistics = expectedUpdatedTableStatisticsResult.getMaterializedRows().stream()
                        .collect(toMap(row -> (String) row.getField(0), identity()));
                Map<String, MaterializedRow> actualUpdatedTableStatistics = actualUpdatedTableStatisticsResult.getMaterializedRows().stream()
                        .collect(toMap(row -> (String) row.getField(0), identity()));
                assertThat(actualUpdatedTableStatistics.keySet())
                        .describedAs("Table columns")
                        .isEqualTo(expectedUpdatedTableStatistics.keySet());
                expectedUpdatedTableStatistics.forEach((key, expectedRow) -> {
                    MaterializedRow actualRow = actualUpdatedTableStatistics.get(key);
                    assertThat(actualRow.getFieldCount())
                            .describedAs("Unexpected layout of stats")
                            .isEqualTo(expectedRow.getFieldCount());
                    for (int statsColumnIndex = 0; statsColumnIndex < expectedRow.getFieldCount(); statsColumnIndex++) {
                        String statsColumnName = actualUpdatedTableStatisticsResult.getColumnNames().get(statsColumnIndex);
                        String testedFieldDescription = "Field %d '%s' in %s".formatted(statsColumnIndex, statsColumnName, actualRow);
                        Object expectedValue = expectedRow.getField(statsColumnIndex);
                        Object actualValue = actualRow.getField(statsColumnIndex);
                        if (expectedValue == null) {
                            assertThat(actualValue).as(testedFieldDescription)
                                    .isNull();
                        }
                        else {
                            switch (statsColumnName) {
                                case "data_size", "distinct_values_count" -> {
                                    assertThat((double) actualValue).as(testedFieldDescription)
                                            .isCloseTo((double) expectedValue, withPercentage(5));
                                }
                                default -> {
                                    assertThat(actualValue).as(testedFieldDescription)
                                            .isEqualTo(expectedValue);
                                }
                            }
                        }
                    }
                });
            }
            else if (isUpdate) {
                assertThat(actualQueryResult.getUpdateCount()).isEqualTo(expectedQueryResult.getUpdateCount());
                assertThat(expected.getUpdatedTableContent()).isPresent();
                assertThat(actual.getUpdatedTableContent()).isPresent();
                MaterializedResult expectedUpdatedTableContent = expected.getUpdatedTableContent().get();
                MaterializedResult actualUpdatedTableContent = actual.getUpdatedTableContent().get();
                assertEqualsIgnoreOrder(actualUpdatedTableContent, expectedUpdatedTableContent, "Rows for query [%s]".formatted(query));
            }
            else if (isExplain) {
                assertThat(actualQueryResult.getRowCount()).isEqualTo(expectedQueryResult.getRowCount());
            }
            else if (ordered) {
                assertThat(actualQueryResult.getMaterializedRows())
                        .as("Rows for query [%s]".formatted(query))
                        .isEqualTo(expectedQueryResult.getMaterializedRows());
            }
            else {
                assertEqualsIgnoreOrder(actualQueryResult, expectedQueryResult, "Rows for query [%s]".formatted(query));
            }

            queryAssertion.accept(actual.getQueryId());
            return this;
        }

        public FailureRecoveryAssert failsAlways(Consumer<AbstractThrowableAssert<?, ? extends Throwable>> failureAssertion)
        {
            failsWithoutRetries(failureAssertion);
            failsDespiteRetries(failureAssertion);
            return this;
        }

        public FailureRecoveryAssert failsWithoutRetries(Consumer<AbstractThrowableAssert<?, ? extends Throwable>> failureAssertion)
        {
            verifyFailureTypeAndStageSelector();
            OptionalInt failureStageId = getFailureStageId(() -> executeExpected().getQueryResult());
            failureAssertion.accept(assertThatThrownBy(() -> executeActualNoRetries(failureStageId)));
            return this;
        }

        public FailureRecoveryAssert failsDespiteRetries(Consumer<AbstractThrowableAssert<?, ? extends Throwable>> failureAssertion)
        {
            verifyFailureTypeAndStageSelector();
            OptionalInt failureStageId = getFailureStageId(() -> executeExpected().getQueryResult());
            failureAssertion.accept(assertThatThrownBy(() -> executeActual(failureStageId)));
            return this;
        }

        private void verifyFailureTypeAndStageSelector()
        {
            assertThat(failureType.isPresent() == stageSelector.isPresent()).withFailMessage("Either both or none of failureType and stageSelector must be set").isTrue();
        }

        private OptionalInt getFailureStageId(Supplier<MaterializedResult> expectedQueryResult)
        {
            if (stageSelector.isEmpty()) {
                return OptionalInt.empty();
            }
            // only compute MaterializedResult if needed
            return OptionalInt.of(stageSelector.get().apply(expectedQueryResult.get()));
        }

        private String resolveTableName(String query, String tableName)
        {
            return query.replaceAll("<table>", tableName);
        }

        private Session noRetries(Session session)
        {
            return Session.builder(session)
                    .setSystemProperty("retry_policy", "NONE")
                    .build();
        }

        private Session withTraceToken(Session session, Optional<String> traceToken)
        {
            return Session.builder(session)
                    .setTraceToken(traceToken)
                    .build();
        }
    }

    private static class ExecutionResult
    {
        private final MaterializedResult queryResult;
        private final QueryId queryId;
        private final Optional<MaterializedResult> updatedTableContent;
        private final Optional<MaterializedResult> updatedTableStatistics;

        private ExecutionResult(
                MaterializedResultWithPlan result,
                Optional<MaterializedResult> updatedTableContent,
                Optional<MaterializedResult> updatedTableStatistics)
        {
            this.queryResult = result.result();
            this.queryId = result.queryId();
            this.updatedTableContent = requireNonNull(updatedTableContent, "updatedTableContent is null");
            this.updatedTableStatistics = requireNonNull(updatedTableStatistics, "updatedTableStatistics is null");
        }

        public MaterializedResult getQueryResult()
        {
            return queryResult;
        }

        public QueryId getQueryId()
        {
            return queryId;
        }

        public Optional<MaterializedResult> getUpdatedTableContent()
        {
            return updatedTableContent;
        }

        public Optional<MaterializedResult> getUpdatedTableStatistics()
        {
            return updatedTableStatistics;
        }
    }

    protected static Function<MaterializedResult, Integer> rootStage()
    {
        return result -> parseInt(getRootStage(result).getStageId());
    }

    protected static Function<MaterializedResult, Integer> boundaryCoordinatorStage()
    {
        return result -> findStageId(result, stage -> stage.isCoordinatorOnly() && stage.getSubStages().stream().noneMatch(StageStats::isCoordinatorOnly));
    }

    protected static Function<MaterializedResult, Integer> boundaryDistributedStage()
    {
        return result -> {
            StageStats rootStage = getRootStage(result);
            if (!rootStage.isCoordinatorOnly()) {
                return parseInt(rootStage.getStageId());
            }

            StageStats boundaryCoordinatorStage = findStage(result, stage -> stage.isCoordinatorOnly() && stage.getSubStages().stream().noneMatch(StageStats::isCoordinatorOnly));
            StageStats boundaryDistributedStage = boundaryCoordinatorStage.getSubStages().get(ThreadLocalRandom.current().nextInt(boundaryCoordinatorStage.getSubStages().size()));
            return parseInt(boundaryDistributedStage.getStageId());
        };
    }

    protected static Function<MaterializedResult, Integer> intermediateDistributedStage()
    {
        return result -> findStageId(result, stage -> !stage.isCoordinatorOnly() && !stage.getSubStages().isEmpty());
    }

    protected static Function<MaterializedResult, Integer> distributedStage()
    {
        return result -> findStageId(result, stage -> !stage.isCoordinatorOnly());
    }

    protected static Function<MaterializedResult, Integer> leafStage()
    {
        return result -> findStageId(result, stage -> stage.getSubStages().isEmpty());
    }

    private static int findStageId(MaterializedResult result, Predicate<StageStats> predicate)
    {
        return parseInt(findStage(result, predicate).getStageId());
    }

    private static StageStats findStage(MaterializedResult result, Predicate<StageStats> predicate)
    {
        List<StageStats> stages = stream(Traverser.forTree(StageStats::getSubStages).breadthFirst(getRootStage(result)))
                .filter(predicate)
                .collect(toImmutableList());
        if (stages.isEmpty()) {
            throw new IllegalArgumentException("stage not found");
        }
        return stages.get(ThreadLocalRandom.current().nextInt(stages.size()));
    }

    private static StageStats getStageStats(MaterializedResult result, int stageId)
    {
        return stream(Traverser.forTree(StageStats::getSubStages).breadthFirst(getRootStage(result)))
                .filter(stageStats -> parseInt(stageStats.getStageId()) == stageId)
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("stage stats not found: " + stageId));
    }

    private static StageStats getRootStage(MaterializedResult result)
    {
        StatementStats statementStats = result.getStatementStats().orElseThrow(() -> new IllegalArgumentException("statement stats is not present"));
        return requireNonNull(statementStats.getRootStage(), "root stage is null");
    }

    // The purpose of this class is two-fold:
    // 1. to allow implementations to add to the list of parallelTests
    // 2. to override the toString method so the test label is readable
    // It extends Runnable to keep the class private, while testParallel can take a Runnable
    private record ParallelTestRunnable(String name, Runnable runnable)
            implements Runnable
    {
        ParallelTestRunnable
        {
            requireNonNull(name, "name is null");
            requireNonNull(runnable, "runnable is null");
        }

        @Override
        public String toString()
        {
            return name; // so the test label is readable
        }

        @Override
        public void run()
        {
            runnable.run();
        }
    }

    protected Object[] parallelTest(String name, Runnable runnable)
    {
        return new Object[] {
                new ParallelTestRunnable(name, runnable),
        };
    }
}
