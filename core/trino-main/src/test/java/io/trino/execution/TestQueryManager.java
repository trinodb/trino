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
package io.trino.execution;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.json.JsonCodec;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.ExceededCpuLimitException;
import io.trino.ExceededOutputLimitException;
import io.trino.ExceededScanLimitException;
import io.trino.ExceededWriteLimitException;
import io.trino.Session;
import io.trino.execution.BaseTestSqlTaskManager.MockLocationFactory;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.scheduler.NodeSchedulerConfig;
import io.trino.memory.ClusterMemoryManager;
import io.trino.memory.MemoryInfo;
import io.trino.memory.MemoryManagerConfig;
import io.trino.memory.NoneLowMemoryKiller;
import io.trino.node.TestingInternalNodeManager;
import io.trino.server.BasicQueryInfo;
import io.trino.server.ResultQueryInfo;
import io.trino.server.ServerConfig;
import io.trino.server.protocol.Slug;
import io.trino.spi.QueryId;
import io.trino.sql.planner.Plan;
import org.junit.jupiter.api.Test;
import org.weakref.jmx.MBeanExporter;

import javax.management.MBeanServerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

import static io.airlift.tracing.Tracing.noopTracer;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.QUERY_MAX_CPU_TIME;
import static io.trino.SystemSessionProperties.QUERY_MAX_SCAN_PHYSICAL_BYTES;
import static io.trino.SystemSessionProperties.QUERY_MAX_WRITE_PHYSICAL_SIZE;
import static io.trino.execution.QueryState.FAILED;
import static io.trino.execution.QueryState.FINISHED;
import static io.trino.execution.QueryState.FINISHING;
import static io.trino.execution.QueryState.RUNNING;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestQueryManager
{
    @Test
    public void testQueryLimits()
            throws Exception
    {
        QueryManagerConfig config = new QueryManagerConfig()
                .setQueryMaxCpuTime(new Duration(10, SECONDS))
                .setQueryMaxScanPhysicalBytes(DataSize.of(10, MEGABYTE))
                .setQueryMaxWritePhysicalSize(DataSize.of(10, MEGABYTE))
                .setQueryMaxOutputDataSize(DataSize.of(10, MEGABYTE));

        ClusterMemoryManager memoryManager = createClusterMemoryManager();
        QueryManager queryManager = new QueryManager(memoryManager, noopTracer(), config);
        try {
            TestingQueryExecution withinLimits = new TestingQueryExecution("within_limits", RUNNING, TEST_SESSION)
                    .setCpuTime(new Duration(5, SECONDS))
                    .setPhysicalInputDataSize(DataSize.of(5, MEGABYTE))
                    .setPhysicalWrittenDataSize(DataSize.of(5, MEGABYTE))
                    .setOutputDataSize(DataSize.of(5, MEGABYTE));

            TestingQueryExecution exceedsCpu = new TestingQueryExecution("exceeds_cpu", RUNNING, TEST_SESSION)
                    .setCpuTime(new Duration(11, SECONDS));

            Session tighterSession = testSessionBuilder()
                    .setSystemProperty(QUERY_MAX_CPU_TIME, "2s")
                    .setSystemProperty(QUERY_MAX_SCAN_PHYSICAL_BYTES, "1MB")
                    .setSystemProperty(QUERY_MAX_WRITE_PHYSICAL_SIZE, "1MB")
                    .build();

            TestingQueryExecution exceedsSessionCpu = new TestingQueryExecution("exceeds_session_cpu", RUNNING, tighterSession)
                    .setCpuTime(new Duration(3, SECONDS));

            TestingQueryExecution exceedsScan = new TestingQueryExecution("exceeds_scan", RUNNING, TEST_SESSION)
                    .setPhysicalInputDataSize(DataSize.of(11, MEGABYTE));

            TestingQueryExecution exceedsSessionScan = new TestingQueryExecution("exceeds_session_scan", RUNNING, tighterSession)
                    .setPhysicalInputDataSize(DataSize.of(2, MEGABYTE));

            TestingQueryExecution exceedsWrite = new TestingQueryExecution("exceeds_write", RUNNING, TEST_SESSION)
                    .setPhysicalWrittenDataSize(DataSize.of(11, MEGABYTE));

            TestingQueryExecution exceedsSessionWrite = new TestingQueryExecution("exceeds_session_write", RUNNING, tighterSession)
                    .setPhysicalWrittenDataSize(DataSize.of(2, MEGABYTE));

            TestingQueryExecution finishingExceedsWrite = new TestingQueryExecution("finishing_write", FINISHING, TEST_SESSION)
                    .setPhysicalWrittenDataSize(DataSize.of(50, MEGABYTE));

            TestingQueryExecution exceedsOutput = new TestingQueryExecution("exceeds_output", RUNNING, TEST_SESSION)
                    .setOutputDataSize(DataSize.of(11, MEGABYTE));

            TestingQueryExecution finishedOverLimits = new TestingQueryExecution("finished_over_limits", FINISHED, TEST_SESSION)
                    .setCpuTime(new Duration(100, SECONDS))
                    .setPhysicalInputDataSize(DataSize.of(100, MEGABYTE))
                    .setPhysicalWrittenDataSize(DataSize.of(100, MEGABYTE))
                    .setOutputDataSize(DataSize.of(100, MEGABYTE));

            TestingQueryExecution failedOverLimits = new TestingQueryExecution("failed_over_limits", FAILED, TEST_SESSION)
                    .setCpuTime(new Duration(100, SECONDS))
                    .setPhysicalInputDataSize(DataSize.of(100, MEGABYTE))
                    .setPhysicalWrittenDataSize(DataSize.of(100, MEGABYTE))
                    .setOutputDataSize(DataSize.of(100, MEGABYTE));

            List<TestingQueryExecution> allQueries = ImmutableList.of(
                    withinLimits,
                    exceedsCpu,
                    exceedsSessionCpu,
                    exceedsScan,
                    exceedsSessionScan,
                    exceedsWrite,
                    exceedsSessionWrite,
                    finishingExceedsWrite,
                    exceedsOutput,
                    finishedOverLimits,
                    failedOverLimits);

            allQueries.forEach(queryManager::createQuery);

            queryManager.enforceCpuLimits();
            queryManager.enforceScanLimits();
            queryManager.enforceWriteLimits();
            queryManager.enforceOutputDataSizeLimits();

            assertThat(withinLimits.getFailures()).isEmpty();
            assertThat(exceedsCpu.getFailures()).singleElement().isInstanceOf(ExceededCpuLimitException.class);
            assertThat(exceedsSessionCpu.getFailures()).singleElement().isInstanceOf(ExceededCpuLimitException.class);
            assertThat(exceedsScan.getFailures()).singleElement().isInstanceOf(ExceededScanLimitException.class);
            assertThat(exceedsSessionScan.getFailures()).singleElement().isInstanceOf(ExceededScanLimitException.class);
            assertThat(exceedsWrite.getFailures()).singleElement().isInstanceOf(ExceededWriteLimitException.class);
            assertThat(exceedsSessionWrite.getFailures()).singleElement().isInstanceOf(ExceededWriteLimitException.class);
            assertThat(finishingExceedsWrite.getFailures()).isEmpty();
            assertThat(exceedsOutput.getFailures()).singleElement().isInstanceOf(ExceededOutputLimitException.class);
            assertThat(finishedOverLimits.getFailures()).isEmpty();
            assertThat(failedOverLimits.getFailures()).isEmpty();
        }
        finally {
            // Mark all queries finished so QueryTracker.stop() does not wait 5 seconds for running queries to complete
            queryManager.getQueryTracker().getAllQueries().forEach(query -> ((TestingQueryExecution) query).markFinished());
            queryManager.stop();
            memoryManager.destroy();
        }
    }

    private static ClusterMemoryManager createClusterMemoryManager()
    {
        return new ClusterMemoryManager(
                new TestingHttpClient(_ -> {
                    throw new UnsupportedOperationException();
                }),
                TestingInternalNodeManager.createDefault(),
                new MockLocationFactory(),
                new MBeanExporter(MBeanServerFactory.newMBeanServer()),
                JsonCodec.jsonCodec(MemoryInfo.class),
                new NoneLowMemoryKiller(),
                new NoneLowMemoryKiller(),
                new ServerConfig().setCoordinator(true),
                new MemoryManagerConfig(),
                new NodeSchedulerConfig());
    }

    private static final class TestingQueryExecution
            implements QueryExecution
    {
        private final QueryId queryId;
        private final Session session;
        private final Instant createTime = Instant.now();
        private volatile QueryState state;

        private Duration cpuTime = new Duration(0, SECONDS);
        private DataSize physicalInputDataSize = DataSize.ofBytes(0);
        private DataSize physicalWrittenDataSize = DataSize.ofBytes(0);
        private DataSize outputDataSize = DataSize.ofBytes(0);

        private final List<Throwable> failures = new ArrayList<>();

        private TestingQueryExecution(String queryId, QueryState state, Session session)
        {
            this.queryId = new QueryId(queryId);
            this.state = state;
            this.session = session;
        }

        public TestingQueryExecution setCpuTime(Duration cpuTime)
        {
            this.cpuTime = cpuTime;
            return this;
        }

        public TestingQueryExecution setPhysicalInputDataSize(DataSize physicalInputDataSize)
        {
            this.physicalInputDataSize = physicalInputDataSize;
            return this;
        }

        public TestingQueryExecution setPhysicalWrittenDataSize(DataSize physicalWrittenDataSize)
        {
            this.physicalWrittenDataSize = physicalWrittenDataSize;
            return this;
        }

        public TestingQueryExecution setOutputDataSize(DataSize outputDataSize)
        {
            this.outputDataSize = outputDataSize;
            return this;
        }

        public void markFinished()
        {
            this.state = FINISHED;
        }

        public List<Throwable> getFailures()
        {
            return ImmutableList.copyOf(failures);
        }

        @Override
        public QueryId getQueryId()
        {
            return queryId;
        }

        @Override
        public boolean isDone()
        {
            return state.isDone();
        }

        @Override
        public Session getSession()
        {
            return session;
        }

        @Override
        public Instant getCreateTime()
        {
            return createTime;
        }

        @Override
        public Optional<Instant> getExecutionStartTime()
        {
            return Optional.of(createTime);
        }

        @Override
        public Optional<Duration> getPlanningTime()
        {
            return Optional.empty();
        }

        @Override
        public Instant getLastHeartbeat()
        {
            return createTime;
        }

        @Override
        public Optional<Instant> getEndTime()
        {
            return isDone() ? Optional.of(createTime) : Optional.empty();
        }

        @Override
        public void fail(Throwable cause)
        {
            failures.add(cause);
            state = FAILED;
        }

        @Override
        public void pruneInfo() {}

        @Override
        public boolean isInfoPruned()
        {
            return false;
        }

        @Override
        public QueryState getState()
        {
            return state;
        }

        @Override
        public ListenableFuture<QueryState> getStateChange(QueryState currentState)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addStateChangeListener(StateChangeListener<QueryState> stateChangeListener) {}

        @Override
        public void setOutputInfoListener(Consumer<QueryOutputInfo> listener) {}

        @Override
        public void outputTaskFailed(TaskId taskId, Throwable failure) {}

        @Override
        public void resultsConsumed() {}

        @Override
        public Optional<Plan> getQueryPlan()
        {
            return Optional.empty();
        }

        @Override
        public BasicQueryInfo getBasicQueryInfo()
        {
            throw new AssertionError("getBasicQueryInfo() should not be called by limit enforcement");
        }

        @Override
        public QueryInfo getQueryInfo()
        {
            throw new AssertionError("getQueryInfo() should not be called by limit enforcement");
        }

        @Override
        public ResultQueryInfo getResultQueryInfo()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Slug getSlug()
        {
            return Slug.createNew();
        }

        @Override
        public Duration getTotalCpuTime()
        {
            if (isDone()) {
                throw new AssertionError("getTotalCpuTime() should not be called on completed query");
            }
            return cpuTime;
        }

        @Override
        public DataSize getUserMemoryReservation()
        {
            return DataSize.ofBytes(0);
        }

        @Override
        public DataSize getTotalMemoryReservation()
        {
            return DataSize.ofBytes(0);
        }

        @Override
        public DataSize getPhysicalInputDataSize()
        {
            if (isDone()) {
                throw new AssertionError("getPhysicalInputDataSize() should not be called on completed query");
            }
            return physicalInputDataSize;
        }

        @Override
        public DataSize getPhysicalWrittenDataSize()
        {
            if (isDone()) {
                throw new AssertionError("getPhysicalWrittenDataSize() should not be called on completed query");
            }
            return physicalWrittenDataSize;
        }

        @Override
        public DataSize getOutputDataSize()
        {
            if (isDone()) {
                throw new AssertionError("getOutputDataSize() should not be called on completed query");
            }
            return outputDataSize;
        }

        @Override
        public void start() {}

        @Override
        public void cancelQuery() {}

        @Override
        public void cancelStage(StageId stageId) {}

        @Override
        public void failTask(TaskId taskId, Exception reason) {}

        @Override
        public void recordHeartbeat() {}

        @Override
        public boolean shouldWaitForMinWorkers()
        {
            return false;
        }

        @Override
        public void addFinalQueryInfoListener(StateChangeListener<QueryInfo> stateChangeListener) {}

        @Override
        public ListenableFuture<Void> getFinalQueryInfoFuture()
        {
            throw new UnsupportedOperationException();
        }
    }
}
