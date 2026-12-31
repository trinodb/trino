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
package io.trino.faulttolerant;

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.execution.FailureInjector;
import io.trino.execution.SqlTaskManager;
import io.trino.execution.TestingFailureInjectionConfig;
import io.trino.execution.TestingFailureInjector;
import io.trino.plugin.memory.MemoryQueryRunner;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.FaultTolerantExecutionConnectorTestHelper;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.trino.execution.FailureInjector.InjectedFailureType.TASK_FAILURE;
import static io.trino.spi.ErrorType.INTERNAL_ERROR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tpch.TpchTable.REGION;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static org.assertj.core.api.Assertions.assertThat;

final class TestFaultTolerantDynamicFilterTaskRetry
        extends AbstractTestQueryFramework
{
    private static final int BUILD_STAGE_ID = 2;

    private final CompletableFuture<Void> secondBuildSplitReleased = new CompletableFuture<>();

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return MemoryQueryRunner.builder()
                .setWorkerCount(0)
                .setExtraProperties(FaultTolerantExecutionConnectorTestHelper.getExtraProperties())
                // Lets the build task start before the second split is released
                .addExtraProperty("query.min-schedule-split-batch-size", "1")
                .withExchange("filesystem")
                .setInitialTables(ImmutableList.of(REGION))
                .setAdditionalModule(binder -> newOptionalBinder(binder, FailureInjector.class).setBinding()
                        .toInstance(new TestingFailureInjector(new TestingFailureInjectionConfig())))
                .setAdditionalSetup(queryRunner -> {
                    queryRunner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                            .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("regionkey", BIGINT)))
                            .withSplitSources(_ -> Optional.of(createBuildSplitSource()))
                            .withData((_, split) -> ImmutableList.of(ImmutableList.of(((BuildSplit) split).key())))
                            .build()));
                    queryRunner.createCatalog("mock", "mock");
                })
                .build();
    }

    @Test
    @Timeout(120)
    void testJoinReturnsAllRowsWhenBuildTaskFailsBeforeReadingAllSplits()
            throws Exception
    {
        String traceToken = UUID.randomUUID().toString();
        Session session = Session.builder(getSession())
                .setTraceToken(Optional.of(traceToken))
                .build();
        SqlTaskManager taskManager = getDistributedQueryRunner().getCoordinator().getTaskManager();

        try (ExecutorService executor = newSingleThreadExecutor()) {
            Future<?> query = executor.submit(() -> assertQueryStats(
                    session,
                    "SELECT regionkey FROM region JOIN mock.default.build USING (regionkey)",
                    stats -> assertThat(stats.getFailedTasks()).isEqualTo(1),
                    result -> assertThat(result.getOnlyColumn()).containsExactlyInAnyOrder(2L, 3L)));
            try {
                assertEventually(() -> assertThat(taskManager.getAllTaskInfo())
                        .filteredOn(task -> taskManager.getTraceToken(task.taskStatus().taskId()).equals(Optional.of(traceToken)))
                        .singleElement()
                        .satisfies(task -> {
                            assertThat(task.taskStatus().taskId().stageId().id()).isEqualTo(BUILD_STAGE_ID);
                            assertThat(task.stats().completedDrivers()).isEqualTo(1);
                        }));
                getQueryRunner().injectTaskFailure(traceToken, BUILD_STAGE_ID, 0, 0, TASK_FAILURE, Optional.of(INTERNAL_ERROR));
            }
            finally {
                secondBuildSplitReleased.complete(null);
            }
            query.get();
        }
    }

    private ConnectorSplitSource createBuildSplitSource()
    {
        return new FixedSplitSource(ImmutableList.of(new BuildSplit(2), new BuildSplit(3)))
        {
            private CompletableFuture<Void> nextSplitReleased = completedFuture(null);

            @Override
            public CompletableFuture<List<ConnectorSplit>> getNextBatch(int maxSize, DynamicFilterSnapshot dynamicFilterSnapshot)
            {
                CompletableFuture<List<ConnectorSplit>> batch = nextSplitReleased.thenCompose(_ -> super.getNextBatch(1, dynamicFilterSnapshot));
                nextSplitReleased = secondBuildSplitReleased;
                return batch;
            }
        };
    }

    public record BuildSplit(long key)
            implements ConnectorSplit
    {
        @Override
        public long getRetainedSizeInBytes()
        {
            return 0;
        }
    }
}
