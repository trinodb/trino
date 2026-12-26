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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.trino.connector.CatalogServiceProvider;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.TestingPageSourceProvider;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.metadata.Split;
import io.trino.operator.ScanFilterAndProjectOperator.ScanFilterAndProjectOperatorFactory;
import io.trino.operator.TableScanOperator.TableScanOperatorFactory;
import io.trino.operator.project.InputPageProjection;
import io.trino.operator.project.PageProcessor;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metrics;
import io.trino.split.PageSourceManager;
import io.trino.split.PageSourceProvider;
import io.trino.split.PageSourceProviderFactory;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingSplit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestTableScanOperator
{
    private ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    private ScheduledExecutorService scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        executor = null;
        scheduledExecutor.shutdownNow();
        scheduledExecutor = null;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testFinishedSourceInput(boolean fused)
            throws Exception
    {
        var metrics = new Metrics(ImmutableMap.of("reads", new LongCount(1)));
        var source = new EmptyPageSource()
        {
            private int samples;
            private int closes;

            @Override
            public SourcePage getNextSourcePage()
            {
                throw new AssertionError("Polled a finished source");
            }

            @Override
            public long getCompletedBytes()
            {
                samples++;
                return 123;
            }

            @Override
            public OptionalLong getCompletedPositions()
            {
                return OptionalLong.of(17);
            }

            @Override
            public long getReadTimeNanos()
            {
                return 43;
            }

            @Override
            public Metrics getMetrics()
            {
                return metrics;
            }

            @Override
            public void close()
            {
                closes++;
            }
        };
        PageSourceProviderFactory provider = (_, _) -> (_, _, _, _, _, _, _) -> source;
        var id = new PlanNodeId("scan");
        SourceOperatorFactory factory;
        if (fused) {
            factory = new ScanFilterAndProjectOperatorFactory(
                    0,
                    id,
                    id,
                    provider,
                    _ -> new PageProcessor(Optional.empty(), ImmutableList.of(new InputPageProjection(0))),
                    TEST_TABLE_HANDLE,
                    Optional.empty(),
                    ImmutableList.of(new TestingColumnHandle("col0")),
                    DynamicFilter.EMPTY,
                    ImmutableList.of(BIGINT),
                    DataSize.ofBytes(0),
                    0,
                    OptionalLong.empty(),
                    newSimpleAggregatedMemoryContext());
        }
        else {
            factory = new TableScanOperatorFactory(
                    0,
                    id,
                    id,
                    provider,
                    TEST_TABLE_HANDLE,
                    Optional.empty(),
                    ImmutableList.of(new TestingColumnHandle("col0")),
                    ImmutableList.of(BIGINT),
                    newSimpleAggregatedMemoryContext());
        }
        DriverContext driver = newDriverContext();
        try (SourceOperator operator = factory.createOperator(driver)) {
            factory.noMoreOperators();
            operator.addSplit(new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit()));
            operator.noMoreSplits();
            assertThat(source.samples).isZero();
            // the operator samples the finished source once, when it is asked for output
            assertThat(operator.getOutput()).isNull();
            assertThat(source.samples).isOne();
            assertThat(operator.isFinished()).isTrue();
            assertThat(source.closes).isZero();
            assertFinishedInput(driver.getDriverStats(), metrics);
            assertThat(source.samples).isOne();
        }
        assertThat(source.closes).isOne();
        // a fused scan samples once more when it closes the source
        assertThat(source.samples).isEqualTo(fused ? 2 : 1);
        assertFinishedInput(driver.getDriverStats(), metrics);
    }

    private static void assertFinishedInput(DriverStats stats, Metrics metrics)
    {
        assertThat(stats.getPhysicalInputDataSize().toBytes()).isEqualTo(123);
        assertThat(stats.getPhysicalInputPositions()).isEqualTo(17);
        assertThat(stats.getPhysicalInputReadTime().roundTo(NANOSECONDS)).isEqualTo(43);
        assertThat(stats.getOperatorStats()).extracting(OperatorStats::getConnectorMetrics).containsExactly(metrics);
        assertThat(stats.getProcessedInputDataSize().toBytes()).isZero();
        assertThat(stats.getProcessedInputPositions()).isZero();
    }

    @Test
    public void testSharedMemoryReleasedWithLastReference()
            throws Exception
    {
        AggregatedMemoryContext scanMemoryContext = newSimpleAggregatedMemoryContext();
        PageSourceProvider pageSourceProvider = createPageSourceProvider(scanMemoryContext);
        TableScanOperatorFactory factory = new TableScanOperatorFactory(
                0,
                new PlanNodeId("test"),
                new PlanNodeId("0"),
                (_, _) -> pageSourceProvider,
                TEST_TABLE_HANDLE,
                Optional.empty(),
                ImmutableList.of(new TestingColumnHandle("col0")),
                ImmutableList.of(BIGINT),
                newSimpleAggregatedMemoryContext());

        SourceOperator operator = factory.createOperator(newDriverContext());
        operator.addSplit(new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit()));
        operator.noMoreSplits();
        while (!operator.isFinished()) {
            operator.getOutput();
        }
        assertThat(scanMemoryContext.getBytes()).isEqualTo(1024);

        operator.close();
        assertThat(scanMemoryContext.getBytes()).isEqualTo(1024);

        factory.noMoreOperators();
        assertThat(scanMemoryContext.getBytes()).isEqualTo(0);
    }

    private static PageSourceProvider createPageSourceProvider(AggregatedMemoryContext scanMemoryContext)
    {
        return new PageSourceManager(CatalogServiceProvider.singleton(TEST_CATALOG_HANDLE, memoryContext -> {
            memoryContext.setBytes(1024);
            return new TestingPageSourceProvider();
        }))
                .createPageSourceProvider(TEST_CATALOG_HANDLE, scanMemoryContext);
    }

    private DriverContext newDriverContext()
    {
        return createTaskContext(executor, scheduledExecutor, TEST_SESSION)
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }
}
