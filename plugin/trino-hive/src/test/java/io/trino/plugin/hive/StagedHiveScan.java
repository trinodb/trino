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
package io.trino.plugin.hive;

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.execution.ScheduledSplit;
import io.trino.execution.SplitAssignment;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.executor.scheduler.Group;
import io.trino.execution.executor.scheduler.SchedulerContext;
import io.trino.execution.v2.Driver;
import io.trino.execution.v2.EndpointFactory;
import io.trino.execution.v2.Sink;
import io.trino.execution.v2.Source;
import io.trino.execution.v2.TableScanBatchSource;
import io.trino.execution.v2.memory.V2TaskMemory;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.filesystem.local.LocalOutputFile;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.metadata.Split;
import io.trino.metadata.TableHandle;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverFactory;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.TableScanOperator.TableScanOperatorFactory;
import io.trino.operator.TaskContext;
import io.trino.orc.OrcWriter;
import io.trino.orc.OrcWriterOptions;
import io.trino.orc.OrcWriterStats;
import io.trino.orc.OutputStreamOrcDataSink;
import io.trino.orc.metadata.CompressionKind;
import io.trino.orc.metadata.OrcType;
import io.trino.spi.Page;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.Type;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.split.PageSourceProviderFactory;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.PageConsumerOperator.PageConsumerOperatorFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.orc.OrcWriteValidation.OrcWriteValidationMode.BOTH;
import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;

public abstract class StagedHiveScan
        implements ConnectorPageSource
{
    public enum Route
    {
        STOCK("TableScanOperator"),
        BATCH("TableScanBatchSource");

        private final String operatorType;

        Route(String operatorType)
        {
            this.operatorType = operatorType;
        }

        public String operatorType()
        {
            return operatorType;
        }

        public String connectorTag()
        {
            return operatorType + "-ConnectorPageSource";
        }
    }

    protected final TaskContext task;
    protected final DriverContext driver;
    protected final MemoryPool pool;
    protected final FairScheduler scheduler;
    protected final Group group;
    protected final Route route;
    protected final PlanNodeId scanId;
    private final List<ColumnHandle> columns;
    private final List<Type> types;

    protected StagedHiveScan(
            TaskContext task,
            FairScheduler scheduler,
            Route route,
            PlanNodeId scanId,
            List<ColumnHandle> columns,
            List<Type> types)
    {
        this.task = task;
        this.driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        this.pool = task.getQueryContext().getMemoryPool();
        this.scheduler = scheduler;
        this.group = scheduler.createGroup("scan");
        this.route = route;
        this.scanId = scanId;
        this.columns = columns;
        this.types = types;
    }

    protected abstract ConnectorPageSource delegate();

    protected final EndpointFactory<Source> v2ScanSource(PageSourceProviderFactory provider, TableHandle table, AggregatedMemoryContext memory)
    {
        return v2ScanSource(route, scanId, provider, table, columns, types, memory);
    }

    protected final EndpointFactory<Sink> singleRowSink(Consumer<Page> collect)
    {
        return new EndpointFactory<>(1, scanId, "collect", _ -> input -> {
            assertThat(input.channelCount()).isOne();
            assertThat(input.positionCount()).isOne();
            collect.accept(new Page(input.block(0)));
            return true;
        });
    }

    protected final void runV2(
            SchedulerContext context,
            PageSourceProviderFactory provider,
            TableHandle table,
            Split split,
            EndpointFactory<Sink> sink,
            Function<BlockedReason, Runnable> onBlocked)
    {
        var scan = v2ScanSource(provider, table, task.aggregateUserMemoryContext());
        try (var control = new DriverScheduler(driver, context, onBlocked, _ -> {})) {
            Driver.run(driver, control, scan, List.of(), sink, Optional.of(split), () -> {
                scan.close();
                sink.close();
            });
        }
        catch (Throwable failure) {
            driver.failed(failure);
            throw failure;
        }
        driver.finished();
    }

    protected final void runStock(
            PageSourceProviderFactory provider,
            TableHandle table,
            Split split,
            Consumer<Page> collect,
            BiConsumer<io.trino.operator.Driver, ListenableFuture<Void>> onStep)
    {
        var scan = new TableScanOperatorFactory(0, scanId, scanId, provider, table, Optional.empty(), columns, types, task.aggregateUserMemoryContext());
        var sink = new PageConsumerOperatorFactory(1, scanId, collect, identity());
        var factory = new DriverFactory(0, true, true, List.of(scan, sink), OptionalInt.empty());
        try (var stock = factory.createDriver(driver)) {
            factory.noMoreDrivers();
            stock.updateSplitAssignment(new SplitAssignment(scanId, Set.of(new ScheduledSplit(0, scanId, split)), true));
            while (!stock.isFinished()) {
                onStep.accept(stock, stock.processUntilBlocked());
            }
        }
    }

    protected final void assertDriverClean()
    {
        assertThat(driver.isFullyBlocked()).isFalse();
        assertThat(driver.isTerminatingOrDone()).isTrue();
        if (driver.getV2Accounting() != null) {
            assertThat(driver.getV2Accounting().operators()).allSatisfy(operator ->
                    assertThat(operator.operatorMemory().usedBytesOpaque()).isZero());
        }
        else {
            assertThat(driver.getOperatorContexts()).allSatisfy(operator -> {
                assertThat(operator.aggregateUserMemoryContext().getBytes()).isZero();
                assertThat(operator.getReservedRevocableBytes()).isZero();
            });
        }
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(driver.getRevocableMemoryUsage()).isZero();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    protected final void assertPoolEmpty()
    {
        assertPoolEmpty(pool);
    }

    @Override
    public long getCompletedBytes()
    {
        return delegate().getCompletedBytes();
    }

    @Override
    public long getMemoryUsage()
    {
        return delegate().getMemoryUsage();
    }

    @Override
    public OptionalLong getCompletedPositions()
    {
        return delegate().getCompletedPositions();
    }

    @Override
    public long getReadTimeNanos()
    {
        return delegate().getReadTimeNanos();
    }

    @Override
    public boolean isFinished()
    {
        return delegate().isFinished();
    }

    @Override
    public CompletableFuture<?> isBlocked()
    {
        return delegate().isBlocked();
    }

    @Override
    public Metrics getMetrics()
    {
        return delegate().getMetrics();
    }

    public static Session scanSession(TaskId taskId)
    {
        return Session.builder(TEST_SESSION)
                .setQueryId(taskId.queryId())
                .build();
    }

    // Uses QueryContext's production guaranteed-memory default, unlike TestingTaskContext (which sets 0).
    public static TaskContext createScanTask(TaskId taskId, TaskStateMachine state, ScheduledExecutorService executor, Route route, DataSize poolSize, DataSize queryLimit)
    {
        return createScanTask(taskId, state, executor, route, new MemoryPool(poolSize), queryLimit);
    }

    public static TaskContext createScanTask(TaskId taskId, TaskStateMachine state, ScheduledExecutorService executor, Route route, MemoryPool pool, DataSize queryLimit)
    {
        var session = scanSession(taskId);
        var query = new QueryContext(taskId.queryId(), queryLimit, pool, new TestingGcMonitor(), directExecutor(), DriverYieldScanner.NOOP, executor, queryLimit, new SpillSpaceTracker(queryLimit));
        if (route != Route.STOCK) {
            return addExactV2TaskContext(query, state, session);
        }
        return query.addTaskContext(state, Map.of(), session, () -> {}, true, true);
    }

    public static TaskContext addExactV2TaskContext(QueryContext query, TaskStateMachine state, Session session)
    {
        TaskContext task = query.addV2TaskContext(state, Map.of(), session, () -> {}, true, true, FAIL_AT_BUDGET);
        V2TaskMemory exact = new V2TaskMemory(state.getTaskId(), query.getDynamicQueryBudget().orElseThrow(), 0L);
        state.addStateChangeListener(taskState -> {
            if (taskState.isDone()) {
                exact.close();
            }
        });
        if (state.getState().isDone()) {
            exact.close();
        }
        task.attachV2TaskMemory(exact);
        return task;
    }

    public static ListenableFuture<Void> operatorMemoryFuture(DriverContext driver, int index)
    {
        if (driver.getV2Accounting() != null) {
            return driver.getV2Accounting().operators().get(index).memoryBlockedFuture();
        }
        return driver.getOperatorContexts().get(index).isWaitingForMemory();
    }

    public static long operatorMemoryBytes(DriverContext driver, int index)
    {
        if (driver.getV2Accounting() != null) {
            return driver.getV2Accounting().operators().get(index).operatorMemory().usedBytesOpaque();
        }
        return driver.getOperatorContexts().get(index).aggregateUserMemoryContext().getBytes();
    }

    public static String operatorType(DriverContext driver, int index)
    {
        if (driver.getV2Accounting() != null) {
            return driver.getV2Accounting().operators().get(index).operatorType();
        }
        return driver.getOperatorContexts().get(index).getOperatorType();
    }

    public static int operatorCount(DriverContext driver)
    {
        if (driver.getV2Accounting() != null) {
            return driver.getV2Accounting().operators().size();
        }
        return driver.getOperatorContexts().size();
    }

    @FunctionalInterface
    public interface OrcPageWriter
    {
        void write(OrcWriter writer)
                throws IOException;
    }

    public static OrcWriter writeOrc(
            Path path,
            List<String> names,
            List<Type> types,
            CompressionKind compression,
            OrcWriterOptions options,
            OrcPageWriter write)
            throws IOException
    {
        var writer = new OrcWriter(
                OutputStreamOrcDataSink.create(new LocalOutputFile(path.toFile())),
                names,
                types,
                OrcType.createRootOrcType(names, types),
                compression,
                options,
                Map.of(),
                false,
                BOTH,
                new OrcWriterStats());
        try (writer) {
            write.write(writer);
        }
        return writer;
    }

    public static EndpointFactory<Source> v2ScanSource(
            Route route,
            PlanNodeId scanId,
            PageSourceProviderFactory provider,
            TableHandle table,
            List<ColumnHandle> columns,
            List<Type> types,
            AggregatedMemoryContext memory)
    {
        return switch (route) {
            case BATCH -> TableScanBatchSource.createOperatorFactory(0, scanId, provider, table, Optional.empty(), columns, types, DynamicFilter.EMPTY, memory);
            case STOCK -> throw new IllegalArgumentException("Stock route does not use a V2 scan source");
        };
    }

    public static void blockStock(
            SchedulerContext context,
            io.trino.operator.Driver stock,
            ListenableFuture<Void> blocked,
            ListenableFuture<Void> scanWait,
            ListenableFuture<?> poolWait,
            Consumer<BlockedReason> onBlocked)
    {
        if (!blocked.isDone()) {
            assertThat(blocked).isNotSameAs(scanWait).isNotSameAs(poolWait);
            onBlocked.accept(stock.getBlockedReason());
            assertThat(context.block(blocked)).isTrue();
            assertThat(blocked.isDone()).isTrue();
        }
    }

    public static void assertPoolEmpty(MemoryPool pool)
    {
        assertThat(pool.getTaskMemoryReservations()).isEmpty();
        assertThat(pool.getQueryMemoryReservations()).isEmpty();
        assertThat(pool.getTaggedMemoryAllocations()).isEmpty();
        assertThat(pool.getReservedRevocableBytes()).isZero();
        assertThat(pool.getReservedBytes()).isZero();
        assertThat(pool.getFreeBytes()).isEqualTo(pool.getMaxBytes());
        assertThat(read(pool, "future")).isNull();
    }

    public static String sha256(Path path)
            throws Exception
    {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path)));
    }

    public static boolean inCall(Class<?> owner)
    {
        return inCall(owner.getName());
    }

    public static boolean inCall(String owner)
    {
        return StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getClassName().equals(owner)));
    }

    public static boolean inCall(Class<?> owner, String method)
    {
        return inCall(owner.getName(), method);
    }

    public static boolean inCall(String owner, String method)
    {
        return StackWalker.getInstance().walk(frames -> frames
                .anyMatch(frame -> frame.getClassName().equals(owner) && frame.getMethodName().equals(method)));
    }

    public static Object read(Object owner, String name)
    {
        for (Class<?> type = owner.getClass(); type != null; type = type.getSuperclass()) {
            try {
                var field = type.getDeclaredField(name);
                field.setAccessible(true);
                return field.get(owner);
            }
            catch (NoSuchFieldException _) {
                // The field may be declared by a superclass.
            }
            catch (ReflectiveOperationException e) {
                throw new AssertionError("Unreadable " + owner.getClass().getName() + "." + name, e);
            }
        }
        throw new AssertionError("Missing " + owner.getClass().getName() + "." + name);
    }
}
