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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.v2.OperatorMemory.Allocation;
import io.trino.execution.v2.OperatorMemory.Charge;
import io.trino.execution.v2.TableScanReader.Scan;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.CoarseGrainLocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.metadata.TableHandle;
import io.trino.operator.project.SelectedPositions;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.split.PageSourceProviderFactory;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.SystemSessionProperties.isSourcePagesValidationEnabled;
import static io.trino.operator.PageValidations.validateOutputBlockType;
import static io.trino.operator.PageValidations.validateOutputChannelCount;
import static java.util.Objects.requireNonNull;

/**
 * Reads the driver's split through the connector's page source and lends
 * each page downstream as a batch. Consumers load only the columns they
 * read. When a filter or limit makes the last use of a batch, the connector
 * can apply its selection to the page and skip decoding rows that no
 * consumer reads. Source page validation checks each page's channel count
 * and each block as it loads, so it never loads a column itself.
 */
public final class TableScanBatchSource
        implements Source
{
    public static EndpointFactory<Source> createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            PageSourceProviderFactory pageSourceProviderFactory,
            TableHandle table,
            Optional<ConnectorTableCredentials> tableCredentials,
            List<ColumnHandle> columns,
            List<Type> columnTypes,
            DynamicFilter dynamicFilter,
            AggregatedMemoryContext pageSourceProviderMemoryContext)
    {
        return createOperatorFactory(
                operatorId,
                planNodeId,
                pageSourceProviderFactory,
                table,
                tableCredentials,
                columns,
                columnTypes,
                dynamicFilter,
                pageSourceProviderMemoryContext,
                immediateVoidFuture());
    }

    /**
     * Like a stock probe waiting for its build, a probe scan whose dynamic
     * filters are built in the same task waits for {@code localBuildReady}
     * before it reads the predicate or opens the connector.
     */
    public static EndpointFactory<Source> createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            PageSourceProviderFactory pageSourceProviderFactory,
            TableHandle table,
            Optional<ConnectorTableCredentials> tableCredentials,
            List<ColumnHandle> columns,
            List<Type> columnTypes,
            DynamicFilter dynamicFilter,
            AggregatedMemoryContext pageSourceProviderMemoryContext,
            ListenableFuture<?> localBuildReady)
    {
        checkArgument(columns.size() == columnTypes.size(), "columns and columnTypes do not match");
        Scan scan = Scan.bind(pageSourceProviderFactory, table, tableCredentials, columns, dynamicFilter, pageSourceProviderMemoryContext, localBuildReady);
        List<Type> types = ImmutableList.copyOf(columnTypes);
        return new EndpointFactory<>(operatorId, planNodeId, TableScanBatchSource.class.getSimpleName(), context -> new TableScanBatchSource(context, scan, types), scan::release);
    }

    private static final long ACTIVE_PAGE_GRANULARITY = CoarseGrainLocalMemoryContext.DEFAULT_GRANULARITY;

    private final ExecutionContext context;
    private final List<Type> types;
    private final boolean validateOutput;
    private final OperatorMemory memory;
    private final Allocation activePage;
    private final TableScanReader reader;
    // bytes of the lent page that the connector reserves instead
    private long coveredBytes;
    // active bytes already observed for the current lent page
    private long pageActiveBytes;
    private boolean closed;

    private TableScanBatchSource(ExecutionContext context, Scan scan, List<Type> types)
    {
        this.context = requireNonNull(context, "context is null");
        this.types = requireNonNull(types, "types is null");
        this.validateOutput = isSourcePagesValidationEnabled(context.session());
        this.memory = OperatorMemory.create(context);
        this.activePage = memory.allocateCoarse("active page", ACTIVE_PAGE_GRANULARITY);
        // last, so a failed bind holds no reference; shared account because connectors may report off-thread (e.g. Iceberg delete loading)
        this.reader = new TableScanReader(context, scan, context.newOperatorSharedMemoryContext(TableScanBatchSource.class.getSimpleName() + "-ConnectorPageSource"));
    }

    @Override
    public void start(Optional<Split> split)
    {
        reader.start(split);
    }

    @Override
    public void produce(OperatorOutput output)
    {
        checkState(!closed, "Table scan is not running");
        // make rows already delivered visible downstream before waiting for the budget or connector
        Runnable beforeWait = output::flush;
        // Pass a no-op because TaskOutputSink.flush() would wait for the full buffer inside the
        // sink, where input pruning (a downstream proof that the scan's rows are no longer
        // needed, such as an empty join build side) cannot end the wait.
        Runnable awaitCapacity = () -> output.awaitCapacity(() -> {});
        while (true) {
            if (context.pauseIfOverBudget(beforeWait)) {
                continue;
            }
            // Opening a split makes the connector allocate its readers, so first wait for sink
            // capacity and the budget
            if (!reader.isOpen()) {
                awaitCapacity.run();
                if (context.pauseIfOverBudget(beforeWait)) {
                    continue;
                }
            }
            SourcePage page = reader.nextSourcePage(beforeWait, awaitCapacity);
            if (page == null) {
                break;
            }
            boolean more = emit(output, page);
            // includes the blocks the consumers loaded
            reader.recordInput();
            if (!more) {
                break;
            }
            context.checkpoint();
        }
        activePage.release();
    }

    private boolean emit(OperatorOutput output, SourcePage page)
    {
        if (validateOutput) {
            validateOutputChannelCount(page.getChannelCount(), types, reader::debugContext);
        }
        // the connector has already read the page, so charge it before lending it
        charge(page, output::flush);
        // Trusts the connector never to write into a dictionary it has lent, as stock trusts it
        // when the appenders of its partitioned output keep a dictionary across pages
        Batch batch = Batch.sourceWithStableDictionaries(page.getPositionCount(), types.size(), positions -> trySelect(page, positions), channel -> load(page, channel));
        try {
            // the scan never reads this page again
            return output.emitFinal(batch);
        }
        finally {
            batch.release();
            // the next read may reuse the page's storage
            activePage.set(0);
            pageActiveBytes = 0;
            coveredBytes = 0;
        }
    }

    private Block load(SourcePage page, int channel)
    {
        // the connector may wait for memory before it reads the block
        Block block = reader.callConnector(() -> page.getBlock(channel));
        if (validateOutput) {
            validateOutputBlockType(block, channel, types.get(channel), reader::debugContext);
        }
        charge(page, () -> {});
        return block;
    }

    private boolean trySelect(SourcePage page, SelectedPositions positions)
    {
        int positionCount = page.getPositionCount();
        int size = positions.size();
        boolean selected;
        if (positions.isList()) {
            selected = page.trySelectPositions(positions.getPositions(), positions.getOffset(), size);
        }
        else {
            // charged for this call only, as the connector copies any positions it keeps
            try (Charge scratch = memory.charge(sizeOfIntArray(size))) {
                int[] range = new int[size];
                for (int i = 0; i < size; i++) {
                    range[i] = positions.getOffset() + i;
                }
                selected = page.trySelectPositions(range, 0, size);
            }
        }
        int expected = selected ? size : positionCount;
        checkState(page.getPositionCount() == expected, "Connector page has %s positions after a selection of %s from %s positions", page.getPositionCount(), size, positionCount);
        // a selection can retain more, such as copies of loaded blocks
        charge(page, () -> {});
        return selected;
    }

    // The page is charged here except the bytes a cooperating connector already reserves through
    // its own memory context (coveredBytes). As the connector takes over more of the page, this
    // charge shrinks, so no byte is charged twice.
    private void charge(SourcePage page, Runnable beforeWait)
    {
        long retained = page.getRetainedSizeInBytes();
        long active = reader.activeBytes(page, retained);
        long covered = retained - active;
        // the page's charge shrinks as the connector reserves its bytes instead
        boolean transferred = covered > coveredBytes;
        boolean grew = active > pageActiveBytes;
        activePage.set(active);
        pageActiveBytes = active;
        coveredBytes = covered;
        if (grew || transferred) {
            // the consumer may act irreversibly on what it reads next
            if (reader.isWaitingForMemory()) {
                beforeWait.run();
            }
            reader.waitForMemory();
        }
        // Other connector growth waits at the next read, after the scan
        // flushes the rows it delivered and releases this page.
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(memory);
            closer.register(reader);
        }
    }
}
