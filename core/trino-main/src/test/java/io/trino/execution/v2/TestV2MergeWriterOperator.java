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
import io.airlift.slice.Slice;
import io.trino.connector.CatalogServiceProvider;
import io.trino.operator.ChangeOnlyUpdatedColumnsMergeProcessor;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMergeSink;
import io.trino.spi.connector.ConnectorMergeTableHandle;
import io.trino.spi.connector.ConnectorOutputTableHandle;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorPageSinkId;
import io.trino.spi.connector.ConnectorPageSinkProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.MemoryContext;
import io.trino.split.PageSinkManager;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.v2.TestingMergeTargets.mergeTarget;
import static io.trino.execution.v2.V2DriverHarness.batches;
import static io.trino.execution.v2.V2DriverHarness.collect;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.values;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.connector.ConnectorMergeSink.DELETE_OPERATION_NUMBER;
import static io.trino.spi.connector.ConnectorMergeSink.UPDATE_OPERATION_NUMBER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
public class TestV2MergeWriterOperator
{
    private static final List<Slice> FRAGMENTS = ImmutableList.of(utf8Slice("first"), utf8Slice("second"));
    private static final long SINK_BYTES = 1024;

    private final V2DriverHarness harness = V2DriverHarness.create();

    @AfterEach
    public void tearDown()
    {
        harness.close();
    }

    /**
     * A processor may derive the changes as views of borrowed rows, so the sink keeps a detached
     * copy of every change but the insert-from-update marker. A batch without changes stores nothing.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testStoresChanges(boolean stable)
            throws Exception
    {
        long[] rowIds = {10, 11, 12};
        long[] keys = {1, 2, 3};
        // The second row matched no case, so it changes nothing
        Optional<long[]> matched = Optional.of(new long[] {0b101});
        Block mergeRow = RowBlock.fromNotNullSuppressedFieldBlocks(3, matched, new Block[] {
                new LongArrayBlock(3, matched, keys),
                new ByteArrayBlock(3, matched, new byte[] {UPDATE_OPERATION_NUMBER, 0, DELETE_OPERATION_NUMBER}),
                new IntArrayBlock(3, matched, new int[] {0, 0, 1}),
        });
        Page changed = new Page(new LongArrayBlock(3, Optional.empty(), rowIds), mergeRow);
        Page unmatched = changed.getRegion(1, 1);
        var input = stable ?
                values(ImmutableList.of(changed, unmatched)) :
                batches(TestingBatchSource.of(changed, unmatched).overwriteLongsOnRelease(-1, rowIds, keys));
        var processor = MergeProcessorOperator.createOperatorFactory(
                1,
                new PlanNodeId("processor"),
                new ChangeOnlyUpdatedColumnsMergeProcessor(0, 1, ImmutableList.of(0), ImmutableList.of()),
                ImmutableList.of(0, 1));
        var sink = new TestingMergeSink(completedFuture(FRAGMENTS));
        List<Page> results = new ArrayList<>();
        var writer = submit(input, Optional.of(processor), sink, collect(3, results));
        writer.awaitSuccess();

        assertPageEquals(ImmutableList.of(BIGINT, TINYINT, INTEGER, BIGINT), getOnlyElement(sink.pages), rowPagesBuilder(BIGINT, TINYINT, INTEGER, BIGINT)
                .row(1L, UPDATE_OPERATION_NUMBER, 0, 10L)
                .row(3L, DELETE_OPERATION_NUMBER, 1, 12L)
                .buildPage());
        assertPageEquals(ImmutableList.of(BIGINT, VARBINARY), getOnlyElement(results), rowPagesBuilder(BIGINT, VARBINARY)
                .row(2L, null)
                .row(null, FRAGMENTS.get(0))
                .row(null, FRAGMENTS.get(1))
                .buildPage());
        assertThat(sink.aborts.get()).isZero();
        assertThat(writer.driver().getMemoryUsage()).isZero();
    }

    enum Failure
    {
        STORE(1),
        FINISH(1),
        // The finished sink's data belongs to the coordinator's commit or rollback
        OUTPUT(0);

        private final int aborts;

        Failure(int aborts)
        {
            this.aborts = aborts;
        }
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    public void testAbortsUnlessFinished(Failure failure)
            throws Exception
    {
        var failed = new IllegalStateException("failed");
        var sink = new TestingMergeSink(failure == Failure.FINISH ? CompletableFuture.failedFuture(failed) : completedFuture(FRAGMENTS));
        if (failure == Failure.STORE) {
            sink.storeFailure = failed;
        }
        var input = rowPagesBuilder(BIGINT, TINYINT).row(1L, (byte) 0).build();
        var writer = submit(values(input), Optional.empty(), sink, sink(3, _ -> _ -> {
            throw failed;
        }));
        assertThatThrownBy(() -> writer.done().get(10, SECONDS)).rootCause().isSameAs(failed);
        assertThat(sink.aborts.get()).isEqualTo(failure.aborts);
        // Including the memory the sink reported
        assertThat(writer.driver().getMemoryUsage()).isZero();
    }

    @Test
    public void testCancelWhileFinishing()
            throws Exception
    {
        var finish = new CompletableFuture<Collection<Slice>>();
        var sink = new TestingMergeSink(finish);
        var input = rowPagesBuilder(BIGINT, TINYINT).row(1L, (byte) 0).build();
        var writer = submit(values(input), Optional.empty(), sink, sink(3, _ -> _ -> true));
        writer.assertBlocked(OPERATOR);
        writer.cancel();
        assertThat(sink.aborts.get()).isOne();
        // As in stock, so a sink can stop work that no one waits for
        assertThat(finish).isCancelled();
        assertThat(writer.driver().getMemoryUsage()).isZero();
    }

    private TestingExchangeDriver submit(EndpointFactory<Source> source, Optional<OperatorFactory> processor, TestingMergeSink mergeSink, EndpointFactory<Sink> output)
    {
        var writer = MergeWriterOperator.createOperatorFactory(
                2,
                new PlanNodeId("writer"),
                new PageSinkManager(CatalogServiceProvider.singleton(TEST_TABLE_HANDLE.catalogHandle(), new ConstantMergeSinkProvider(mergeSink))),
                mergeTarget(),
                Optional.empty(),
                processor.isPresent() ? ImmutableList.of(0, 1, 2, 3, 4) : ImmutableList.of(0, 1),
                TEST_SESSION);
        var operators = ImmutableList.<OperatorFactory>builder();
        processor.ifPresent(operators::add);
        return harness.submit(harness.newDriver(), source, operators.add(writer).build(), output, Optional.empty());
    }

    private record ConstantMergeSinkProvider(TestingMergeSink mergeSink)
            implements ConnectorPageSinkProvider
    {
        @Override
        public ConnectorPageSink createPageSink(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorOutputTableHandle outputTableHandle, Optional<ConnectorTableCredentials> tableCredentials, ConnectorPageSinkId pageSinkId)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ConnectorPageSink createPageSink(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorInsertTableHandle insertTableHandle, Optional<ConnectorTableCredentials> tableCredentials, ConnectorPageSinkId pageSinkId)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ConnectorMergeSink createMergeSink(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorMergeTableHandle mergeHandle, Optional<ConnectorTableCredentials> tableCredentials, ConnectorPageSinkId pageSinkId, MemoryContext memoryContext)
        {
            mergeSink.memoryContext = memoryContext;
            return mergeSink;
        }
    }

    // Reports memory for the pages it keeps, as a file writer does
    private static class TestingMergeSink
            implements ConnectorMergeSink
    {
        private final CompletableFuture<Collection<Slice>> finish;
        private final List<Page> pages = new CopyOnWriteArrayList<>();
        private final AtomicInteger aborts = new AtomicInteger();
        private MemoryContext memoryContext;
        private RuntimeException storeFailure;

        private TestingMergeSink(CompletableFuture<Collection<Slice>> finish)
        {
            this.finish = finish;
        }

        @Override
        public void storeMergedRows(Page page)
        {
            memoryContext.setBytes(SINK_BYTES);
            if (storeFailure != null) {
                throw storeFailure;
            }
            pages.add(page);
        }

        @Override
        public CompletableFuture<Collection<Slice>> finish()
        {
            return finish;
        }

        @Override
        public void abort()
        {
            aborts.incrementAndGet();
        }
    }
}
