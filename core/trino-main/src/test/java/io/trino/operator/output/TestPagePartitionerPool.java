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
package io.trino.operator.output;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.execution.StateMachine;
import io.trino.execution.buffer.BufferResult;
import io.trino.execution.buffer.BufferState;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.buffer.OutputBufferInfo;
import io.trino.execution.buffer.OutputBufferStatus;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.operator.BucketPartitionFunction;
import io.trino.operator.DriverContext;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.Operator;
import io.trino.operator.OperatorStats;
import io.trino.operator.PipelineContext;
import io.trino.operator.output.PartitionedOutputOperator.PartitionedOutputOperatorFactory;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingTaskContext;
import io.trino.type.BlockTypeOperators;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.threadsNamed;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPageUncompressedSizeInBytes;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestPagePartitionerPool
{
    private ScheduledExecutorService driverYieldExecutor;

    @BeforeAll
    public void setUp()
    {
        driverYieldExecutor = newScheduledThreadPool(0, threadsNamed("TestPagePartitionerPool-driver-yield-%s"));
    }

    @AfterAll
    public void destroy()
    {
        driverYieldExecutor.shutdown();
    }

    @Test
    public void testBuffersReusedAcrossSplits()
            throws Exception
    {
        Page split = new Page(createLongsBlock(1));
        // A page can fit one split, but not two.
        DataSize maxPageSize = DataSize.ofBytes(split.getSizeInBytes() + 1);

        OutputBufferMock outputBuffer = new OutputBufferMock();
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(maxPageSize, outputBuffer, memoryContext);

        assertThat(memoryContext.getBytes()).isEqualTo(0);
        // first split, too small for a flush
        long unusedPartitionerBytes = processSplitsConcurrently(factory, memoryContext, split);
        assertThat(outputBuffer.totalEnqueuedPageCount()).isEqualTo(0);
        long bufferedPartitionerBytes = memoryContext.getBytes();

        // second split makes the split partitioner buffer full so the split is flushed
        processSplitsConcurrently(factory, memoryContext, split);
        assertThat(outputBuffer.totalEnqueuedPageCount()).isEqualTo(1);
        long flushedPartitionerBytes = memoryContext.getBytes();
        // The serializer keeps a page buffer sized for the flushed page, which holds the rows of both splits.
        PageSerializer serializer = createTestingPagesSerdeFactory().createSerializer(Optional.empty());
        long unusedSerializerBytes = serializer.getRetainedSizeInBytes();
        serializer.serialize(new Page(createLongsBlock(1, 1)));
        long serializerPageBufferBytes = serializer.getRetainedSizeInBytes() - unusedSerializerBytes;
        // The flushed partitioner retains its page builder for reuse.
        assertThat(flushedPartitionerBytes).isGreaterThan(unusedPartitionerBytes + serializerPageBufferBytes);
        // The flushed rows are released.
        assertThat(bufferedPartitionerBytes + serializerPageBufferBytes).isGreaterThanOrEqualTo(flushedPartitionerBytes + split.getSizeInBytes());

        // One partitioner is reused and one is new. Neither flushes after a single split.
        long retainedBeforeInput = processSplitsConcurrently(factory, memoryContext, split, split);
        assertThat(retainedBeforeInput).isEqualTo(flushedPartitionerBytes + unusedPartitionerBytes);
        assertThat(outputBuffer.totalEnqueuedPageCount()).isEqualTo(1);
        // Only the reused partitioner's serializer keeps a page buffer.
        assertThat(memoryContext.getBytes() + serializerPageBufferBytes).isGreaterThanOrEqualTo(2 * (flushedPartitionerBytes + split.getSizeInBytes()));

        // another pair of splits should flush both buffers
        processSplitsConcurrently(factory, memoryContext, split, split);
        assertThat(outputBuffer.totalEnqueuedPageCount()).isEqualTo(3);
        assertThat(memoryContext.getBytes()).isEqualTo(2 * flushedPartitionerBytes);

        // max free buffers is set to 2 so 2 buffers are retained and the other 2 merge into them, filling both
        processSplitsConcurrently(factory, memoryContext, split, split, split, split);
        assertThat(outputBuffer.totalEnqueuedPageCount()).isEqualTo(5);
        assertThat(memoryContext.getBytes()).isEqualTo(2 * flushedPartitionerBytes);

        // another pair of splits stays buffered in the free partitioners
        processSplitsConcurrently(factory, memoryContext, split, split);
        assertThat(outputBuffer.totalEnqueuedPageCount()).isEqualTo(5);
        assertThat(memoryContext.getBytes()).isGreaterThanOrEqualTo(2 * (flushedPartitionerBytes + split.getSizeInBytes()));

        try (Operator operator = factory.createOperator(driverContext())) {
            // noMoreOperators keeps the free buffer while an operator is outstanding
            factory.noMoreOperators();
            assertThat(outputBuffer.totalEnqueuedPageCount()).isEqualTo(5);

            // the last operator merges its buffer into the free one, which fills and is flushed
            operator.finish();
            assertThat(outputBuffer.totalEnqueuedPageCount()).isEqualTo(6);
            assertThat(outputBuffer.totalEnqueuedPositionCount()).isEqualTo(12);
            // pool is closed, all operators are finished/flushed, the retained memory should be 0
            assertThat(memoryContext.getBytes()).isEqualTo(0);
        }
    }

    @Test
    public void testLastPartitionerFlushedAfterNoMoreOperators()
    {
        OutputBufferMock outputBuffer = new OutputBufferMock();
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(DataSize.of(1, MEGABYTE), outputBuffer, memoryContext);
        Operator operator = factory.createOperator(driverContext());
        factory.noMoreOperators();
        operator.addInput(new Page(createLongsBlock(1)));
        operator.finish();
        assertThat(outputBuffer.totalEnqueuedPositionCount()).isEqualTo(1);
        assertSerializerBytesReported(ImmutableList.of(operator), outputBuffer);
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testNoPartitionerKeptWhenPoolDisabled()
    {
        OutputBufferMock outputBuffer = new OutputBufferMock();
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(DataSize.of(1, MEGABYTE), outputBuffer, memoryContext, 0);
        List<Operator> operators = createOperators(factory, 2);
        factory.noMoreOperators();
        // the first operator flushes its rows while the second is outstanding
        operators.getFirst().addInput(new Page(createLongsBlock(1)));
        operators.getFirst().finish();
        assertThat(outputBuffer.totalEnqueuedPositionCount()).isEqualTo(1);

        operators.getLast().finish();
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testNoMoreOperatorsDuringMerge()
            throws Exception
    {
        Page split = new Page(createLongsBlock(1));
        // A page can fit one split, but not two.
        DataSize maxPageSize = DataSize.ofBytes(split.getSizeInBytes() + 1);
        CountDownLatch enqueueStarted = new CountDownLatch(1);
        CountDownLatch enqueueUnblocked = new CountDownLatch(1);
        OutputBufferMock outputBuffer = blockingOutputBuffer(enqueueStarted, enqueueUnblocked);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(maxPageSize, outputBuffer, memoryContext);
        List<Operator> operators = createOperators(factory, 3);
        for (Operator operator : operators) {
            operator.addInput(split);
        }
        // max free buffers is set to 2, so the first two operators fill the free partitioners
        operators.get(0).finish();
        operators.get(1).finish();

        ExecutorService executor = newSingleThreadExecutor(threadsNamed("TestPagePartitionerPool-merge-%s"));
        try {
            // the last operator merges into a free partitioner, which fills and blocks on enqueue
            Future<?> merged = executor.submit(operators.get(2)::finish);
            assertThat(enqueueStarted.await(10, SECONDS)).isTrue();
            factory.noMoreOperators();
            enqueueUnblocked.countDown();
            merged.get(10, SECONDS);
        }
        finally {
            enqueueUnblocked.countDown();
            executor.shutdownNow();
        }
        assertThat(outputBuffer.totalEnqueuedPositionCount()).isEqualTo(3);
        assertSerializerBytesReported(operators, outputBuffer);
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testMergedPartitionerClosedWhenFreePartitionersFull()
            throws Exception
    {
        Page split = new Page(createLongsBlock(1));
        // A page can fit one split, but not two.
        DataSize maxPageSize = DataSize.ofBytes(split.getSizeInBytes() + 1);
        AggregatedMemoryContext referenceMemoryContext = newSimpleAggregatedMemoryContext();
        processSplitsConcurrently(createFactory(maxPageSize, new OutputBufferMock(), referenceMemoryContext), referenceMemoryContext, split);
        long bufferedPartitionerBytes = referenceMemoryContext.getBytes();

        CountDownLatch enqueueStarted = new CountDownLatch(1);
        CountDownLatch enqueueUnblocked = new CountDownLatch(1);
        OutputBufferMock outputBuffer = blockingOutputBuffer(enqueueStarted, enqueueUnblocked);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(maxPageSize, outputBuffer, memoryContext);
        List<Operator> operators = createOperators(factory, 4);
        for (Operator operator : operators) {
            operator.addInput(split);
        }
        // the third operator also buffers a row of partition 0, which stays in the merged partitioner until it is closed
        operators.get(2).addInput(new Page(createLongsBlock(-1)));
        // max free buffers is set to 2, so the first two operators fill the free partitioners
        operators.get(0).finish();
        operators.get(1).finish();

        ExecutorService executor = newSingleThreadExecutor(threadsNamed("TestPagePartitionerPool-merge-%s"));
        try {
            // the third operator merges into a free partitioner, which fills and blocks on enqueue
            Future<?> merged = executor.submit(operators.get(2)::finish);
            assertThat(enqueueStarted.await(10, SECONDS)).isTrue();
            // the fourth operator takes the free slot left by the merge
            operators.get(3).finish();
            enqueueUnblocked.countDown();
            merged.get(10, SECONDS);
        }
        finally {
            enqueueUnblocked.countDown();
            executor.shutdownNow();
        }
        // the merged partitioner is closed, so only the two buffered partitioners stay free
        assertThat(memoryContext.getBytes()).isEqualTo(2 * bufferedPartitionerBytes);

        // the pool flushes the free partitioners when it closes
        factory.noMoreOperators();
        assertThat(outputBuffer.totalEnqueuedPositionCount()).isEqualTo(5);
        assertSerializerBytesReported(operators, outputBuffer);
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testMergedPartitionerClosedWhenFreePartitionersFullAfterNoMoreOperators()
            throws Exception
    {
        Page split = new Page(createLongsBlock(1));
        // A page can fit one split, but not two.
        DataSize maxPageSize = DataSize.ofBytes(split.getSizeInBytes() + 1);
        // one buffered free partitioner and one outstanding operator
        AggregatedMemoryContext referenceMemoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory referenceFactory = createFactory(maxPageSize, new OutputBufferMock(), referenceMemoryContext, 1);
        List<Operator> referenceOperators = createOperators(referenceFactory, 2);
        referenceFactory.noMoreOperators();
        referenceOperators.getFirst().addInput(split);
        referenceOperators.getFirst().finish();
        long expectedBytes = referenceMemoryContext.getBytes();

        CountDownLatch enqueueStarted = new CountDownLatch(1);
        CountDownLatch enqueueUnblocked = new CountDownLatch(1);
        OutputBufferMock outputBuffer = blockingOutputBuffer(enqueueStarted, enqueueUnblocked);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(maxPageSize, outputBuffer, memoryContext, 1);
        List<Operator> operators = createOperators(factory, 4);
        factory.noMoreOperators();
        for (Operator operator : operators.subList(0, 3)) {
            operator.addInput(split);
        }
        operators.get(0).finish();

        ExecutorService executor = newSingleThreadExecutor(threadsNamed("TestPagePartitionerPool-merge-%s"));
        try {
            // the second operator merges into the free partitioner, which fills and blocks on enqueue
            Future<?> merged = executor.submit(operators.get(1)::finish);
            assertThat(enqueueStarted.await(10, SECONDS)).isTrue();
            // the third operator finds no free partitioner and stays in the pool
            operators.get(2).finish();
            enqueueUnblocked.countDown();
            merged.get(10, SECONDS);
        }
        finally {
            enqueueUnblocked.countDown();
            executor.shutdownNow();
        }
        // the merged partitioner is closed, so only the third operator's partitioner stays free
        assertThat(memoryContext.getBytes()).isEqualTo(expectedBytes);

        // the last operator flushes the buffered rows of the free partitioner
        operators.get(3).finish();
        assertThat(outputBuffer.totalEnqueuedPositionCount()).isEqualTo(3);
        assertSerializerBytesReported(operators, outputBuffer);
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testOutputSizeCountedOnceAfterMerge()
    {
        Page split = new Page(createLongsBlock(1));
        // A page can fit two splits, but not three.
        DataSize maxPageSize = DataSize.ofBytes(2 * split.getSizeInBytes() + 1);
        OutputBufferMock outputBuffer = new OutputBufferMock();
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(maxPageSize, outputBuffer, memoryContext, 1);

        // max free buffers is set to 1, so the second operator merges into the free partitioner
        List<Operator> operators = new ArrayList<>(createOperators(factory, 2));
        for (Operator operator : operators) {
            operator.addInput(split);
            operator.finish();
        }
        // the third operator reuses the merged partitioner and fills a page
        Operator reusingOperator = factory.createOperator(driverContext());
        operators.add(reusingOperator);
        reusingOperator.addInput(split);
        reusingOperator.finish();
        factory.noMoreOperators();

        assertThat(outputBuffer.totalEnqueuedPositionCount()).isEqualTo(3);
        assertThat(totalOutputDataSize(operators)).isEqualTo(3 * split.getSizeInBytes());
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testOutputSizeCountedOnceWhenMergeFillsPage()
    {
        Page split = new Page(createLongsBlock(1));
        // A page can fit one split, but not two.
        DataSize maxPageSize = DataSize.ofBytes(split.getSizeInBytes() + 1);
        OutputBufferMock outputBuffer = new OutputBufferMock();
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(maxPageSize, outputBuffer, memoryContext, 1);

        // max free buffers is set to 1, so the second operator merges into the free partitioner and fills a page
        List<Operator> operators = createOperators(factory, 2);
        // the second operator also flushes a page of its own before it merges
        operators.get(1).addInput(split);
        operators.get(1).addInput(split);
        for (Operator operator : operators) {
            operator.addInput(split);
            operator.finish();
        }
        assertThat(outputBuffer.totalEnqueuedPositionCount()).isEqualTo(4);
        factory.noMoreOperators();

        assertThat(totalOutputDataSize(operators)).isEqualTo(4 * split.getSizeInBytes());
        assertSerializerBytesReported(operators, outputBuffer);
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testRunLengthEncodedBuffersMerged()
    {
        List<Long> values = new ArrayList<>();
        OutputBufferMock outputBuffer = recordingOutputBuffer(values);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(DataSize.of(1, MEGABYTE), outputBuffer, memoryContext);
        List<Operator> operators = createOperators(factory, 3);
        factory.noMoreOperators();

        // the second run extends the first and the third has a different value
        long[] runValues = {7, 7, 8};
        for (int i = 0; i < operators.size(); i++) {
            operators.get(i).addInput(new Page(RunLengthEncodedBlock.create(createLongsBlock(runValues[i]), 2)));
            operators.get(i).finish();
        }
        assertThat(outputBuffer.totalEnqueuedPageCount()).isEqualTo(1);
        assertThat(values).containsExactly(7L, 7L, 7L, 7L, 8L, 8L);
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testSmallerBufferMergedIntoLarger()
    {
        List<Long> values = new ArrayList<>();
        OutputBufferMock outputBuffer = recordingOutputBuffer(values);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(DataSize.of(1, MEGABYTE), outputBuffer, memoryContext, 1);
        List<Operator> operators = createOperators(factory, 2);

        Page smallPage = new Page(createLongsBlock(1));
        Page largePage = new Page(createLongsBlock(2, 3));
        operators.get(0).addInput(smallPage);
        operators.get(0).finish();
        // max free buffers is set to 1, so the second operator merges with the free partitioner
        operators.get(1).addInput(largePage);
        operators.get(1).finish();
        factory.noMoreOperators();

        assertThat(outputBuffer.totalEnqueuedPageCount()).isEqualTo(1);
        assertThat(values).containsExactly(2L, 3L, 1L);
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testMemoryReleasedOnFailure()
    {
        Page split = new Page(createLongsBlock(1));
        // A page can fit one split, but not two.
        DataSize maxPageSize = DataSize.ofBytes(split.getSizeInBytes() + 1);
        RuntimeException exception = new RuntimeException();
        OutputBufferMock outputBuffer = failingOutputBuffer(exception);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(maxPageSize, outputBuffer, memoryContext);

        long initialRetainedBytesOneOperator = processSplitsConcurrently(factory, memoryContext, split);
        assertThat(memoryContext.getBytes()).isGreaterThanOrEqualTo(initialRetainedBytesOneOperator + split.getSizeInBytes());

        assertThatThrownBy(factory::noMoreOperators).isEqualTo(exception);
        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }

    @Test
    public void testMemoryReleasedOnReleaseFailure()
    {
        RuntimeException exception = new RuntimeException();
        OutputBufferMock outputBuffer = failingOutputBuffer(exception);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(DataSize.of(1, MEGABYTE), outputBuffer, memoryContext);
        Operator operator = factory.createOperator(driverContext());
        // repeated dictionary ids make release flush the buffered page
        operator.addInput(new Page(DictionaryBlock.create(4, createLongsBlock(0, 1), new int[] {0, 1, 0, 1})));
        assertThat(memoryContext.getBytes()).isPositive();

        assertThatThrownBy(operator::finish).isSameAs(exception);
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testMemoryReleasedOnFlushFailureWhenPoolDisabled()
    {
        RuntimeException exception = new RuntimeException();
        OutputBufferMock outputBuffer = failingOutputBuffer(exception);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(DataSize.of(1, MEGABYTE), outputBuffer, memoryContext, 0);
        Operator operator = factory.createOperator(driverContext());
        operator.addInput(new Page(createLongsBlock(1)));
        assertThat(memoryContext.getBytes()).isPositive();

        // the released partitioner flushes its rows and fails, and closing it again after the failure adds no exception
        assertThatThrownBy(operator::finish)
                .isSameAs(exception)
                .hasNoSuppressedExceptions();
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testMemoryReleasedOnReleaseFailureAfterNoMoreOperators()
    {
        RuntimeException exception = new RuntimeException();
        OutputBufferMock outputBuffer = failingOutputBuffer(exception);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(DataSize.of(1, MEGABYTE), outputBuffer, memoryContext);
        List<Operator> operators = createOperators(factory, 2);
        factory.noMoreOperators();

        // the first operator's buffer stays in the pool until the last operator is released
        operators.getFirst().addInput(new Page(createLongsBlock(0)));
        operators.getFirst().finish();
        assertThat(memoryContext.getBytes()).isPositive();

        // repeated dictionary ids make release flush the buffered page
        Operator operator = operators.getLast();
        operator.addInput(new Page(DictionaryBlock.create(4, createLongsBlock(0, 1), new int[] {0, 1, 0, 1})));
        assertThatThrownBy(operator::finish).isSameAs(exception);
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testMemoryReleasedOnMergeFailure()
    {
        Page split = new Page(createLongsBlock(1));
        // A page can fit one split, but not two.
        DataSize maxPageSize = DataSize.ofBytes(split.getSizeInBytes() + 1);
        RuntimeException exception = new RuntimeException();
        OutputBufferMock outputBuffer = failingOutputBuffer(exception);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        PartitionedOutputOperatorFactory factory = createFactory(maxPageSize, outputBuffer, memoryContext);
        List<Operator> operators = createOperators(factory, 3);
        // max free buffers is set to 2, so the first two operators fill the free partitioners
        operators.get(0).addInput(split);
        operators.get(0).finish();
        operators.get(1).addInput(split);
        operators.get(1).finish();
        factory.noMoreOperators();

        // merging the last buffer fills a free partitioner, whose flush fails
        operators.get(2).addInput(split);
        assertThatThrownBy(operators.get(2)::finish).isSameAs(exception);
        assertThat(memoryContext.getBytes()).isZero();
    }

    private static PartitionedOutputOperatorFactory createFactory(DataSize maxPageSize, OutputBufferMock outputBuffer, AggregatedMemoryContext memoryContext)
    {
        return createFactory(maxPageSize, outputBuffer, memoryContext, 2);
    }

    private static PartitionedOutputOperatorFactory createFactory(DataSize maxPageSize, OutputBufferMock outputBuffer, AggregatedMemoryContext memoryContext, int poolSize)
    {
        // Negative values go to partition 0, which otherwise stays unused across checkouts.
        BucketPartitionFunction partitionFunction = new BucketPartitionFunction((page, position) -> BIGINT.getLong(page.getBlock(0), position) < 0 ? 0 : 1, new int[] {0, 1});
        return new PartitionedOutputOperatorFactory(
                0,
                new PlanNodeId("0"),
                ImmutableList.of(BIGINT),
                Function.identity(),
                partitionFunction,
                ImmutableList.of(0),
                ImmutableList.of(),
                false,
                OptionalInt.empty(),
                outputBuffer,
                createTestingPagesSerdeFactory(),
                DataSize.ofBytes(maxPageSize.toBytes() * partitionFunction.partitionCount()),
                new PositionsAppenderFactory(new BlockTypeOperators()),
                Optional.empty(),
                memoryContext,
                poolSize,
                Optional.empty(),
                new NullSafeHashCompiler(new TypeOperators()));
    }

    private long processSplitsConcurrently(PartitionedOutputOperatorFactory factory, AggregatedMemoryContext memoryContext, Page... splits)
    {
        List<Operator> operators = Stream.of(splits)
                .map(_ -> factory.createOperator(driverContext()))
                .collect(toImmutableList());

        long initialRetainedBytes = memoryContext.getBytes();
        for (int i = 0; i < operators.size(); i++) {
            operators.get(i).addInput(splits[i]);
        }
        operators.forEach(Operator::finish);
        return initialRetainedBytes;
    }

    private List<Operator> createOperators(PartitionedOutputOperatorFactory factory, int count)
    {
        // the operators run in drivers of one pipeline, which reports the metrics shared by its operators once
        PipelineContext pipelineContext = pipelineContext();
        return IntStream.range(0, count)
                .mapToObj(_ -> factory.createOperator(pipelineContext.addDriverContext()))
                .collect(toImmutableList());
    }

    private static long totalOutputDataSize(List<Operator> operators)
    {
        long outputDataSize = 0;
        for (Operator operator : operators) {
            outputDataSize += operator.getOperatorContext().getOutputDataSize();
        }
        return outputDataSize;
    }

    private static void assertSerializerBytesReported(List<Operator> operators, OutputBufferMock outputBuffer)
    {
        PipelineContext pipelineContext = getOnlyElement(operators.stream()
                .map(operator -> operator.getOperatorContext().getDriverContext().getPipelineContext())
                .collect(toImmutableSet()));
        // the operators report the pages they write, and the pipeline metrics report the pages the pool writes when it closes
        OperatorStats operatorStats = getOnlyElement(pipelineContext.getPipelineStats().getOperatorSummaries());
        // the pages are not compressed, so the serializer output bytes equal its input bytes
        LongCount expectedBytes = new LongCount(outputBuffer.totalEnqueuedUncompressedBytes());
        assertThat(operatorStats.getMetrics().mergeWith(operatorStats.getPipelineMetrics()).getMetrics())
                .containsEntry("exchangeSerializerInputBytes", expectedBytes)
                .containsEntry("exchangeSerializerOutputBytes", expectedBytes);
    }

    private DriverContext driverContext()
    {
        return pipelineContext().addDriverContext();
    }

    private PipelineContext pipelineContext()
    {
        return TestingTaskContext.builder(directExecutor(), driverYieldExecutor, TEST_SESSION)
                .build()
                .addPipelineContext(0, true, true, false);
    }

    private static OutputBufferMock failingOutputBuffer(RuntimeException exception)
    {
        return new OutputBufferMock()
        {
            @Override
            public void enqueue(int partition, List<Slice> pages)
            {
                throw exception;
            }
        };
    }

    private static OutputBufferMock blockingOutputBuffer(CountDownLatch enqueueStarted, CountDownLatch enqueueUnblocked)
    {
        return new OutputBufferMock()
        {
            @Override
            public void enqueue(int partition, List<Slice> pages)
            {
                enqueueStarted.countDown();
                assertThat(awaitUninterruptibly(enqueueUnblocked, 10, SECONDS)).isTrue();
                super.enqueue(partition, pages);
            }
        };
    }

    private static OutputBufferMock recordingOutputBuffer(List<Long> values)
    {
        PageDeserializer deserializer = createTestingPagesSerdeFactory().createDeserializer(Optional.empty());
        return new OutputBufferMock()
        {
            @Override
            public void enqueue(int partition, List<Slice> pages)
            {
                super.enqueue(partition, pages);
                for (Slice page : pages) {
                    Block block = deserializer.deserialize(page).getBlock(0);
                    for (int position = 0; position < block.getPositionCount(); position++) {
                        values.add(BIGINT.getLong(block, position));
                    }
                }
            }
        };
    }

    private static class OutputBufferMock
            implements OutputBuffer
    {
        Map<Integer, Integer> partitionBufferPages = new HashMap<>();
        private int enqueuedPositionCount;
        private long enqueuedUncompressedBytes;

        @Override
        public boolean usesExternalStorage()
        {
            return false;
        }

        public synchronized int totalEnqueuedPageCount()
        {
            return partitionBufferPages.values().stream().mapToInt(Integer::intValue).sum();
        }

        public synchronized int totalEnqueuedPositionCount()
        {
            return enqueuedPositionCount;
        }

        public synchronized long totalEnqueuedUncompressedBytes()
        {
            return enqueuedUncompressedBytes;
        }

        @Override
        public synchronized void enqueue(int partition, List<Slice> pages)
        {
            partitionBufferPages.compute(partition, (_, value) -> value == null ? pages.size() : value + pages.size());
            for (Slice page : pages) {
                enqueuedPositionCount += getSerializedPagePositionCount(page);
                enqueuedUncompressedBytes += getSerializedPageUncompressedSizeInBytes(page);
            }
        }

        @Override
        public OutputBufferInfo getInfo()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public OutputBufferInfo getSummarizedInfo()
        {
            return getInfo().summarize();
        }

        @Override
        public BufferState getState()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public double getUtilization()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public OutputBufferStatus getStatus()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addStateChangeListener(StateMachine.StateChangeListener<BufferState> stateChangeListener)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setOutputBuffers(OutputBuffers newOutputBuffers)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ListenableFuture<BufferResult> get(OutputBufferId bufferId, long token, DataSize maxSize)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ListenableFuture<BufferResult> readAhead(OutputBufferId bufferId, long readerId, long sequenceId, long maxBytes)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void acknowledge(OutputBufferId bufferId, long token)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void destroy(OutputBufferId bufferId)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ListenableFuture<Void> isFull()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void enqueue(List<Slice> pages)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setNoMorePages()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void destroy()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void abort()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getPeakMemoryUsage()
        {
            return 0;
        }

        @Override
        public Optional<Throwable> getFailureCause()
        {
            throw new UnsupportedOperationException();
        }
    }
}
