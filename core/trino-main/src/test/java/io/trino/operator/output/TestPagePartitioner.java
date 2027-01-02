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
import com.google.common.collect.LinkedListMultimap;
import com.google.common.collect.Multimap;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.execution.OutputSkewReport;
import io.trino.execution.SaltedKeys;
import io.trino.execution.SaltedKeys.SaltedKey;
import io.trino.execution.StageId;
import io.trino.execution.StateMachine;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.BufferResult;
import io.trino.execution.buffer.BufferState;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.buffer.OutputBufferInfo;
import io.trino.execution.buffer.OutputBufferStatus;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.MemoryReservationHandler;
import io.trino.operator.BucketPartitionFunction;
import io.trino.operator.DriverContext;
import io.trino.operator.InterpretedHashGenerator;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OperatorContext;
import io.trino.operator.OperatorFactory;
import io.trino.operator.OutputFactory;
import io.trino.operator.PartitionFunction;
import io.trino.operator.PipelineContext;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.RuntimeConstraintWiringContext;
import io.trino.operator.TaskRuntimeConstraintManager;
import io.trino.operator.output.PartitionedOutputOperator.PartitionedOutputOperatorFactory;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.metrics.Metric;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.HashBucketFunction;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintProtocol;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshotReference;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintUpdateBatch;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder;
import io.trino.testing.TestingTaskContext;
import io.trino.testing.services.junit.SequentialMethods;
import io.trino.type.BlockTypeOperators;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.net.URI;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.BLOOM_DYNAMIC_FILTERING_WAIT_TIMEOUT;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createLongDictionaryBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRandomBlockForType;
import static io.trino.block.BlockAssertions.createRepeatedValuesBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.buffer.PageSplitterUtil.splitAndSerializePage;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.InterpretedHashGenerator.createPagePrefixHashGenerator;
import static io.trino.operator.output.AppliedBloomFilter.PUBLISH_ROWS;
import static io.trino.operator.output.BloomFilterStats.BYTES_DROPPED;
import static io.trino.operator.output.BloomFilterStats.PARTITIONS_SHORT_CIRCUITED;
import static io.trino.operator.output.BloomFilterStats.REHASHED_ROWS;
import static io.trino.operator.output.BloomFilterStats.ROWS_DROPPED;
import static io.trino.operator.output.BloomFilterStats.ROWS_TESTED;
import static io.trino.operator.output.BloomFilterStats.STATE_PREFIX;
import static io.trino.operator.output.BloomFilterStats.WAITING_DRIVERS;
import static io.trino.operator.output.BloomFilterStats.WAIT_TIMEOUTS;
import static io.trino.operator.output.TestPagePartitioner.PagePartitionerBuilder.POSITIONS_APPENDER_FACTORY;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static io.trino.sql.planner.SystemPartitioningHandle.SystemPartitionFunction.HASH;
import static io.trino.sql.planner.SystemPartitioningHandle.SystemPartitionFunction.ROUND_ROBIN;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.DISABLED;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.type.IpAddressType.IPADDRESS;
import static java.lang.Math.max;
import static java.lang.Math.toIntExact;
import static java.util.Collections.nCopies;
import static java.util.Collections.unmodifiableList;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
@SequentialMethods
public class TestPagePartitioner
{
    private static final DataSize MAX_MEMORY = DataSize.of(50, MEGABYTE);
    private static final DataSize PARTITION_MAX_MEMORY = DataSize.of(5, MEGABYTE);

    private static final int POSITIONS_PER_PAGE = 8;
    private static final int PARTITION_COUNT = 2;
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(new TypeOperators());
    private static final RuntimeConstraintRequest BLOOM_REQUEST = RuntimeConstraintRequest.bloomFilter(new PlanNodeId("join"), ImmutableList.of(0));

    private static final PagesSerdeFactory PAGES_SERDE_FACTORY = createTestingPagesSerdeFactory();
    private static final PageDeserializer PAGE_DESERIALIZER = PAGES_SERDE_FACTORY.createDeserializer(Optional.empty());

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-executor-%s"));
    private final ScheduledExecutorService scheduledExecutor = newScheduledThreadPool(1, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));

    @AfterAll
    public void tearDownClass()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @Test
    public void testOutputForEmptyPage()
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner multiPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT).build();
        Page page = new Page(createLongsBlock(ImmutableList.of()));

        multiPartitionPartitioner.partitionPage(page, operatorContext());
        multiPartitionPartitioner.close();

        List<Object> partitioned = readLongs(outputBuffer.getEnqueuedDeserialized(), 0);
        assertThat(partitioned).isEmpty();
        outputBuffer.clear();

        PagePartitioner singlePartitionPartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        singlePartitionPartitioner.partitionPage(page, operatorContext());
        singlePartitionPartitioner.close();
        List<Object> singlePartitionResult = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(singlePartitionResult).isEmpty();
    }

    private OperatorContext operatorContext()
    {
        return new DriverContextBuilder(executor, scheduledExecutor).buildDriverContext()
                .addOperatorContext(0, new PlanNodeId("plan-node-0"), PartitionedOutputOperator.class.getSimpleName());
    }

    @Test
    public void testOutputEqualsInput()
    {
        testOutputEqualsInput(PartitioningMode.ROW_WISE);
        testOutputEqualsInput(PartitioningMode.COLUMNAR);
    }

    private void testOutputEqualsInput(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();

        PagePartitioner multiPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT).build();
        Page page = new Page(createLongSequenceBlock(0, POSITIONS_PER_PAGE));
        List<Object> expected = readLongs(Stream.of(page), 0);

        processPages(multiPartitionPartitioner, partitioningMode, page);

        List<Object> partitioned = readLongs(outputBuffer.getEnqueuedDeserialized(), 0);
        assertEqualsIgnoreOrder(partitioned, expected); // order is different due to 2 partitions joined
        outputBuffer.clear();

        PagePartitioner singlePartitionPartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        singlePartitionPartitioner.partitionPage(page, operatorContext());
        singlePartitionPartitioner.close();
        List<Object> singlePartitionResult = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(singlePartitionResult).containsExactlyElementsOf(expected);
    }

    @Test
    public void testOutputForPageWithNoBlockPartitionFunction()
    {
        testOutputForPageWithNoBlockPartitionFunction(PartitioningMode.ROW_WISE);
        testOutputForPageWithNoBlockPartitionFunction(PartitioningMode.COLUMNAR);
    }

    private void testOutputForPageWithNoBlockPartitionFunction(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();

        PagePartitioner pagePartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionFunction(new BucketPartitionFunction(
                        ROUND_ROBIN.createBucketFunction(null, PARTITION_COUNT, null),
                        IntStream.range(0, PARTITION_COUNT).toArray()))
                .withPartitionChannels(ImmutableList.of())
                .build();
        Page page = new Page(createLongSequenceBlock(0, POSITIONS_PER_PAGE));

        processPages(pagePartitioner, partitioningMode, page);

        List<Object> partition0 = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(partition0).containsExactly(0L, 2L, 4L, 6L);
        List<Object> partition1 = readLongs(outputBuffer.getEnqueuedDeserialized(1), 0);
        assertThat(partition1).containsExactly(1L, 3L, 5L, 7L);
    }

    @Test
    public void testOutputForMultipleSimplePages()
    {
        testOutputForMultipleSimplePages(PartitioningMode.ROW_WISE);
        testOutputForMultipleSimplePages(PartitioningMode.COLUMNAR);
    }

    private void testOutputForMultipleSimplePages(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();

        PagePartitioner multiPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT).build();
        Page page1 = new Page(createLongsBlock(1, 2));
        Page page2 = new Page(createLongsBlock(4, 3));
        Page page3 = new Page(createLongsBlock(5, 6));
        List<Object> expected = readLongs(Stream.of(page1, page2, page3), 0);

        processPages(multiPartitionPartitioner, partitioningMode, page1, page2, page3);

        PageSerializer serializer = PAGES_SERDE_FACTORY.createSerializer(Optional.empty());
        assertThat(outputBuffer.getEnqueued()).containsExactly(
                serializer.serialize(new Page(createLongsBlock(2, 4, 6))),
                serializer.serialize(new Page(createLongsBlock(1, 3, 5))));
        outputBuffer.clear();

        PagePartitioner singlePartitionPartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        OperatorContext operatorContext = operatorContext();
        singlePartitionPartitioner.partitionPage(page1, operatorContext);
        singlePartitionPartitioner.partitionPage(page2, operatorContext);
        singlePartitionPartitioner.partitionPage(page3, operatorContext);
        singlePartitionPartitioner.close();
        List<Object> singlePartitionResult = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(singlePartitionResult).containsExactlyElementsOf(expected);
    }

    @Test
    public void testOutputForManyPartitions()
    {
        testOutputForManyPartitions(PartitioningMode.ROW_WISE);
        testOutputForManyPartitions(PartitioningMode.COLUMNAR);
    }

    private void testOutputForManyPartitions(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();

        // with more partitions than the lane threshold, every row still reaches its partition, also from a second, smaller
        // page that reuses the scratch of the first
        int manyPartitionCount = 17;
        int firstPageRowCount = 40;
        int rowCount = firstPageRowCount + 36;
        PagePartitioner manyPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionFunction(new SumModuloPartitionFunction(manyPartitionCount, 0))
                .build();
        processPages(
                manyPartitionPartitioner,
                partitioningMode,
                new Page(createLongSequenceBlock(0, firstPageRowCount)),
                new Page(createLongSequenceBlock(firstPageRowCount, rowCount)));
        for (int partition = 0; partition < manyPartitionCount; partition++) {
            assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(partition), 0))
                    .containsExactlyElementsOf(LongStream.iterate(partition, value -> value < rowCount, value -> value + manyPartitionCount).boxed().toList());
        }
    }

    @Test
    public void testOutputForPrecomputedPartitions()
    {
        int positionCount = 40;
        InterpretedHashGenerator generator = createPagePrefixHashGenerator(ImmutableList.of(BIGINT), new NullSafeHashCompiler(new TypeOperators()));
        Page page = new Page(createLongSequenceBlock(0, positionCount));
        // a single partition takes the positions as they are, without sorting them by partition
        for (int partitionCount : ImmutableList.of(1, 3)) {
            BucketPartitionFunction partitionFunction = new BucketPartitionFunction(new HashBucketFunction(generator, partitionCount), IntStream.range(0, partitionCount).toArray());

            // the system hash partitioning returns the raw hash of each row with the partition it derives
            assertThat(partitionFunction.hasRawHashes()).isTrue();
            int[] partitions = new int[positionCount];
            long[] rawHashes = new long[positionCount];
            partitionFunction.getPartitions(page, 0, positionCount, partitions, rawHashes);
            long[] expectedRawHashes = new long[positionCount];
            generator.hash(page, 0, positionCount, expectedRawHashes);
            assertThat(rawHashes).containsExactly(expectedRawHashes);
            int[] expectedPartitions = new int[positionCount];
            partitionFunction.getPartitions(page, 0, positionCount, expectedPartitions);
            assertThat(partitions).containsExactly(expectedPartitions);

            // every position with its precomputed partition goes where partitioning the page sends it
            TestOutputBuffer expectedBuffer = new TestOutputBuffer();
            PagePartitioner stockPartitioner = pagePartitioner(expectedBuffer, BIGINT).withPartitionFunction(partitionFunction).build();
            stockPartitioner.partitionPage(page, operatorContext());
            stockPartitioner.close();
            TestOutputBuffer outputBuffer = new TestOutputBuffer();
            PagePartitioner precomputedPartitioner = pagePartitioner(outputBuffer, BIGINT).withPartitionFunction(partitionFunction).build();
            precomputedPartitioner.partitionPositions(page, IntStream.range(0, positionCount).toArray(), partitions, positionCount, operatorContext());
            precomputedPartitioner.close();
            for (int partition = 0; partition < partitionCount; partition++) {
                assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(partition), 0))
                        .containsExactlyElementsOf(readLongs(expectedBuffer.getEnqueuedDeserialized(partition), 0));
            }

            // a caller that drops rows passes only the positions it keeps: none, few, appended row by row, and many
            for (int keptCount : ImmutableList.of(0, 3, 20)) {
                int[] keptPositions = IntStream.range(0, positionCount).filter(position -> position % 2 == 0).limit(keptCount).toArray();
                int[] keptPartitions = IntStream.of(keptPositions).map(position -> partitions[position]).toArray();
                TestOutputBuffer keptBuffer = new TestOutputBuffer();
                PagePartitioner keptPartitioner = pagePartitioner(keptBuffer, BIGINT).withPartitionFunction(partitionFunction).build();
                keptPartitioner.partitionPositions(page, keptPositions, keptPartitions, keptCount, operatorContext());
                keptPartitioner.close();
                for (int partition = 0; partition < partitionCount; partition++) {
                    int target = partition;
                    assertThat(readLongs(keptBuffer.getEnqueuedDeserialized(partition), 0))
                            .containsExactlyElementsOf(IntStream.of(keptPositions).filter(position -> partitions[position] == target).mapToLong(position -> position).boxed().toList());
                }
            }
        }
    }

    @Test
    public void testOutputForSimplePageWithReplication()
    {
        testOutputForSimplePageWithReplication(PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithReplication(PartitioningMode.COLUMNAR);
    }

    private void testOutputForSimplePageWithReplication(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner multiPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT).replicate().build();
        Page page = new Page(createLongsBlock(0L, 1L, 2L, 3L, null));

        processPages(multiPartitionPartitioner, partitioningMode, page);

        List<Object> partition0 = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(partition0).containsExactly(0L, 2L, null);
        List<Object> partition1 = readLongs(outputBuffer.getEnqueuedDeserialized(1), 0);
        assertThat(partition1).containsExactly(0L, 1L, 3L); // position 0 copied to all partitions
        outputBuffer.clear();

        PagePartitioner singlePartitionPartitioner = pagePartitioner(outputBuffer, BIGINT)
                .replicate()
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        singlePartitionPartitioner.partitionPage(page, operatorContext());
        singlePartitionPartitioner.close();
        List<Object> singlePartitionResult = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(singlePartitionResult).containsExactly(0L, 1L, 2L, 3L, null);
    }

    @Test
    public void testOutputForSimplePageWithNullChannel()
    {
        testOutputForSimplePageWithNullChannel(PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithNullChannel(PartitioningMode.COLUMNAR);
    }

    private void testOutputForSimplePageWithNullChannel(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner multiPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT).withNullChannel(0).build();
        Page page = new Page(createLongsBlock(0L, 1L, 2L, 3L, null));

        processPages(multiPartitionPartitioner, partitioningMode, page);

        List<Object> partition0 = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(partition0).containsExactlyInAnyOrder(0L, 2L, null);
        List<Object> partition1 = readLongs(outputBuffer.getEnqueuedDeserialized(1), 0);
        assertThat(partition1).containsExactlyInAnyOrder(1L, 3L, null); // null copied to all partitions
        outputBuffer.clear();

        // null-aware distribution replicates the first row as well as the nulls
        PagePartitioner replicatingPartitioner = pagePartitioner(outputBuffer, BIGINT).replicate().withNullChannel(0).build();
        processPages(replicatingPartitioner, partitioningMode, new Page(createLongsBlock(0L, null, 1L, 2L, null, 3L)));
        assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(0), 0)).containsExactlyInAnyOrder(0L, null, 2L, null);
        assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(1), 0)).containsExactlyInAnyOrder(0L, null, 1L, null, 3L);
        outputBuffer.clear();

        // a page whose rows are all null goes whole to every partition
        PagePartitioner allNullPartitioner = pagePartitioner(outputBuffer, BIGINT).withNullChannel(0).build();
        processPages(allNullPartitioner, partitioningMode, new Page(createLongsBlock((Long) null, null, null)));
        assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(0), 0)).containsExactly(null, null, null);
        assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(1), 0)).containsExactly(null, null, null);
        outputBuffer.clear();

        PagePartitioner singlePartitionPartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withNullChannel(0)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        singlePartitionPartitioner.partitionPage(page, operatorContext());
        singlePartitionPartitioner.close();
        List<Object> singlePartitionResult = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(singlePartitionResult).containsExactly(0L, 1L, 2L, 3L, null);
    }

    @Test
    public void testOutputForSimplePageWithPartitionConstant()
    {
        testOutputForSimplePageWithPartitionConstant(PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithPartitionConstant(PartitioningMode.COLUMNAR);
    }

    private void testOutputForSimplePageWithPartitionConstant(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner multiPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionConstants(ImmutableList.of(Optional.of(new NullableValue(BIGINT, 1L))))
                .withPartitionChannels(-1)
                .build();
        Page page = new Page(createLongsBlock(0L, 1L, 2L, 3L, null));
        List<Object> allValues = readLongs(Stream.of(page), 0);

        processPages(multiPartitionPartitioner, partitioningMode, page);

        List<Object> partition0 = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(partition0).isEmpty();
        List<Object> partition1 = readLongs(outputBuffer.getEnqueuedDeserialized(1), 0);
        assertThat(partition1).containsExactlyElementsOf(allValues);
        outputBuffer.clear();

        PagePartitioner singlePartitionPartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionConstants(ImmutableList.of(Optional.of(new NullableValue(BIGINT, 1L))))
                .withPartitionChannels(-1)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        singlePartitionPartitioner.partitionPage(page, operatorContext());
        singlePartitionPartitioner.close();
        List<Object> singlePartitionResult = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(singlePartitionResult).containsExactlyElementsOf(allValues);
    }

    @Test
    public void testOutputForSimplePageWithPartitionConstantAndHashBlock()
    {
        testOutputForSimplePageWithPartitionConstantAndHashBlock(PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithPartitionConstantAndHashBlock(PartitioningMode.COLUMNAR);
    }

    private void testOutputForSimplePageWithPartitionConstantAndHashBlock(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner multiPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionConstants(ImmutableList.of(Optional.empty(), Optional.of(new NullableValue(BIGINT, 1L))))
                .withPartitionChannels(0, -1) // use first block and constant block at index 1 as input to partitionFunction
                .withHashChannels(0, 1) // use both channels to calculate partition (a+b) mod 2
                .build();
        Page page = new Page(createLongsBlock(0L, 1L, 2L, 3L));

        processPages(multiPartitionPartitioner, partitioningMode, page);

        List<Object> partition0 = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(partition0).containsExactly(1L, 3L);
        List<Object> partition1 = readLongs(outputBuffer.getEnqueuedDeserialized(1), 0);
        assertThat(partition1).containsExactly(0L, 2L);
        outputBuffer.clear();

        PagePartitioner singlePartitionPartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionConstants(ImmutableList.of(Optional.empty(), Optional.of(new NullableValue(BIGINT, 1L))))
                .withPartitionChannels(0, -1) // use first block and constant block at index 1 as input to partitionFunction
                .withHashChannels(0, 1) // use both channels to calculate partition (a+b) mod 2
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        singlePartitionPartitioner.partitionPage(page, operatorContext());
        singlePartitionPartitioner.close();
        List<Object> singlePartitionChannelZero = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(singlePartitionChannelZero).containsExactly(0L, 1L, 2L, 3L);
    }

    @Test
    public void testPartitionPositionsWithRleNotNull()
    {
        testPartitionPositionsWithRleNotNull(PartitioningMode.ROW_WISE);
        testPartitionPositionsWithRleNotNull(PartitioningMode.COLUMNAR);
    }

    private void testPartitionPositionsWithRleNotNull(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner multiPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT, BIGINT).build();
        Page page = new Page(createRepeatedValuesBlock(0, POSITIONS_PER_PAGE), createLongSequenceBlock(0, POSITIONS_PER_PAGE));

        processPages(multiPartitionPartitioner, partitioningMode, page);

        List<Object> partition0 = readLongs(outputBuffer.getEnqueuedDeserialized(0), 1);
        assertThat(partition0).containsExactlyElementsOf(readLongs(Stream.of(page), 1));
        List<Object> partition0HashBlock = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(partition0HashBlock).containsOnly(0L).hasSize(POSITIONS_PER_PAGE);
        assertThat(outputBuffer.getEnqueuedDeserialized(1)).isEmpty();
        outputBuffer.clear();

        PagePartitioner singlePartitionPartitioner = pagePartitioner(outputBuffer, BIGINT, BIGINT)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        singlePartitionPartitioner.partitionPage(page, operatorContext());
        singlePartitionPartitioner.close();
        List<Object> singlePartitionChannelZero = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(singlePartitionChannelZero).containsExactlyElementsOf(readLongs(Stream.of(page), 0));
        List<Object> singlePartitionChannelOne = readLongs(outputBuffer.getEnqueuedDeserialized(0), 1);
        assertThat(singlePartitionChannelOne).containsExactlyElementsOf(readLongs(Stream.of(page), 1));
    }

    @Test
    public void testPartitionPositionsWithRleNotNullWithReplication()
    {
        testPartitionPositionsWithRleNotNullWithReplication(PartitioningMode.ROW_WISE);
        testPartitionPositionsWithRleNotNullWithReplication(PartitioningMode.COLUMNAR);
    }

    private void testPartitionPositionsWithRleNotNullWithReplication(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner multiPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT, BIGINT).replicate().build();
        Page page = new Page(createRepeatedValuesBlock(0, POSITIONS_PER_PAGE), createLongSequenceBlock(0, POSITIONS_PER_PAGE));

        processPages(multiPartitionPartitioner, partitioningMode, page);

        List<Object> partition0 = readLongs(outputBuffer.getEnqueuedDeserialized(0), 1);
        assertThat(partition0).containsExactlyElementsOf(readLongs(Stream.of(page), 1));
        List<Object> partition1 = readLongs(outputBuffer.getEnqueuedDeserialized(1), 1);
        assertThat(partition1).containsExactly(0L); // position 0 copied to all partitions
        outputBuffer.clear();

        PagePartitioner singlePartitionPartitioner = pagePartitioner(outputBuffer, BIGINT, BIGINT)
                .replicate()
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        singlePartitionPartitioner.partitionPage(page, operatorContext());
        singlePartitionPartitioner.close();
        List<Object> singePartitionChannelZero = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(singePartitionChannelZero).containsExactlyElementsOf(readLongs(Stream.of(page), 0));
        List<Object> singlePartitionChannelOne = readLongs(outputBuffer.getEnqueuedDeserialized(0), 1);
        assertThat(singlePartitionChannelOne).containsExactlyElementsOf(readLongs(Stream.of(page), 1));
    }

    @Test
    public void testPartitionPositionsWithRleNullWithNullChannel()
    {
        testPartitionPositionsWithRleNullWithNullChannel(PartitioningMode.ROW_WISE);
        testPartitionPositionsWithRleNullWithNullChannel(PartitioningMode.COLUMNAR);
    }

    private void testPartitionPositionsWithRleNullWithNullChannel(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner multiPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT, BIGINT).withNullChannel(0).build();
        Page page = new Page(RunLengthEncodedBlock.create(createLongsBlock((Long) null), POSITIONS_PER_PAGE), createLongSequenceBlock(0, POSITIONS_PER_PAGE));

        processPages(multiPartitionPartitioner, partitioningMode, page);

        List<Object> partition0 = readLongs(outputBuffer.getEnqueuedDeserialized(0), 1);
        assertThat(partition0).containsExactlyElementsOf(readLongs(Stream.of(page), 1));
        List<Object> partition1 = readLongs(outputBuffer.getEnqueuedDeserialized(1), 1);
        assertThat(partition1).containsExactlyElementsOf(readLongs(Stream.of(page), 1));
        outputBuffer.clear();

        PagePartitioner singlePartitionPartitioner = pagePartitioner(outputBuffer, BIGINT, BIGINT)
                .withNullChannel(0)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        singlePartitionPartitioner.partitionPage(page, operatorContext());
        singlePartitionPartitioner.close();
        List<Object> singlePartitionChannelZero = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(singlePartitionChannelZero).containsExactlyElementsOf(readLongs(Stream.of(page), 0));
        List<Object> singlePartitionChannelOne = readLongs(outputBuffer.getEnqueuedDeserialized(0), 1);
        assertThat(singlePartitionChannelOne).containsExactlyElementsOf(readLongs(Stream.of(page), 1));
    }

    @Test
    public void testOutputForDictionaryBlock()
    {
        testOutputForDictionaryBlock(PartitioningMode.ROW_WISE);
        testOutputForDictionaryBlock(PartitioningMode.COLUMNAR);
    }

    private void testOutputForDictionaryBlock(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner multiPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT).build();
        Page page = new Page(createLongDictionaryBlock(0, 10)); // must have at least 10 position to have non-trivial dict

        processPages(multiPartitionPartitioner, partitioningMode, page);

        List<Object> partition0 = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(partition0).containsExactlyElementsOf(nCopies(5, 0L));
        List<Object> partition1 = readLongs(outputBuffer.getEnqueuedDeserialized(1), 0);
        assertThat(partition1).containsExactlyElementsOf(nCopies(5, 1L));
        outputBuffer.clear();

        PagePartitioner singlePartitionPartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        singlePartitionPartitioner.partitionPage(page, operatorContext());
        singlePartitionPartitioner.close();
        List<Object> singlePartitionedOutput = readChannel(outputBuffer.getEnqueuedDeserialized(0), 0, BIGINT);
        assertThat(singlePartitionedOutput).containsExactlyElementsOf(readChannel(Stream.of(page), 0, BIGINT));
    }

    @Test
    public void testSaltedKeyInDictionary()
    {
        testSaltedKeyInDictionary(PartitioningMode.ROW_WISE);
        testSaltedKeyInDictionary(PartitioningMode.COLUMNAR);
    }

    private void testSaltedKeyInDictionary(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner pagePartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionFunction(saltingPartitionFunction(new HotKeyTracker(() -> {}), 0, 0, 1))
                .build();
        // Two shares the home partition of the salted zero, but is another key
        processPages(pagePartitioner, partitioningMode, new Page(DictionaryBlock.create(9, createLongsBlock(0, 1, 2), new int[] {0, 1, 2, 0, 1, 2, 0, 0, 2})));

        List<Object> partition0 = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        List<Object> partition1 = readLongs(outputBuffer.getEnqueuedDeserialized(1), 0);
        assertEqualsIgnoreOrder(partition0, ImmutableList.of(0L, 0L, 2L, 2L, 2L));
        assertEqualsIgnoreOrder(partition1, ImmutableList.of(0L, 0L, 1L, 1L));
    }

    @Test
    public void testSaltedKeyInRunLengthPages()
    {
        int rows = 4096;
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        HotKeyTracker tracker = new HotKeyTracker(() -> {});
        PagePartitioner pagePartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionFunction(saltingPartitionFunction(tracker, 0, 0, 1))
                .build();
        Page page = new Page(createRepeatedValuesBlock(0L, rows));
        for (int i = 0; i < 6; i++) {
            pagePartitioner.partitionPage(page, operatorContext());
        }
        pagePartitioner.prepareForRelease(operatorContext());

        // Every row of a run counts, and releasing the partitioner publishes the last of them. Only keys that are not salted are reported.
        assertThat(tracker.getReport().orElseThrow().hotKeys()).isEmpty();
        tracker.setSaltedKeys(new SaltedKeys(2, ImmutableList.of()));
        OutputSkewReport report = tracker.getReport().orElseThrow();
        assertThat(report.rowCount()).isEqualTo(6L * rows);
        assertThat(getOnlyElement(report.hotKeys()).rowCount()).isBetween(4L * rows, 8L * rows);

        // Whole runs take turns
        pagePartitioner.close();
        assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(0), 0)).hasSize(3 * rows);
        assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(1), 0)).hasSize(3 * rows);
        assertThat(outputBuffer.getEnqueuedDeserialized()).allSatisfy(output -> assertThat(output.getBlock(0)).isInstanceOf(RunLengthEncodedBlock.class));
    }

    private static PartitionFunction saltingPartitionFunction(HotKeyTracker tracker, long saltedKey, Integer... targetPartitions)
    {
        List<Type> types = ImmutableList.of(BIGINT);
        PartitionFunction partitionFunction = new SumModuloPartitionFunction(PARTITION_COUNT, 0);
        Page key = new Page(createLongsBlock(saltedKey));
        tracker.setSaltedKeys(new SaltedKeys(1, ImmutableList.of(new SaltedKey(
                new PartitioningKeySerde(types, TESTING_BLOCK_ENCODING_SERDE).encode(key, 0),
                partitionFunction.getPartition(key, 0),
                ImmutableList.copyOf(targetPartitions)))));
        return new SaltingPartitionFunction.Factory(types, new BlockTypeOperators(), TESTING_BLOCK_ENCODING_SERDE, tracker).create(partitionFunction);
    }

    @Test
    public void testOutputForSingleEntryDictionary()
    {
        testOutputForSingleEntryDictionary(PartitioningMode.ROW_WISE);
        testOutputForSingleEntryDictionary(PartitioningMode.COLUMNAR);
    }

    private void testOutputForSingleEntryDictionary(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner multiPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT).build();
        Page page = new Page(DictionaryBlock.create(4, createLongsBlock(0), new int[] {0, 0, 0, 0}));
        assertThat(page.getBlock(0)).isInstanceOf(RunLengthEncodedBlock.class);

        processPages(multiPartitionPartitioner, partitioningMode, page);

        List<Object> partition0 = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(partition0).containsExactlyElementsOf(nCopies(4, 0L));
        List<Object> partition1 = readLongs(outputBuffer.getEnqueuedDeserialized(1), 0);
        assertThat(partition1).isEmpty();
        outputBuffer.clear();

        PagePartitioner singlePartitionPartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        singlePartitionPartitioner.partitionPage(page, operatorContext());
        singlePartitionPartitioner.close();
        List<Object> singlePartitionOutput = readChannel(outputBuffer.getEnqueuedDeserialized(0), 0, BIGINT);
        assertThat(singlePartitionOutput).containsExactlyElementsOf(readChannel(Stream.of(page), 0, BIGINT));
    }

    @Test
    public void testOutputForViewDictionaryBlock()
    {
        testOutputForViewDictionaryBlock(PartitioningMode.ROW_WISE);
        testOutputForViewDictionaryBlock(PartitioningMode.COLUMNAR);
    }

    private void testOutputForViewDictionaryBlock(PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner multiPartitionPartitioner = pagePartitioner(outputBuffer, BIGINT).build();
        Page page = new Page(DictionaryBlock.create(4, createLongSequenceBlock(4, 8), new int[] {1, 0, 3, 2}));

        processPages(multiPartitionPartitioner, partitioningMode, page);

        List<Object> partition0 = readLongs(outputBuffer.getEnqueuedDeserialized(0), 0);
        assertThat(partition0).containsExactlyInAnyOrder(4L, 6L);
        List<Object> partition1 = readLongs(outputBuffer.getEnqueuedDeserialized(1), 0);
        assertThat(partition1).containsExactlyInAnyOrder(5L, 7L);
        outputBuffer.clear();

        PagePartitioner singlePartitionPartitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        singlePartitionPartitioner.partitionPage(page, operatorContext());
        singlePartitionPartitioner.close();
        List<Object> singlePartitionOutput = readChannel(outputBuffer.getEnqueuedDeserialized(0), 0, BIGINT);
        assertThat(singlePartitionOutput).containsExactlyElementsOf(readChannel(Stream.of(page), 0, BIGINT));
    }

    @Test
    public void testRowWiseAppendKeepsDictionary()
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner pagePartitioner = pagePartitioner(outputBuffer, BIGINT, VARCHAR).build();
        OperatorContext operatorContext = operatorContext();
        // 13 buffered ids per partition of 100 kB entries flatten to more than a page
        Block dictionary = createStringsBlock("a".repeat(100_000), "b".repeat(100_000));

        Page columnarPage = new Page(createLongSequenceBlock(0, 24), DictionaryBlock.create(24, dictionary, IntStream.range(0, 24).map(position -> position / 2 % 2).toArray()));
        pagePartitioner.partitionPage(columnarPage, operatorContext);
        Page rowWisePage = new Page(createLongSequenceBlock(0, 2), DictionaryBlock.create(2, dictionary, new int[] {0, 1}));
        pagePartitioner.partitionPage(rowWisePage, operatorContext);
        assertThat(outputBuffer.getEnqueued()).isEmpty();

        pagePartitioner.close();
        for (int partition = 0; partition < PARTITION_COUNT; partition++) {
            List<Slice> enqueued = outputBuffer.getEnqueued(partition);
            assertThat(enqueued).hasSize(1);
            assertThat(PAGE_DESERIALIZER.deserialize(enqueued.getFirst()).getPositionCount()).isEqualTo(13);
            assertThat((long) enqueued.getFirst().length()).isLessThan(2 * dictionary.getSizeInBytes());
        }
    }

    @Test
    public void testRowWiseAppendKeepsRleLocalDictionary()
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        // with 2 partitions, the first two 1,000-row RLE pages accumulate ~2 MB of direct bytes per partition (above
        // maxPageSizeInBytes if flattened, below maxDirectPageSizeInBytes while encoded), and the trailing 2-row RLE
        // and dictionary pages take the row-wise path; wide values must stay encoded instead of expanding past the limit
        PagePartitioner pagePartitioner = pagePartitioner(outputBuffer, BIGINT, VARCHAR).build();
        OperatorContext operatorContext = operatorContext();

        String first = "a".repeat(2_000);
        String second = "b".repeat(2_000);
        String third = "c".repeat(2_000);
        String fourth = "d".repeat(2_000);
        String fifth = "e".repeat(2_000);
        pagePartitioner.partitionPage(new Page(createLongSequenceBlock(0, 1000), RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice(first), 1000)), operatorContext);
        pagePartitioner.partitionPage(new Page(createLongSequenceBlock(0, 1000), RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice(second), 1000)), operatorContext);
        pagePartitioner.partitionPage(new Page(createLongSequenceBlock(0, 2), RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice(third), 2)), operatorContext);
        Block smallDictionary = DictionaryBlock.create(2, createStringsBlock(fourth, fifth), new int[] {0, 1});
        pagePartitioner.partitionPage(new Page(createLongSequenceBlock(0, 2), smallDictionary), operatorContext);
        assertThat(outputBuffer.getEnqueued()).isEmpty();

        pagePartitioner.close();
        for (int partition = 0; partition < PARTITION_COUNT; partition++) {
            List<Slice> enqueued = outputBuffer.getEnqueued(partition);
            assertThat(enqueued).hasSize(1);
            Page page = PAGE_DESERIALIZER.deserialize(enqueued.getFirst());
            assertThat(page.getPositionCount()).isEqualTo(1002);
            assertThat((long) enqueued.getFirst().length()).isLessThan(100_000);
            assertThat(VARCHAR.getSlice(page.getBlock(1), 0).toStringUtf8()).isEqualTo(first);
            assertThat(VARCHAR.getSlice(page.getBlock(1), 500).toStringUtf8()).isEqualTo(second);
            assertThat(VARCHAR.getSlice(page.getBlock(1), 1000).toStringUtf8()).isEqualTo(third);
            assertThat(VARCHAR.getSlice(page.getBlock(1), 1001).toStringUtf8()).isEqualTo(partition == 0 ? fourth : fifth);
        }

        // a small row-wise dictionary page directly after a single RLE page also opens a dictionary run from RLE state
        outputBuffer.clear();
        PagePartitioner rleToDictionaryPartitioner = pagePartitioner(outputBuffer, BIGINT, VARCHAR).build();
        rleToDictionaryPartitioner.partitionPage(new Page(createLongSequenceBlock(0, 1000), RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice(first), 1000)), operatorContext);
        rleToDictionaryPartitioner.partitionPage(new Page(createLongSequenceBlock(0, 2), smallDictionary), operatorContext);
        assertThat(outputBuffer.getEnqueued()).isEmpty();

        rleToDictionaryPartitioner.close();
        for (int partition = 0; partition < PARTITION_COUNT; partition++) {
            List<Slice> enqueued = outputBuffer.getEnqueued(partition);
            assertThat(enqueued).hasSize(1);
            Page page = PAGE_DESERIALIZER.deserialize(enqueued.getFirst());
            assertThat(page.getPositionCount()).isEqualTo(501);
            assertThat((long) enqueued.getFirst().length()).isLessThan(100_000);
            assertThat(VARCHAR.getSlice(page.getBlock(1), 0).toStringUtf8()).isEqualTo(first);
            assertThat(VARCHAR.getSlice(page.getBlock(1), 500).toStringUtf8()).isEqualTo(partition == 0 ? fourth : fifth);
        }
    }

    @Test
    public void testDictionaryNotContinuedByNextPageIsReserved()
    {
        int[] ids = new int[] {0, 1, 0, 1};
        // a VARCHAR dictionary is sealed into a local dictionary of the 2 entries its rows reference
        testDictionaryNotContinuedByNextPageIsReserved(VARCHAR, dictionary -> DictionaryBlock.create(4, dictionary, ids), 2 * 10_000);
        // row dictionaries, and those of row fields, are flattened into the 4 rows
        RowType rowType = RowType.anonymous(List.of(VARCHAR));
        testDictionaryNotContinuedByNextPageIsReserved(rowType, dictionary -> RowBlock.fromFieldBlocks(4, new Block[] {DictionaryBlock.create(4, dictionary, ids)}), 4 * 10_000);
        testDictionaryNotContinuedByNextPageIsReserved(rowType, dictionary -> DictionaryBlock.create(4, RowBlock.fromFieldBlocks(4, new Block[] {DictionaryBlock.create(4, dictionary, ids)}), ids), 4 * 10_000);
    }

    private void testDictionaryNotContinuedByNextPageIsReserved(Type type, Function<Block, Block> blockFactory, long minReservedBytes)
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        OperatorContext operatorContext = operatorContext();
        // 4 rows of 10 kB entries flatten to far less than a page
        Block firstBlock = blockFactory.apply(createStringsBlock("a".repeat(10_000), "b".repeat(10_000)));
        Block secondBlock = blockFactory.apply(createStringsBlock("c".repeat(10_000), "d".repeat(10_000)));
        Page firstPage = new Page(createLongsBlock(0, 2, 4, 6), firstBlock);
        Page secondPage = new Page(createLongsBlock(1, 3, 5, 7), secondBlock);
        Page thirdPage = new Page(createLongsBlock(0, 2, 4, 6), secondBlock);

        try (PagePartitioner partitioner = pagePartitioner(outputBuffer, BIGINT, type).withMemoryContext(memoryContext).build()) {
            // the first page goes entirely to partition 0 and the second entirely to partition 1
            partitioner.partitionPage(firstPage, operatorContext);
            partitioner.partitionPage(secondPage, operatorContext);
            assertThat(outputBuffer.getEnqueued()).isEmpty();
            // partition 0 no longer shares the dictionary of the page being partitioned, so the entries its rows reference are
            // reserved, sealed into its local dictionary or flattened
            assertThat(memoryContext.getBytes() - partitioner.getRetainedSizeInBytesWithoutPageBuilders())
                    .as("%s rows of %s", type, firstBlock.getClass().getSimpleName())
                    .isGreaterThanOrEqualTo(minReservedBytes);
            // the third page goes entirely to partition 0, and partition 1 still shares its dictionary
            partitioner.partitionPage(thirdPage, operatorContext);
            assertThat(outputBuffer.getEnqueued()).isEmpty();
        }
        assertThat(memoryContext.getBytes()).isZero();
        assertThat(readChannel(outputBuffer.getEnqueuedDeserialized(0), 1, type)).containsExactlyElementsOf(readChannel(Stream.of(firstPage, thirdPage), 1, type));
        assertThat(readChannel(outputBuffer.getEnqueuedDeserialized(1), 1, type)).containsExactlyElementsOf(readChannel(Stream.of(secondPage), 1, type));
        List<Slice> enqueued = outputBuffer.getEnqueued(1);
        assertThat(enqueued).hasSize(1);
        assertThat(enqueued.getFirst().length())
                .as("partition 1 keeps the dictionary encoding")
                .isLessThan(4 * 10_000);
    }

    @Test
    public void testPartitionFilledByFlatteningIsEnqueued()
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        OperatorContext operatorContext = operatorContext();
        int positionCount = 8192;
        // with flat BIGINT rows of 73,728 bytes and VARCHAR rows flattening to 950,272 bytes, partition 0 fills a 1 MiB page
        // when its BOOLEAN rows stay 32,768 bytes of ids, but not when they would flatten to 16,384 bytes
        Block firstDictionary = createStringsBlock("a".repeat(111), "b".repeat(111));
        Block secondDictionary = createStringsBlock("c".repeat(111), "d".repeat(111));
        Block booleanDictionary = createBooleansBlock(true, false);
        int[] ids = IntStream.range(0, positionCount).map(position -> position % 2).toArray();
        Page firstPage = new Page(
                createLongsBlock(nCopies(positionCount, 0L)),
                DictionaryBlock.create(positionCount, firstDictionary, ids),
                DictionaryBlock.create(positionCount, booleanDictionary, ids));
        Page secondPage = new Page(
                createLongsBlock(nCopies(positionCount, 1L)),
                DictionaryBlock.create(positionCount, secondDictionary, ids),
                DictionaryBlock.create(positionCount, booleanDictionary, ids));

        try (PagePartitioner partitioner = pagePartitioner(outputBuffer, BIGINT, VARCHAR, BOOLEAN).build()) {
            // the first page goes entirely to partition 0 and the second entirely to partition 1
            partitioner.partitionPage(firstPage, operatorContext);
            assertThat(outputBuffer.getEnqueued()).isEmpty();
            // flattening the VARCHAR rows while keeping the BOOLEAN ids would fill partition 0, so it is flushed with both dictionaries
            partitioner.partitionPage(secondPage, operatorContext);
            List<Slice> enqueued = outputBuffer.getEnqueued(0);
            assertThat(enqueued).hasSize(1);
            assertThat(enqueued.getFirst().length())
                    .as("partition 0 keeps the dictionary encoding")
                    .isLessThan(positionCount * 111);
            assertThat(outputBuffer.getEnqueued(1)).isEmpty();
        }
    }

    @Test
    public void testOutputForSimplePageWithType()
    {
        testOutputForSimplePageWithType(BIGINT, PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(BOOLEAN, PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(INTEGER, PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(createCharType(10), PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(createUnboundedVarcharType(), PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(DOUBLE, PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(SMALLINT, PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(TINYINT, PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(UUID, PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(VARBINARY, PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(createDecimalType(1), PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(createDecimalType(Decimals.MAX_SHORT_PRECISION + 1), PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(new ArrayType(BIGINT), PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(TimestampType.createTimestampType(9), PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(TimestampType.createTimestampType(3), PartitioningMode.ROW_WISE);
        testOutputForSimplePageWithType(IPADDRESS, PartitioningMode.ROW_WISE);

        testOutputForSimplePageWithType(BIGINT, PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(BOOLEAN, PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(INTEGER, PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(createCharType(10), PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(createUnboundedVarcharType(), PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(DOUBLE, PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(SMALLINT, PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(TINYINT, PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(UUID, PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(VARBINARY, PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(createDecimalType(1), PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(createDecimalType(Decimals.MAX_SHORT_PRECISION + 1), PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(new ArrayType(BIGINT), PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(TimestampType.createTimestampType(9), PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(TimestampType.createTimestampType(3), PartitioningMode.COLUMNAR);
        testOutputForSimplePageWithType(IPADDRESS, PartitioningMode.COLUMNAR);
    }

    private void testOutputForSimplePageWithType(Type type, PartitioningMode partitioningMode)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner pagePartitioner = pagePartitioner(outputBuffer, BIGINT, type).build();
        Page page = new Page(
                createLongSequenceBlock(0, POSITIONS_PER_PAGE), // partition block
                createBlockForType(type, POSITIONS_PER_PAGE));
        List<Object> expected = readChannel(Stream.of(page), 1, type);

        processPages(pagePartitioner, partitioningMode, page);

        List<Object> partitioned = readChannel(outputBuffer.getEnqueuedDeserialized(), 1, type);
        assertEqualsIgnoreOrder(partitioned, expected); // order is different due to 2 partitions joined
    }

    @Test
    public void testOutputWithMixedRowWiseAndColumnarPartitioning()
    {
        testOutputEqualsInput(BIGINT, PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(BOOLEAN, PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(INTEGER, PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(createCharType(10), PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(createUnboundedVarcharType(), PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(DOUBLE, PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(SMALLINT, PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(TINYINT, PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(UUID, PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(VARBINARY, PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(createDecimalType(1), PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(createDecimalType(Decimals.MAX_SHORT_PRECISION + 1), PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(new ArrayType(BIGINT), PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(TimestampType.createTimestampType(9), PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(TimestampType.createTimestampType(3), PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);
        testOutputEqualsInput(IPADDRESS, PartitioningMode.COLUMNAR, PartitioningMode.ROW_WISE);

        testOutputEqualsInput(BIGINT, PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(BOOLEAN, PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(INTEGER, PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(createCharType(10), PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(createUnboundedVarcharType(), PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(DOUBLE, PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(SMALLINT, PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(TINYINT, PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(UUID, PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(VARBINARY, PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(createDecimalType(1), PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(createDecimalType(Decimals.MAX_SHORT_PRECISION + 1), PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(new ArrayType(BIGINT), PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(TimestampType.createTimestampType(9), PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(TimestampType.createTimestampType(3), PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
        testOutputEqualsInput(IPADDRESS, PartitioningMode.ROW_WISE, PartitioningMode.COLUMNAR);
    }

    @Test
    public void testOutputBytesWhenReused()
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner pagePartitioner = pagePartitioner(outputBuffer, BIGINT).build();
        OperatorContext operatorContext = operatorContext();

        Page page = new Page(createLongsBlock(1, 1, 1, 1, 1, 1));

        pagePartitioner.partitionPage(page, operatorContext);
        assertThat(operatorContext.getOutputDataSize()).isEqualTo(0);
        pagePartitioner.prepareForRelease(operatorContext);
        assertThat(operatorContext.getOutputDataSize()).isEqualTo(page.getSizeInBytes());
        // release again with no additional input, size should not change
        pagePartitioner.prepareForRelease(operatorContext);
        assertThat(operatorContext.getOutputDataSize()).isEqualTo(page.getSizeInBytes());

        pagePartitioner.partitionPage(page, operatorContext);
        pagePartitioner.prepareForRelease(operatorContext);
        assertThat(operatorContext.getOutputDataSize()).isEqualTo(page.getSizeInBytes() * 2);

        pagePartitioner.close();
        List<Slice> output = outputBuffer.getEnqueued();
        // only a single page was flushed after the partitioner is closed, all output bytes were reported eagerly on release
        assertThat(output).hasSize(1);
    }

    @Test
    public void testPageBuildersAllocatedOnlyForUsedPartitions()
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        OperatorContext operatorContext = operatorContext();
        PositionsAppenderPageBuilder expectedBuilder = PositionsAppenderPageBuilder.withMaxPageSize(DEFAULT_MAX_PAGE_SIZE_IN_BYTES, ImmutableList.of(BIGINT), POSITIONS_APPENDER_FACTORY);
        try (PagePartitioner partitioner = pagePartitioner(outputBuffer, BIGINT).withMemoryContext(memoryContext).build()) {
            assertThat(memoryContext.getBytes()).isEqualTo(partitioner.getRetainedSizeInBytesWithoutPageBuilders());

            // Both the row-wise and the columnar page go entirely to partition 1.
            for (Page page : ImmutableList.of(new Page(createLongsBlock(1)), new Page(createLongsBlock(3, 5, 7, 9)))) {
                partitioner.partitionPage(page, operatorContext);
                expectedBuilder.appendToOutputPartition(page);
                assertThat(memoryContext.getBytes()).isEqualTo(partitioner.getRetainedSizeInBytesWithoutPageBuilders() + expectedBuilder.getRetainedSizeInBytes());
            }
            // the reservation covers the serializer, which has not serialized a page yet, and the scratch: the partition of each
            // of the 4 columnar rows, and no sorted positions because those rows all go to one partition
            long serializerBytes = PAGES_SERDE_FACTORY.createSerializer(Optional.empty()).getRetainedSizeInBytes();
            assertThat(memoryContext.getBytes()).isEqualTo(serializerBytes + scratchRetainedSize(PARTITION_COUNT, 4, 0) + expectedBuilder.getRetainedSizeInBytes());
            partitioner.prepareForRelease(operatorContext);
            assertThat(memoryContext.getBytes()).isEqualTo(partitioner.getRetainedSizeInBytesWithoutPageBuilders() + expectedBuilder.getRetainedSizeInBytes());
        }
        assertThat(memoryContext.getBytes()).isZero();
        assertThat(outputBuffer.getEnqueued(0)).isEmpty();
        assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(1), 0)).containsExactly(1L, 3L, 5L, 7L, 9L);
    }

    @Test
    public void testMergedRowsReservedOnce()
    {
        PeakMemoryReservationHandler reservationHandler = new PeakMemoryReservationHandler();
        AggregatedMemoryContext memoryContext = newRootAggregatedMemoryContext(reservationHandler, 0);
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        OperatorContext operatorContext = operatorContext();
        try (PagePartitioner target = pagePartitioner(outputBuffer, BIGINT).withMemoryContext(memoryContext).build();
                PagePartitioner source = pagePartitioner(outputBuffer, BIGINT).withMemoryContext(memoryContext).build()) {
            source.partitionPage(new Page(createLongsBlock(1, 3, 5)), operatorContext);
            source.prepareForRelease(operatorContext);
            target.prepareForRelease(operatorContext);
            long reservedBeforeMerge = memoryContext.getBytes();
            reservationHandler.resetPeak();

            target.mergeFrom(source);
            assertThat(reservationHandler.getPeakReservedBytes()).isEqualTo(reservedBeforeMerge);
        }
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testMemoryReleased()
    {
        testMemoryReleased(PartitioningMode.ROW_WISE);
        testMemoryReleased(PartitioningMode.COLUMNAR);
    }

    private void testMemoryReleased(PartitioningMode partitioningMode)
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitioner pagePartitioner = pagePartitioner(outputBuffer, BIGINT).withMemoryContext(memoryContext).build();
        Page page = new Page(createLongsBlock(0L, 1L, 2L, 3L, null));

        processPages(pagePartitioner, partitioningMode, page);

        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }

    @Test
    public void testMemoryReleasedOnFailure()
    {
        testMemoryReleasedOnFailure(PartitioningMode.ROW_WISE);
        testMemoryReleasedOnFailure(PartitioningMode.COLUMNAR);
    }

    private void testMemoryReleasedOnFailure(PartitioningMode partitioningMode)
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        RuntimeException exception = new RuntimeException();
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        outputBuffer.throwOnEnqueue(exception);
        PagePartitioner pagePartitioner = pagePartitioner(outputBuffer, BIGINT).withMemoryContext(memoryContext).build();
        Page page = new Page(createLongsBlock(0L, 1L, 2L, 3L, null));

        partitioningMode.partitionPage(pagePartitioner, page);

        assertThatThrownBy(pagePartitioner::close).isEqualTo(exception);
        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }

    @Test
    public void testSingleTargetDirectPassthroughRoutes()
    {
        DataSize singlePartitionMaxMemory = DataSize.ofBytes(256);
        assertDirectPassthroughRoute(
                outputBuffer -> pagePartitioner(outputBuffer, BIGINT)
                        .withPartitionFunction(new SinglePartitionFailIfCalled())
                        .withMaxMemory(singlePartitionMaxMemory),
                0,
                0,
                // a single output partition skips partitioning, so no position scratch is grown
                scratchRetainedSize(1, 0, 0),
                new Page(createLongSequenceBlock(0, 64)),
                new Page(createLongsBlock(100, 101)),
                new Page(createLongSequenceBlock(200, 264)),
                new Page(createLongsBlock(300, 301)),
                new Page(createLongSequenceBlock(400, 464)),
                Optional.empty());

        // With 2 partitions, maxPageSizeInBytes is 256 bytes
        DataSize multiPartitionMaxMemory = DataSize.ofBytes(256 * PARTITION_COUNT);

        // Non-RLE page where all rows hash to partition 1
        assertDirectPassthroughRoute(
                outputBuffer -> pagePartitioner(outputBuffer, BIGINT)
                        .withMaxMemory(multiPartitionMaxMemory),
                1,
                0,
                // the partition of each of the 64 rows, and no sorted positions because they all go to one partition
                scratchRetainedSize(PARTITION_COUNT, 64, 0),
                new Page(createLongsBlock(oddLongs(0, 64))),
                new Page(createLongsBlock(oddLongs(64, 68))),
                new Page(createLongsBlock(oddLongs(100, 164))),
                new Page(createLongsBlock(oddLongs(164, 168))),
                new Page(createLongsBlock(oddLongs(200, 264))),
                Optional.of(new Page(createLongsBlock(2, 4, 6, 8))));

        // Single-RLE partition key
        assertDirectPassthroughRoute(
                outputBuffer -> pagePartitioner(outputBuffer, BIGINT, BIGINT)
                        .withMaxMemory(multiPartitionMaxMemory),
                1,
                1,
                // an RLE partition key is partitioned once for the whole page
                scratchRetainedSize(PARTITION_COUNT, 0, 0),
                new Page(createRepeatedValuesBlock(1, 64), createLongSequenceBlock(0, 64)),
                new Page(createRepeatedValuesBlock(1, 4), createLongSequenceBlock(100, 104)),
                new Page(createRepeatedValuesBlock(1, 64), createLongSequenceBlock(200, 264)),
                new Page(createRepeatedValuesBlock(1, 4), createLongSequenceBlock(300, 304)),
                new Page(createRepeatedValuesBlock(1, 64), createLongSequenceBlock(400, 464)),
                Optional.empty());

        // Nullable block with mayHaveNull() == true but no actual nulls where all rows go to partition 1
        assertDirectPassthroughRoute(
                outputBuffer -> pagePartitioner(outputBuffer, BIGINT)
                        .withNullChannel(0)
                        .withMaxMemory(multiPartitionMaxMemory),
                1,
                0,
                // a null channel that may have nulls partitions and sorts each of the 64 rows
                scratchRetainedSize(PARTITION_COUNT, 64, 64),
                new Page(nullableOddLongsWithoutNulls(0, 64)),
                new Page(nullableOddLongsWithoutNulls(64, 68)),
                new Page(nullableOddLongsWithoutNulls(100, 164)),
                new Page(nullableOddLongsWithoutNulls(164, 168)),
                new Page(nullableOddLongsWithoutNulls(200, 264)),
                Optional.empty());
    }

    private void assertDirectPassthroughRoute(
            Function<TestOutputBuffer, PagePartitionerBuilder> builderFactory,
            int targetPartition,
            int valueChannel,
            long scratchBytes,
            Page largePage1,
            Page smallPage,
            Page largePage2,
            Page bufferedBeforeRelease,
            Page largePage3,
            Optional<Page> otherPartitionPage)
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        long serializerBytes = serializerRetainedSize(largePage1);

        try (PagePartitioner partitioner = builderFactory.apply(outputBuffer).withMemoryContext(memoryContext).build()) {
            OperatorContext operatorContext = operatorContext();

            // Full page skips page builder allocation and is enqueued directly
            partitioner.partitionPage(largePage1, operatorContext);

            assertThat(memoryContext.getBytes()).isEqualTo(serializerBytes + scratchBytes);
            if (targetPartition == 1) {
                assertThat(outputBuffer.getEnqueued(0)).isEmpty();
            }
            assertThat(outputBuffer.getEnqueued(targetPartition)).hasSize(1);
            assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(targetPartition), valueChannel)).containsExactlyElementsOf(readLongs(Stream.of(largePage1), valueChannel));
            assertThat(operatorContext.getOutputDataSize()).isEqualTo(largePage1.getSizeInBytes());
            assertThat(operatorContext.getOutputPositions()).isEqualTo(largePage1.getPositionCount());

            // Small page is buffered; following full page flushes it first to preserve row order
            partitioner.partitionPage(smallPage, operatorContext);
            assertThat(outputBuffer.getEnqueued(targetPartition)).hasSize(1);
            assertThat(memoryContext.getBytes()).isGreaterThan(serializerBytes + scratchBytes);

            partitioner.partitionPage(largePage2, operatorContext);
            assertThat(outputBuffer.getEnqueued(targetPartition)).hasSize(3);
            assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(targetPartition), valueChannel)).containsExactlyElementsOf(readLongs(Stream.of(largePage1, smallPage, largePage2), valueChannel));
            assertThat(operatorContext.getOutputDataSize()).isEqualTo(largePage1.getSizeInBytes() + smallPage.getSizeInBytes() + largePage2.getSizeInBytes());

            // Reuse after prepareForRelease must not double-count buffered bytes when flushed before direct pass-through
            long reportedBeforeRelease = operatorContext.getOutputDataSize();
            partitioner.partitionPage(bufferedBeforeRelease, operatorContext);
            long expectedTotalOutputBytes = reportedBeforeRelease + bufferedBeforeRelease.getSizeInBytes() + largePage3.getSizeInBytes();
            if (otherPartitionPage.isPresent()) {
                partitioner.partitionPage(otherPartitionPage.get(), operatorContext);
                expectedTotalOutputBytes += otherPartitionPage.get().getSizeInBytes();
            }
            partitioner.prepareForRelease(operatorContext);
            assertThat(operatorContext.getOutputDataSize()).isGreaterThan(reportedBeforeRelease);

            OperatorContext reusedContext = operatorContext();
            partitioner.partitionPage(largePage3, reusedContext);
            if (targetPartition == 1) {
                assertThat(outputBuffer.getEnqueued(0)).isEmpty();
            }
            assertThat(outputBuffer.getEnqueued(targetPartition)).hasSize(5);
            assertThat(operatorContext.getOutputDataSize() + reusedContext.getOutputDataSize()).isEqualTo(expectedTotalOutputBytes);
            long reusedOutputBeforeRelease = reusedContext.getOutputDataSize();
            partitioner.prepareForRelease(reusedContext);
            assertThat(reusedContext.getOutputDataSize()).isEqualTo(reusedOutputBeforeRelease);
            assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(targetPartition), valueChannel)).containsExactlyElementsOf(readLongs(Stream.of(largePage1, smallPage, largePage2, bufferedBeforeRelease, largePage3), valueChannel));
        }

        if (otherPartitionPage.isPresent()) {
            assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(0), valueChannel)).containsExactlyElementsOf(readLongs(Stream.of(otherPartitionPage.get()), valueChannel));
        }
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testSplitPagesAreEnqueuedSeparately()
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        Page page = new Page(createLongSequenceBlock(0, 1_000_000));
        try (PagePartitioner partitioner = pagePartitioner(outputBuffer, BIGINT)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build()) {
            partitioner.partitionPage(page, operatorContext());
        }

        assertThat(outputBuffer.getEnqueuedPageCounts()).hasSizeGreaterThan(1).containsOnly(1);
        assertThat(outputBuffer.getEnqueuedDeserialized(0).mapToInt(Page::getPositionCount).sum()).isEqualTo(page.getPositionCount());
    }

    @Test
    public void testMultiPartitionDirectPassthroughRespectsReplicationAndNullChannel()
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        DataSize maxMemory = DataSize.ofBytes(256 * PARTITION_COUNT);

        // replicatesAnyRow must still replicate row 0 of the first large page to all partitions, and both pages reach partition 1 in order
        Page firstLargePage = new Page(createLongsBlock(oddLongs(0, 64)));
        Page secondLargePage = new Page(createLongsBlock(oddLongs(100, 164)));
        try (PagePartitioner partitioner = pagePartitioner(outputBuffer, BIGINT)
                .replicate()
                .withMaxMemory(maxMemory)
                .withMemoryContext(memoryContext)
                .build()) {
            OperatorContext operatorContext = operatorContext();
            partitioner.partitionPage(firstLargePage, operatorContext);
            assertThat(outputBuffer.getEnqueued(1)).hasSize(1);

            partitioner.partitionPage(secondLargePage, operatorContext);
            assertThat(outputBuffer.getEnqueued(1)).hasSize(2);
        }
        assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(0), 0)).containsExactly(1L);
        assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(1), 0)).containsExactlyElementsOf(readLongs(Stream.of(firstLargePage, secondLargePage), 0));
        assertThat(memoryContext.getBytes()).isZero();
        outputBuffer.clear();

        // nullChannel with a null row must replicate that null to all partitions even when non-nulls all go to partition 1
        List<Long> valuesWithLeadingNull = oddLongsWithLeadingNull(0, 64);
        try (PagePartitioner partitioner = pagePartitioner(outputBuffer, BIGINT)
                .withNullChannel(0)
                .withMaxMemory(maxMemory)
                .withMemoryContext(memoryContext)
                .build()) {
            OperatorContext operatorContext = operatorContext();
            Page pageWithNull = new Page(createLongsBlock(valuesWithLeadingNull));
            partitioner.partitionPage(pageWithNull, operatorContext);
        }
        assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(0), 0)).containsExactly((Long) null);
        assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(1), 0)).containsExactlyElementsOf(valuesWithLeadingNull);
        assertThat(memoryContext.getBytes()).isZero();
        outputBuffer.clear();

        // All-null RLE nullChannel page sends directly to every partition without allocating page builders
        try (PagePartitioner partitioner = pagePartitioner(outputBuffer, BIGINT, BIGINT)
                .withNullChannel(0)
                .withMaxMemory(maxMemory)
                .withMemoryContext(memoryContext)
                .build()) {
            OperatorContext operatorContext = operatorContext();
            Page allNullRlePage = new Page(
                    RunLengthEncodedBlock.create(createLongsBlock((Long) null), 64),
                    createLongSequenceBlock(0, 64));
            partitioner.partitionPage(allNullRlePage, operatorContext);

            // an all-null RLE null channel goes to every partition without partitioning, so no position scratch is grown
            assertThat(memoryContext.getBytes()).isEqualTo(serializerRetainedSize(allNullRlePage) + scratchRetainedSize(PARTITION_COUNT, 0, 0));
            assertThat(outputBuffer.getEnqueued(0)).hasSize(1);
            assertThat(outputBuffer.getEnqueued(1)).hasSize(1);
            assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(0), 1)).containsExactlyElementsOf(readLongs(Stream.of(allNullRlePage), 1));
            assertThat(readLongs(outputBuffer.getEnqueuedDeserialized(1), 1)).containsExactlyElementsOf(readLongs(Stream.of(allNullRlePage), 1));
            assertThat(operatorContext.getOutputDataSize()).isEqualTo(allNullRlePage.getSizeInBytes() * PARTITION_COUNT);
        }
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testSinglePartitionDictionaryCoalescing()
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        DataSize maxMemory = DataSize.ofBytes(1000);

        // Dictionary page below maxDirectPageSizeInBytes (8 * maxPageSizeInBytes) buffers so consecutive pages sharing a dictionary coalesce
        Block dictionary = createStringsBlock("a".repeat(200), "b".repeat(200));
        Page dictionaryPage = new Page(DictionaryBlock.create(10, dictionary, new int[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1}));
        assertThat(dictionaryPage.getSizeInBytes()).isGreaterThanOrEqualTo(maxMemory.toBytes());

        try (PagePartitioner partitioner = pagePartitioner(outputBuffer, VARCHAR)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .withMaxMemory(maxMemory)
                .withMemoryContext(memoryContext)
                .build()) {
            OperatorContext operatorContext = operatorContext();
            partitioner.partitionPage(dictionaryPage, operatorContext);
            partitioner.partitionPage(dictionaryPage, operatorContext);
            assertThat(outputBuffer.getEnqueued(0)).isEmpty();
        }

        assertThat(memoryContext.getBytes()).isZero();
        List<Slice> enqueued = outputBuffer.getEnqueued(0);
        assertThat(enqueued).hasSize(1);
        assertThat(readChannel(outputBuffer.getEnqueuedDeserialized(0), 0, VARCHAR)).containsExactlyElementsOf(readChannel(Stream.of(dictionaryPage, dictionaryPage), 0, VARCHAR));
    }

    @Test
    public void testSinglePartitionUncompactedDictionaryDirectPassthrough()
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        DataSize maxMemory = DataSize.ofBytes(1000);

        // DictionaryBlock estimates size from the average entry, so unused large entries inflate it past the full threshold
        try (PagePartitioner partitioner = pagePartitioner(outputBuffer, VARCHAR)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .withMaxMemory(maxMemory)
                .withMemoryContext(memoryContext)
                .build()) {
            OperatorContext operatorContext = operatorContext();
            ImmutableList.Builder<String> dictionaryValues = ImmutableList.builder();
            dictionaryValues.add("a", "b");
            for (int i = 0; i < 98; i++) {
                dictionaryValues.add("x".repeat(1000));
            }
            Block uncompactedDictionary = createStringsBlock(dictionaryValues.build());
            Page uncompactedDictionaryPage = new Page(DictionaryBlock.create(10, uncompactedDictionary, new int[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1}));

            partitioner.partitionPage(uncompactedDictionaryPage, operatorContext);
            // a single output partition skips partitioning, so no position scratch is grown
            assertThat(memoryContext.getBytes()).isEqualTo(serializerRetainedSize(uncompactedDictionaryPage) + scratchRetainedSize(1, 0, 0));
            List<Slice> enqueued = outputBuffer.getEnqueued(0);
            assertThat(enqueued).hasSize(1);
            assertThat(enqueued.getFirst().length()).isLessThan(1000);
            assertThat(readChannel(outputBuffer.getEnqueuedDeserialized(0), 0, VARCHAR)).containsExactly("a", "b", "a", "b", "a", "b", "a", "b", "a", "b");
        }
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testSinglePartitionRowBlockWithNestedRleBuffers()
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        DataSize maxMemory = DataSize.ofBytes(1000);
        RowType rowType = RowType.anonymous(List.of(VARCHAR));

        Block rleField = RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("a".repeat(200)), 10);
        try (PagePartitioner partitioner = pagePartitioner(outputBuffer, rowType)
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .withMaxMemory(maxMemory)
                .withMemoryContext(memoryContext)
                .build()) {
            OperatorContext operatorContext = operatorContext();
            Page rowPage = new Page(RowBlock.fromFieldBlocks(10, new Block[] {rleField}));
            assertThat(rowPage.getSizeInBytes()).isGreaterThanOrEqualTo(maxMemory.toBytes());

            // RowPositionsAppender keeps the nested RLE field compact, so consecutive pages coalesce instead of bypassing the builder
            partitioner.partitionPage(rowPage, operatorContext);
            partitioner.partitionPage(rowPage, operatorContext);
            assertThat(outputBuffer.getEnqueued(0)).isEmpty();
        }

        assertThat(memoryContext.getBytes()).isZero();
        List<Slice> enqueued = outputBuffer.getEnqueued(0);
        assertThat(enqueued).hasSize(1);
        Page coalescedPage = PAGE_DESERIALIZER.deserialize(enqueued.getFirst());
        assertThat(coalescedPage.getPositionCount()).isEqualTo(20);
        RowBlock coalescedRowBlock = (RowBlock) coalescedPage.getBlock(0);
        assertThat(coalescedRowBlock.getFieldBlock(0)).isInstanceOf(RunLengthEncodedBlock.class);
        assertBlockEquals(VARCHAR, ((RunLengthEncodedBlock) coalescedRowBlock.getFieldBlock(0)).getValue(), ((RunLengthEncodedBlock) rleField).getValue());
    }

    @Test
    public void testBloomFilterDropsMissesAndPassesNullKeys()
    {
        PartitionFunction hashPartitioning = hashPartitionFunction();
        // the same partitions, from a function the output cannot tell is the system hash, so it hashes the keys again
        PartitionFunction opaquePartitioning = new PartitionFunction()
        {
            @Override
            public int partitionCount()
            {
                return hashPartitioning.partitionCount();
            }

            @Override
            public int getPartition(Page page, int position)
            {
                return hashPartitioning.getPartition(page, position);
            }
        };
        PartitionedBloomPayload filter = bloomFilter(hashPartitioning, new Page(createLongSequenceBlock(0, 100)));
        List<Long> keys = new ArrayList<>();
        for (long key = 0; key < 1_000; key++) {
            keys.add(key % 10 == 0 ? null : key);
        }
        Page page = new Page(createLongsBlock(keys));
        List<Object> survivors = bloomSurvivors(filter, hashPartitioning, page);
        // every build key and every null key passes, and most other keys do not
        assertThat(survivors).contains((Object) null).containsAll(LongStream.range(1, 100).filter(key -> key % 10 != 0).boxed().collect(toImmutableList()));
        assertThat(survivors.size()).isLessThan(page.getPositionCount() / 2);

        for (PartitionFunction partitioning : ImmutableList.of(hashPartitioning, opaquePartitioning)) {
            TestOutputBuffer outputBuffer = new TestOutputBuffer();
            BloomOutput output = bloomOutput(pagePartitioner(outputBuffer, BIGINT).withPartitionFunction(partitioning));
            output.publish(RuntimeConstraintSnapshot.finalSnapshot(BLOOM_REQUEST.constraintId(), 0, 1, filter));

            output.operator().addInput(page);
            output.operator().finish();

            assertEqualsIgnoreOrder(readLongs(outputBuffer.getEnqueuedDeserialized(), 0), survivors);
            assertThat(output.longMetric(ROWS_DROPPED)).isEqualTo(page.getPositionCount() - survivors.size());
            // the dropped rows' share of the page's bytes
            assertThat(output.longMetric(BYTES_DROPPED)).isEqualTo(page.getSizeInBytes() * (page.getPositionCount() - survivors.size()) / page.getPositionCount());
            assertThat(output.longMetric(REHASHED_ROWS)).isEqualTo(partitioning == hashPartitioning ? 0 : page.getPositionCount());
            assertThat(output.longMetric(STATE_PREFIX + "applied")).isEqualTo(1);
        }

        // a dictionary page of which fewer rows pass than are worth partitioning by column appends them one by one
        List<Long> misses = LongStream.range(100, 1_000).filter(key -> key % 10 != 0 && !survivors.contains(key)).limit(20).boxed().collect(toImmutableList());
        int[] ids = new int[30];
        for (int position = 0; position < ids.length; position++) {
            ids[position] = 2 + position % misses.size();
        }
        ids[5] = 0;
        ids[11] = 1;
        ids[17] = 0;
        Page dictionaryPage = new Page(DictionaryBlock.create(ids.length, createLongsBlock(ImmutableList.<Long>builder().add(3L, 7L).addAll(misses).build()), ids));
        TestOutputBuffer dictionaryBuffer = new TestOutputBuffer();
        BloomOutput dictionaryOutput = bloomOutput(pagePartitioner(dictionaryBuffer, BIGINT).withPartitionFunction(hashPartitioning));
        dictionaryOutput.publish(RuntimeConstraintSnapshot.finalSnapshot(BLOOM_REQUEST.constraintId(), 0, 1, filter));
        dictionaryOutput.operator().addInput(dictionaryPage);
        dictionaryOutput.operator().finish();
        assertThat(readLongs(dictionaryBuffer.getEnqueuedDeserialized(), 0)).containsExactlyInAnyOrder(3L, 7L, 3L);
        assertThat(dictionaryOutput.longMetric(ROWS_DROPPED)).isEqualTo(ids.length - 3);

        // a page whose rows are all dropped still seals the dictionary that the retained rows of the page before it share, so
        // the output reserves the 2 entries of 10 kB they reference
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        BloomOutput sealingOutput = bloomOutput(pagePartitioner(new TestOutputBuffer(), BIGINT, VARCHAR).withMemoryContext(memoryContext));
        // the even keys go to partition 0, and partition 1, which the odd keys go to, holds no build key
        sealingOutput.publish(RuntimeConstraintSnapshot.finalSnapshot(BLOOM_REQUEST.constraintId(), 0, 1, bloomFilter(new SumModuloPartitionFunction(PARTITION_COUNT, 0), new Page(createLongsBlock(0, 2, 4, 6)))));
        int[] sharedIds = new int[] {0, 1, 0, 1};
        sealingOutput.operator().addInput(new Page(createLongsBlock(0, 2, 4, 6), DictionaryBlock.create(4, createStringsBlock("a".repeat(10_000), "b".repeat(10_000)), sharedIds)));
        long reservedBytes = memoryContext.getBytes();
        sealingOutput.operator().addInput(new Page(createLongsBlock(1, 3, 5, 7), DictionaryBlock.create(4, createStringsBlock("c".repeat(10_000), "d".repeat(10_000)), sharedIds)));
        assertThat(memoryContext.getBytes()).isGreaterThanOrEqualTo(reservedBytes + 2 * 10_000);
        sealingOutput.operator().finish();
        assertThat(sealingOutput.longMetric(ROWS_DROPPED)).isEqualTo(4);

        // a request whose keys are in another order than the partitioning's hashes them again in its own order, so every
        // row matching a build key passes; the first 50 rows are the build keys
        PartitionFunction twoKeyPartitioning = new BucketPartitionFunction(
                HASH.createBucketFunction(ImmutableList.of(BIGINT, BIGINT), PARTITION_COUNT, HASH_COMPILER),
                IntStream.range(0, PARTITION_COUNT).toArray());
        Page twoKeyPage = new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100));
        long[] reversedHashes = new long[twoKeyPage.getPositionCount()];
        InterpretedHashGenerator.createChannelsHashGenerator(ImmutableList.of(BIGINT, BIGINT), new int[] {1, 0}, HASH_COMPILER)
                .hash(twoKeyPage, 0, twoKeyPage.getPositionCount(), reversedHashes);
        RuntimeConstraintPayload reversedFilter = null;
        for (int partition = 0; partition < PARTITION_COUNT; partition++) {
            SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(1024);
            for (int position = 0; position < 50; position++) {
                if (twoKeyPartitioning.getPartition(twoKeyPage, position) == partition) {
                    builder.insert(new long[] {reversedHashes[position]}, 1);
                }
            }
            PartitionedBloomPayload contribution = PartitionedBloomPayload.ofPartition(PARTITION_COUNT, ImmutableList.of(BIGINT, BIGINT), partition, builder.build());
            reversedFilter = reversedFilter == null ? contribution : reversedFilter.union(contribution);
        }
        TestOutputBuffer reversedBuffer = new TestOutputBuffer();
        RuntimeConstraintRequest reversedRequest = RuntimeConstraintRequest.bloomFilter(new PlanNodeId("join"), ImmutableList.of(1, 0));
        BloomOutput reversedOutput = bloomOutput(pagePartitioner(reversedBuffer, BIGINT, BIGINT).withPartitionChannels(0, 1).withPartitionFunction(twoKeyPartitioning), reversedRequest);
        reversedOutput.publish(RuntimeConstraintSnapshot.finalSnapshot(reversedRequest.constraintId(), 0, 1, reversedFilter));
        reversedOutput.operator().addInput(twoKeyPage);
        reversedOutput.operator().finish();
        assertThat(reversedOutput.longMetric(REHASHED_ROWS)).isEqualTo(twoKeyPage.getPositionCount());
        assertThat(reversedOutput.longMetric(ROWS_DROPPED)).isPositive();
        assertThat(readLongs(reversedBuffer.getEnqueuedDeserialized(), 0)).containsAll(LongStream.range(0, 50).boxed().collect(toImmutableList()));
    }

    @Test
    public void testBloomFilterNeverBindsReplicatedOrSaltedRows()
    {
        List<PagePartitionerBuilder> unfilteredOutputs = ImmutableList.of(
                pagePartitioner(new TestOutputBuffer(), BIGINT).withPartitionFunction(hashPartitionFunction()).replicate(),
                pagePartitioner(new TestOutputBuffer(), BIGINT).withPartitionFunction(hashPartitionFunction()).withNullChannel(0),
                // a salted row goes to a join task whose filter does not have its key
                pagePartitioner(new TestOutputBuffer(), BIGINT).withPartitionFunction(hashPartitionFunction())
                        .withSalting(new SaltingPartitionFunction.Factory(ImmutableList.of(BIGINT), new BlockTypeOperators(), TESTING_BLOCK_ENCODING_SERDE, new HotKeyTracker(() -> {}))));
        for (PagePartitionerBuilder unfilteredOutput : unfilteredOutputs) {
            BloomOutput output = bloomOutput(unfilteredOutput);

            assertThat(output.stoppedRequests()).containsExactly(BLOOM_REQUEST);
            output.operator().addInput(new Page(createLongsBlock(0L, 1L, null)));
            assertThat(output.operator().isBlocked().isDone()).isTrue();
            output.operator().finish();
            assertThat(output.bloomMetrics()).containsOnlyKeys(STATE_PREFIX + "unbound");
        }
    }

    @Test
    public void testBloomFilterShortCircuit()
    {
        PartitionFunction hashPartitioning = hashPartitionFunction();
        BloomOutput output = openBloomOutput(pagePartitioner(new TestOutputBuffer(), BIGINT).withPartitionFunction(hashPartitioning));
        PartitionedBloomPayload filter = bloomFilter(hashPartitioning, new Page(createLongSequenceBlock(0, 100)));
        output.publish(RuntimeConstraintSnapshot.finalSnapshot(BLOOM_REQUEST.constraintId(), 0, 1, filter));
        assertThat(output.bloomFilter().isActive()).isTrue();
        // every key is a build key, so each partition's filter passes every row it tests
        BlockBuilder keys = BIGINT.createFixedSizeBlockBuilder(10_000);
        for (int position = 0; position < 10_000; position++) {
            BIGINT.writeLong(keys, position % 100);
        }
        Page page = new Page(keys.build());

        // Two concurrent drivers of the task each use a partitioner of their own, and each tests fewer rows of a partition
        // than the cutoff needs. The task counts the rows of both, so both partitions stop testing.
        PartitionedOutputOperator second = output.createOperator();
        for (int i = 0; i < 8; i++) {
            output.operator().addInput(page);
            second.addInput(page);
        }
        output.operator().finish();
        second.finish();
        assertThat(output.longMetric(PARTITIONS_SHORT_CIRCUITED) + bloomMetric(second, PARTITIONS_SHORT_CIRCUITED)).isEqualTo(PARTITION_COUNT);
        assertThat(output.longMetric(ROWS_DROPPED) + bloomMetric(second, ROWS_DROPPED)).isZero();
        assertThat(output.bloomFilter().isActive()).isFalse();

        // so the task's later drivers test no rows
        PartitionedOutputOperator next = output.createOperator();
        next.addInput(page);
        next.finish();
        assertThat(bloomMetric(next, ROWS_TESTED)).isZero();
        assertThat(bloomMetric(next, STATE_PREFIX + "applied")).isEqualTo(1);
        output.factory().noMoreOperators();

        // A task that keeps no idle partitioner, and whose splits each test fewer rows of a partition than a partitioner
        // adds to the task's counts at once, stops testing too, as each operator adds its split's rows when it finishes.
        BloomOutput small = openBloomOutput(pagePartitioner(new TestOutputBuffer(), BIGINT).withPartitionFunction(hashPartitioning).withPagePartitionerPoolSize(0));
        small.publish(RuntimeConstraintSnapshot.finalSnapshot(BLOOM_REQUEST.constraintId(), 0, 1, filter));
        Page split = page.getRegion(0, PUBLISH_ROWS - 1);
        long shortCircuited = 0;
        for (int i = 0; i < 200; i++) {
            PartitionedOutputOperator operator = i == 0 ? small.operator() : small.createOperator();
            operator.addInput(split);
            operator.finish();
            shortCircuited += bloomMetric(operator, PARTITIONS_SHORT_CIRCUITED);
        }
        assertThat(shortCircuited).isEqualTo(PARTITION_COUNT);
        assertThat(small.bloomFilter().isActive()).isFalse();
        small.factory().noMoreOperators();

        // a partition that stops testing leaves the filter applied to the others, which still drop their misses: the even
        // keys go to partition 0, whose filter holds them all, and the odd keys to partition 1, whose filter holds none
        PartitionFunction evenOdd = new SumModuloPartitionFunction(PARTITION_COUNT, 0);
        TestOutputBuffer mixedBuffer = new TestOutputBuffer();
        BloomOutput mixed = bloomOutput(pagePartitioner(mixedBuffer, BIGINT).withPartitionFunction(evenOdd));
        mixed.publish(RuntimeConstraintSnapshot.finalSnapshot(BLOOM_REQUEST.constraintId(), 0, 1, bloomFilter(evenOdd, new Page(createLongsBlock(LongStream.range(0, 100).map(key -> key * 2).boxed().collect(toImmutableList()))))));
        BlockBuilder mixedKeys = BIGINT.createFixedSizeBlockBuilder(10_000);
        for (int position = 0; position < 10_000; position++) {
            BIGINT.writeLong(mixedKeys, position % 200);
        }
        Page mixedPage = new Page(mixedKeys.build());
        for (int i = 0; i < 20; i++) {
            mixed.operator().addInput(mixedPage);
        }
        mixed.operator().finish();
        assertThat(mixed.longMetric(PARTITIONS_SHORT_CIRCUITED)).isEqualTo(1);
        assertThat(mixed.bloomFilter().isActive()).isTrue();
        assertThat(mixed.longMetric(ROWS_DROPPED)).isEqualTo(20 * 5_000);
        assertThat(readLongs(mixedBuffer.getEnqueuedDeserialized(), 0)).hasSize(20 * 5_000).allMatch(key -> (long) key % 2 == 0);
    }

    @Test
    public void testBloomFilterWait()
            throws Exception
    {
        PartitionFunction hashPartitioning = hashPartitionFunction();
        Page page = new Page(createLongSequenceBlock(0, 10));
        RuntimeConstraintId constraintId = BLOOM_REQUEST.constraintId();

        PartitionedBloomPayload filter = bloomFilter(hashPartitioning, page.getRegion(0, 5));

        // the operator holds the page that starts its window, and the filter that wakes it applies to that page too
        TestOutputBuffer filteredBuffer = new TestOutputBuffer();
        BloomOutput filtered = bloomOutput(pagePartitioner(filteredBuffer, BIGINT).withPartitionFunction(hashPartitioning));
        filtered.operator().addInput(page);
        ListenableFuture<Void> blocked = filtered.operator().isBlocked();
        assertThat(blocked.isDone()).isFalse();
        assertThat(filtered.operator().needsInput()).isFalse();
        // the operator is charged for the page it holds until the window ends
        LocalMemoryContext heldPageMemory = filtered.operator().getOperatorContext().localUserMemoryContext();
        assertThat(heldPageMemory.getBytes()).isEqualTo(page.getRetainedSizeInBytes());
        filtered.publish(RuntimeConstraintSnapshot.finalSnapshot(constraintId, 0, 1, filter));
        blocked.get(10, SECONDS);
        assertThat(filtered.operator().needsInput()).isTrue();
        assertThat(heldPageMemory.getBytes()).isZero();
        filtered.operator().finish();
        assertThat(filtered.longMetric(ROWS_TESTED)).isEqualTo(page.getPositionCount());
        assertEqualsIgnoreOrder(readLongs(filteredBuffer.getEnqueuedDeserialized(), 0), bloomSurvivors(filter, hashPartitioning, page));
        assertThat(filtered.longMetric(WAIT_TIMEOUTS)).isZero();

        // a disabled filter wakes the operator too, which then partitions as an output without a filter does, building no
        // Bloom metrics for each page, and reports the filter's state once it finishes
        TestOutputBuffer disabledBuffer = new TestOutputBuffer();
        BloomOutput disabled = bloomOutput(pagePartitioner(disabledBuffer, BIGINT).withPartitionFunction(hashPartitioning));
        disabled.operator().addInput(page);
        blocked = disabled.operator().isBlocked();
        assertThat(blocked.isDone()).isFalse();
        disabled.publish(RuntimeConstraintSnapshot.terminal(constraintId, 0, 1, DISABLED));
        blocked.get(10, SECONDS);
        assertThat(disabled.bloomFilter().isActive()).isFalse();
        assertThat(disabled.operator().needsInput()).isTrue();
        disabled.operator().addInput(page);
        assertThat(disabled.bloomMetrics()).isEmpty();
        disabled.operator().finish();
        assertThat(disabled.longMetric(ROWS_TESTED)).isZero();
        assertThat(disabled.longMetric(STATE_PREFIX + "disabled")).isEqualTo(1);
        // the page held in the window goes out whole, as does the next
        assertThat(readLongs(disabledBuffer.getEnqueuedDeserialized(), 0)).hasSize(2 * page.getPositionCount());

        // so does a filter for other key types or another partition count, which does not fit the output
        for (PartitionedBloomPayload mismatched : ImmutableList.of(
                PartitionedBloomPayload.ofPartition(PARTITION_COUNT, ImmutableList.of(INTEGER), 0, new SplitBlockBloomFilterBuilder(1024).build()),
                PartitionedBloomPayload.ofPartition(PARTITION_COUNT + 1, ImmutableList.of(BIGINT), 0, new SplitBlockBloomFilterBuilder(1024).build()))) {
            BloomOutput output = bloomOutput(pagePartitioner(new TestOutputBuffer(), BIGINT).withPartitionFunction(hashPartitioning));
            output.operator().addInput(page);
            blocked = output.operator().isBlocked();
            assertThat(blocked.isDone()).isFalse();
            output.publish(RuntimeConstraintSnapshot.finalSnapshot(constraintId, 0, 1, mismatched));
            blocked.get(10, SECONDS);
            assertThat(output.bloomFilter().isActive()).isFalse();
            assertThat(output.operator().needsInput()).isTrue();
            output.operator().addInput(page);
            output.operator().finish();
            assertThat(output.longMetric(ROWS_TESTED)).isZero();
            assertThat(output.longMetric(STATE_PREFIX + "mismatched")).isEqualTo(1);
        }

        // with no wait, as by default, the operator holds no page back: its first page goes out whole, and the filter applies
        // to the pages after it arrives
        TestOutputBuffer unwaitedBuffer = new TestOutputBuffer();
        BloomOutput unwaited = openBloomOutput(pagePartitioner(unwaitedBuffer, BIGINT).withPartitionFunction(hashPartitioning), BLOOM_REQUEST, "0s");
        unwaited.factory().noMoreOperators();
        unwaited.operator().addInput(page);
        assertThat(unwaited.operator().isBlocked().isDone()).isTrue();
        assertThat(unwaited.operator().needsInput()).isTrue();
        assertThat(unwaited.operator().getOperatorContext().localUserMemoryContext().getBytes()).isZero();
        unwaited.publish(RuntimeConstraintSnapshot.finalSnapshot(constraintId, 0, 1, filter));
        unwaited.operator().addInput(page);
        unwaited.operator().finish();
        assertThat(unwaited.longMetric(ROWS_TESTED)).isEqualTo(page.getPositionCount());
        assertThat(unwaited.longMetric(WAITING_DRIVERS)).isZero();
        assertThat(unwaited.longMetric(WAIT_TIMEOUTS)).isZero();
        assertThat(readLongs(unwaitedBuffer.getEnqueuedDeserialized(), 0)).hasSize(page.getPositionCount() + bloomSurvivors(filter, hashPartitioning, page).size());

        ScheduledThreadPoolExecutor timerExecutor = new ScheduledThreadPoolExecutor(1, daemonThreadsNamed(getClass().getSimpleName() + "-timer-%s"));
        try {
            timerExecutor.setRemoveOnCancelPolicy(true);
            // Without a filter, the task's operators stop waiting at the deadline, and pass rows until the filter arrives.
            // The task counts one timeout for its window however many of its operators waited in it.
            TestOutputBuffer lateBuffer = new TestOutputBuffer();
            BloomOutput late = openBloomOutput(new PagePartitionerBuilder(executor, timerExecutor, lateBuffer).withTypes(BIGINT).withPartitionFunction(hashPartitioning));
            PartitionedOutputOperator sibling = late.createOperator();
            late.operator().addInput(page);
            sibling.addInput(page);
            assertThat(sibling.isBlocked().isDone()).isFalse();
            Runnable deadline = getOnlyElement(timerExecutor.getQueue());
            assertThat(timerExecutor.remove(deadline)).isTrue();
            deadline.run();
            late.operator().isBlocked().get(10, SECONDS);
            sibling.isBlocked().get(10, SECONDS);
            assertThat(late.bloomFilter().isActive()).isFalse();
            late.operator().addInput(page);
            assertThat(late.operator().needsInput()).isTrue();
            late.operator().finish();
            sibling.finish();
            assertThat(late.longMetric(WAIT_TIMEOUTS) + bloomMetric(sibling, WAIT_TIMEOUTS)).isEqualTo(1);
            assertThat(late.longMetric(WAITING_DRIVERS) + bloomMetric(sibling, WAITING_DRIVERS)).isEqualTo(2);
            assertThat(late.longMetric(ROWS_TESTED) + bloomMetric(sibling, ROWS_TESTED)).isZero();
            // the task waits once, so the operator of its next split, which reuses a pooled partitioner, does not wait again
            PartitionedOutputOperator next = late.createOperator();
            next.addInput(page);
            assertThat(next.isBlocked().isDone()).isTrue();
            // and the filter that arrives after the deadline applies to later pages
            late.publish(RuntimeConstraintSnapshot.finalSnapshot(constraintId, 0, 1, filter));
            assertThat(late.bloomFilter().isActive()).isTrue();
            next.addInput(page);
            next.finish();
            assertThat(bloomMetric(next, ROWS_TESTED)).isEqualTo(page.getPositionCount());
            assertThat(bloomMetric(next, ROWS_DROPPED)).isEqualTo(page.getPositionCount() - bloomSurvivors(filter, hashPartitioning, page).size());
            assertThat(bloomMetric(next, WAITING_DRIVERS)).isZero();
            late.factory().noMoreOperators();
            // the pages both operators held in the window go out whole, as do the two pages before the filter arrived, and the
            // pooled partitioners flush them once the factory closes its pool
            assertThat(readLongs(lateBuffer.getEnqueuedDeserialized(), 0)).hasSize(4 * page.getPositionCount() + bloomSurvivors(filter, hashPartitioning, page).size());

            // an operator whose input ends while it waits, as a one-page split's does, keeps waiting, so the filter that
            // arrives in the window applies to the page it holds
            TestOutputBuffer finishedBuffer = new TestOutputBuffer();
            BloomOutput finished = bloomOutput(new PagePartitionerBuilder(executor, timerExecutor, finishedBuffer).withTypes(BIGINT).withPartitionFunction(hashPartitioning));
            finished.operator().addInput(page);
            assertThat(timerExecutor.getQueue()).hasSize(1);
            finished.operator().finish();
            assertThat(finished.operator().isFinished()).isFalse();
            blocked = finished.operator().isBlocked();
            assertThat(blocked.isDone()).isFalse();
            finished.publish(RuntimeConstraintSnapshot.finalSnapshot(constraintId, 0, 1, filter));
            blocked.get(10, SECONDS);
            assertThat(timerExecutor.getQueue()).isEmpty();
            finished.operator().finish();
            assertThat(finished.operator().isFinished()).isTrue();
            assertEqualsIgnoreOrder(readLongs(finishedBuffer.getEnqueuedDeserialized(), 0), bloomSurvivors(filter, hashPartitioning, page));

            // closing an operator that still waits cancels its timer
            BloomOutput closed = bloomOutput(new PagePartitionerBuilder(executor, timerExecutor, new TestOutputBuffer()).withTypes(BIGINT).withPartitionFunction(hashPartitioning));
            closed.operator().addInput(page);
            assertThat(closed.operator().isBlocked().isDone()).isFalse();
            assertThat(timerExecutor.getQueue()).hasSize(1);
            closed.operator().close();
            assertThat(timerExecutor.getQueue()).isEmpty();
        }
        finally {
            timerExecutor.shutdownNow();
        }
    }

    private BloomOutput bloomOutput(PagePartitionerBuilder outputBuilder)
    {
        return bloomOutput(outputBuilder, BLOOM_REQUEST);
    }

    private BloomOutput bloomOutput(PagePartitionerBuilder outputBuilder, RuntimeConstraintRequest request)
    {
        BloomOutput output = openBloomOutput(outputBuilder, request, "1h");
        output.factory().noMoreOperators();
        return output;
    }

    /// An output whose factory takes more operators, as a task's does while it runs splits.
    private BloomOutput openBloomOutput(PagePartitionerBuilder outputBuilder)
    {
        return openBloomOutput(outputBuilder, BLOOM_REQUEST, "1h");
    }

    private BloomOutput openBloomOutput(PagePartitionerBuilder outputBuilder, RuntimeConstraintRequest request, String waitTimeout)
    {
        OperatorFactory factory = outputBuilder.buildPartitionedOutputOperatorFactory();
        PipelineContext pipelineContext = outputBuilder.buildPipelineContext();
        TaskRuntimeConstraintManager manager = new TaskRuntimeConstraintManager(
                new TaskId(new StageId(new QueryId("query"), 0), 0, 0),
                0,
                newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"),
                () -> {});
        Session session = Session.builder(TEST_SESSION)
                .setSystemProperty(BLOOM_DYNAMIC_FILTERING_WAIT_TIMEOUT, waitTimeout)
                .build();
        List<RuntimeConstraintRequest> stoppedRequests = new ArrayList<>();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager, session, stoppedRequests::add);
        factory.propagateRuntimeConstraint(request, _ -> {}, context);
        PartitionedOutputOperator operator = (PartitionedOutputOperator) factory.createOperator(pipelineContext.addDriverContext());
        return new BloomOutput(factory, pipelineContext, operator, manager, stoppedRequests);
    }

    private record BloomOutput(
            OperatorFactory factory,
            PipelineContext pipelineContext,
            PartitionedOutputOperator operator,
            TaskRuntimeConstraintManager manager,
            List<RuntimeConstraintRequest> stoppedRequests)
    {
        PartitionedOutputOperator createOperator()
        {
            return (PartitionedOutputOperator) factory.createOperator(pipelineContext.addDriverContext());
        }

        PartitionedOutputBloomFilter bloomFilter()
        {
            return ((PartitionedOutputOperatorFactory) factory).getBloomFilter();
        }

        /// Delivers the snapshot as the coordinator does: a reference, and for a FINAL snapshot the payload the task fetches.
        void publish(RuntimeConstraintSnapshot snapshot)
        {
            RuntimeConstraintSnapshotReference reference = snapshot.payload().isEmpty()
                    ? RuntimeConstraintSnapshotReference.terminal(snapshot)
                    : RuntimeConstraintSnapshotReference.finalSnapshot(snapshot.constraintId(), snapshot.generation(), snapshot.version(), URI.create("http://coordinator/v1/runtimeconstraint/" + snapshot.constraintId()), 1024);
            RuntimeConstraintUpdateBatch batch = new RuntimeConstraintUpdateBatch(RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION, 1, 0, ImmutableList.of(reference));
            assertThat(manager.applyUpdates(batch, _ -> immediateFuture(snapshot.payload().orElseThrow()))).isTrue();
        }

        Map<String, Metric<?>> bloomMetrics()
        {
            return PartitionedOutputOperator.bloomFilterMetrics(operator.getOperatorContext().getOperatorStats().getMetrics()).getMetrics();
        }

        long longMetric(String name)
        {
            return bloomMetric(operator, name);
        }
    }

    private static long bloomMetric(PartitionedOutputOperator operator, String name)
    {
        return ((LongCount) PartitionedOutputOperator.bloomFilterMetrics(operator.getOperatorContext().getOperatorStats().getMetrics()).getMetrics().get(name)).getTotal();
    }

    private static PartitionFunction hashPartitionFunction()
    {
        return new BucketPartitionFunction(
                HASH.createBucketFunction(ImmutableList.of(BIGINT), PARTITION_COUNT, HASH_COMPILER),
                IntStream.range(0, PARTITION_COUNT).toArray());
    }

    /// The Bloom filter of the build keys of each partition, as the join's build tasks contribute them.
    private static PartitionedBloomPayload bloomFilter(PartitionFunction partitionFunction, Page buildKeys)
    {
        long[] hashes = rawHashes(buildKeys);
        RuntimeConstraintPayload filter = null;
        for (int partition = 0; partition < partitionFunction.partitionCount(); partition++) {
            SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(1024);
            for (int position = 0; position < buildKeys.getPositionCount(); position++) {
                if (partitionFunction.getPartition(buildKeys, position) == partition) {
                    builder.insert(new long[] {hashes[position]}, 1);
                }
            }
            PartitionedBloomPayload contribution = PartitionedBloomPayload.ofPartition(partitionFunction.partitionCount(), ImmutableList.of(BIGINT), partition, builder.build());
            filter = filter == null ? contribution : filter.union(contribution);
        }
        return (PartitionedBloomPayload) filter;
    }

    /// The keys of the rows that pass the filter of their partition: the null keys and the keys the filter may hold.
    private static List<Object> bloomSurvivors(PartitionedBloomPayload filter, PartitionFunction partitionFunction, Page page)
    {
        long[] hashes = rawHashes(page);
        List<Object> survivors = new ArrayList<>();
        Block keys = page.getBlock(0);
        for (int position = 0; position < page.getPositionCount(); position++) {
            if (keys.isNull(position)) {
                survivors.add(null);
            }
            else if (filter.mightContain(partitionFunction.getPartition(page, position), hashes[position])) {
                survivors.add(BIGINT.getLong(keys, position));
            }
        }
        return survivors;
    }

    private static long[] rawHashes(Page keys)
    {
        long[] hashes = new long[keys.getPositionCount()];
        createPagePrefixHashGenerator(ImmutableList.of(BIGINT), HASH_COMPILER).hash(keys, 0, keys.getPositionCount(), hashes);
        return hashes;
    }

    private static List<Long> oddLongs(int from, int to)
    {
        return IntStream.range(from, to)
                .mapToObj(i -> 2L * i + 1)
                .collect(toImmutableList());
    }

    private static List<Long> oddLongsWithLeadingNull(int from, int to)
    {
        List<Long> values = new ArrayList<>(to - from + 1);
        values.add(null);
        values.addAll(oddLongs(from, to));
        return values;
    }

    private static Block nullableOddLongsWithoutNulls(int from, int to)
    {
        Block block = createLongsBlock(oddLongsWithLeadingNull(from, to)).getRegion(1, to - from);
        assertThat(block.mayHaveNull()).isTrue();
        return block;
    }

    private void testOutputEqualsInput(Type type, PartitioningMode mode1, PartitioningMode mode2)
    {
        TestOutputBuffer outputBuffer = new TestOutputBuffer();
        PagePartitionerBuilder pagePartitionerBuilder = pagePartitioner(outputBuffer, BIGINT, type, type);
        PagePartitioner multiPartitionPartitioner = pagePartitionerBuilder.build();
        Page input = new Page(
                createLongSequenceBlock(0, POSITIONS_PER_PAGE), // partition block
                createBlockForType(type, POSITIONS_PER_PAGE),
                createBlockForType(type, POSITIONS_PER_PAGE));

        List<Object> expected = readChannel(Stream.of(input, input), 1, type);

        mode1.partitionPage(multiPartitionPartitioner, input);
        mode2.partitionPage(multiPartitionPartitioner, input);

        multiPartitionPartitioner.close();

        List<Object> multiPartitionedOutput = readChannel(outputBuffer.getEnqueuedDeserialized(), 1, type);
        assertEqualsIgnoreOrder(multiPartitionedOutput, expected); // output of the PagePartitioner can be reordered
        outputBuffer.clear();

        // Test single partition output matches input
        PagePartitioner singlePartitionPartitioner = pagePartitionerBuilder
                .withPartitionFunction(new SinglePartitionFailIfCalled())
                .build();
        OperatorContext operatorContext = operatorContext();
        singlePartitionPartitioner.partitionPage(input, operatorContext);
        singlePartitionPartitioner.partitionPage(input, operatorContext);
        singlePartitionPartitioner.close();
        List<Object> singlePartitionedOutput = readChannel(outputBuffer.getEnqueuedDeserialized(), 1, type);
        assertThat(singlePartitionedOutput).isEqualTo(expected);
    }

    private static Block createBlockForType(Type type, int positionsPerPage)
    {
        return createRandomBlockForType(type, positionsPerPage, 0.2f);
    }

    // a serializer keeps its page output buffer for reuse
    private static long serializerRetainedSize(Page page)
    {
        PageSerializer serializer = PAGES_SERDE_FACTORY.createSerializer(Optional.empty());
        splitAndSerializePage(page, serializer, _ -> {});
        return serializer.getRetainedSizeInBytes();
    }

    // the partitioner keeps the partition of each position and the positions sorted by partition, grown to the largest page
    // partitioned by column, and the per-partition counts and offsets, with counts in 4 lanes for up to 16 partitions
    private static long scratchRetainedSize(int partitionCount, int partitionPerPositionLength, int partitionedPositionsLength)
    {
        checkArgument(partitionCount <= 16, "counts of more than 16 partitions are kept in a single lane");
        return sizeOfIntArray(partitionPerPositionLength) + sizeOfIntArray(partitionedPositionsLength) + sizeOfIntArray((partitionCount + 1) * 4) + sizeOfIntArray(partitionCount + 2) +
                // no dictionary run has been sealed
                new DictionarySealScratch().getRetainedSizeInBytes();
    }

    private static void processPages(PagePartitioner pagePartitioner, PartitioningMode partitioningMode, Page... pages)
    {
        for (Page page : pages) {
            partitioningMode.partitionPage(pagePartitioner, page);
        }
        pagePartitioner.close();
    }

    private static List<Object> readLongs(Stream<Page> pages, int channel)
    {
        return readChannel(pages, channel, BIGINT);
    }

    private static List<Object> readChannel(Stream<Page> pages, int channel, Type type)
    {
        List<Object> result = new ArrayList<>();

        pages.forEach(page -> {
            Block block = page.getBlock(channel);
            for (int i = 0; i < block.getPositionCount(); i++) {
                if (block.isNull(i)) {
                    result.add(null);
                }
                else {
                    result.add(type.getObjectValue(block, i));
                }
            }
        });
        return unmodifiableList(result);
    }

    private PagePartitionerBuilder pagePartitioner(TestOutputBuffer outputBuffer, Type... types)
    {
        return pagePartitioner(ImmutableList.copyOf(types), outputBuffer);
    }

    private PagePartitionerBuilder pagePartitioner(List<Type> types, TestOutputBuffer outputBuffer)
    {
        return pagePartitioner(outputBuffer).withTypes(types);
    }

    private PagePartitionerBuilder pagePartitioner(TestOutputBuffer outputBuffer)
    {
        return new PagePartitionerBuilder(executor, scheduledExecutor, outputBuffer);
    }

    private enum PartitioningMode
    {
        ROW_WISE {
            @Override
            public void partitionPage(PagePartitioner pagePartitioner, Page page)
            {
                pagePartitioner.partitionPageByRow(page);
            }
        },
        COLUMNAR {
            @Override
            public void partitionPage(PagePartitioner pagePartitioner, Page page)
            {
                pagePartitioner.partitionPageByColumn(page);
            }
        };

        public abstract void partitionPage(PagePartitioner pagePartitioner, Page page);
    }

    public static class PagePartitionerBuilder
    {
        public static final PositionsAppenderFactory POSITIONS_APPENDER_FACTORY = new PositionsAppenderFactory();
        private final OutputBuffer outputBuffer;
        private final DriverContextBuilder driverContextBuilder;

        private List<Integer> partitionChannels = ImmutableList.of(0);
        private List<Optional<NullableValue>> partitionConstants = ImmutableList.of();
        private PartitionFunction partitionFunction = new SumModuloPartitionFunction(PARTITION_COUNT, 0);
        private boolean shouldReplicate;
        private OptionalInt nullChannel = OptionalInt.empty();
        private List<Type> types;
        private DataSize maxMemory = PARTITION_MAX_MEMORY;
        private AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        private int pagePartitionerPoolSize = 1;
        private Optional<SaltingPartitionFunction.Factory> saltingPartitionFunctionFactory = Optional.empty();

        PagePartitionerBuilder(ExecutorService executor, ScheduledExecutorService scheduledExecutor, OutputBuffer outputBuffer)
        {
            this.outputBuffer = requireNonNull(outputBuffer, "outputBuffer is null");
            this.driverContextBuilder = new DriverContextBuilder(executor, scheduledExecutor);
        }

        public PagePartitionerBuilder withPartitionChannels(Integer... partitionChannels)
        {
            return withPartitionChannels(ImmutableList.copyOf(partitionChannels));
        }

        public PagePartitionerBuilder withPartitionChannels(List<Integer> partitionChannels)
        {
            this.partitionChannels = partitionChannels;
            return this;
        }

        public PagePartitionerBuilder withPartitionConstants(List<Optional<NullableValue>> partitionConstants)
        {
            this.partitionConstants = partitionConstants;
            return this;
        }

        public PagePartitionerBuilder withHashChannels(int... hashChannels)
        {
            return withPartitionFunction(new SumModuloPartitionFunction(PARTITION_COUNT, hashChannels));
        }

        public PagePartitionerBuilder withPartitionFunction(PartitionFunction partitionFunction)
        {
            this.partitionFunction = partitionFunction;
            return this;
        }

        public PagePartitionerBuilder replicate()
        {
            return withShouldReplicate(true);
        }

        public PagePartitionerBuilder withShouldReplicate(boolean shouldReplicate)
        {
            this.shouldReplicate = shouldReplicate;
            return this;
        }

        public PagePartitionerBuilder withNullChannel(int nullChannel)
        {
            return withNullChannel(OptionalInt.of(nullChannel));
        }

        public PagePartitionerBuilder withNullChannel(OptionalInt nullChannel)
        {
            this.nullChannel = nullChannel;
            return this;
        }

        public PagePartitionerBuilder withTypes(Type... types)
        {
            return withTypes(ImmutableList.copyOf(types));
        }

        public PagePartitionerBuilder withTypes(List<Type> types)
        {
            this.types = types;
            return this;
        }

        public PagePartitionerBuilder withMemoryContext(AggregatedMemoryContext memoryContext)
        {
            this.memoryContext = memoryContext;
            return this;
        }

        public PagePartitionerBuilder withMaxMemory(DataSize maxMemory)
        {
            this.maxMemory = maxMemory;
            return this;
        }

        public PagePartitionerBuilder withPagePartitionerPoolSize(int pagePartitionerPoolSize)
        {
            this.pagePartitionerPoolSize = pagePartitionerPoolSize;
            return this;
        }

        public PagePartitionerBuilder withSalting(SaltingPartitionFunction.Factory saltingPartitionFunctionFactory)
        {
            this.saltingPartitionFunctionFactory = Optional.of(saltingPartitionFunctionFactory);
            return this;
        }

        public PartitionedOutputOperator buildPartitionedOutputOperator()
        {
            return getOnlyElement(buildPartitionedOutputOperators(1));
        }

        /**
         * Builds operators from one factory for drivers of one pipeline, so they share the page partitioner pool.
         */
        public List<PartitionedOutputOperator> buildPartitionedOutputOperators(int count)
        {
            PipelineContext pipelineContext = buildPipelineContext();
            OperatorFactory factory = buildPartitionedOutputOperatorFactory();
            ImmutableList.Builder<PartitionedOutputOperator> operators = ImmutableList.builder();
            for (int i = 0; i < count; i++) {
                operators.add((PartitionedOutputOperator) factory.createOperator(pipelineContext.addDriverContext()));
            }
            factory.noMoreOperators();
            return operators.build();
        }

        public PipelineContext buildPipelineContext()
        {
            return driverContextBuilder.buildPipelineContext();
        }

        public OperatorFactory buildPartitionedOutputOperatorFactory()
        {
            OutputFactory operatorFactory = new PartitionedOutputOperator.PartitionedOutputFactory(
                    partitionFunction,
                    partitionChannels,
                    partitionConstants,
                    shouldReplicate,
                    nullChannel,
                    outputBuffer,
                    maxMemory,
                    POSITIONS_APPENDER_FACTORY,
                    Optional.empty(),
                    memoryContext,
                    pagePartitionerPoolSize,
                    Optional.empty(),
                    saltingPartitionFunctionFactory,
                    HASH_COMPILER);
            return operatorFactory.createOutputOperator(0, new PlanNodeId("plan-node-0"), types, Function.identity(), PAGES_SERDE_FACTORY);
        }

        public PagePartitioner build()
        {
            return new PagePartitioner(
                    partitionFunction,
                    partitionChannels,
                    partitionConstants,
                    shouldReplicate,
                    nullChannel,
                    outputBuffer,
                    PAGES_SERDE_FACTORY,
                    types,
                    maxMemory,
                    POSITIONS_APPENDER_FACTORY,
                    Optional.empty(),
                    memoryContext,
                    true);
        }
    }

    public static class DriverContextBuilder
    {
        private final ExecutorService executor;
        private final ScheduledExecutorService scheduledExecutor;

        DriverContextBuilder(ExecutorService executor, ScheduledExecutorService scheduledExecutor)
        {
            this.executor = requireNonNull(executor, "executor is null");
            this.scheduledExecutor = requireNonNull(scheduledExecutor, "scheduledExecutor is null");
        }

        public DriverContext buildDriverContext()
        {
            return buildPipelineContext().addDriverContext();
        }

        public PipelineContext buildPipelineContext()
        {
            return TestingTaskContext.builder(executor, scheduledExecutor, TEST_SESSION)
                    .setMemoryPoolSize(MAX_MEMORY)
                    .build()
                    .addPipelineContext(0, true, true, false);
        }
    }

    private static class PeakMemoryReservationHandler
            implements MemoryReservationHandler
    {
        private long reservedBytes;
        private long peakReservedBytes;

        @Override
        public ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
        {
            reservedBytes += delta;
            peakReservedBytes = max(peakReservedBytes, reservedBytes);
            return immediateVoidFuture();
        }

        @Override
        public boolean tryReserveMemory(String allocationTag, long delta)
        {
            reserveMemory(allocationTag, delta);
            return true;
        }

        public void resetPeak()
        {
            peakReservedBytes = reservedBytes;
        }

        public long getPeakReservedBytes()
        {
            return peakReservedBytes;
        }
    }

    public static class TestOutputBuffer
            implements OutputBuffer
    {
        private final Multimap<Integer, Slice> enqueued = LinkedListMultimap.create();
        private final List<Integer> enqueuedPageCounts = new ArrayList<>();
        private RuntimeException throwOnEnqueue;

        @Override
        public boolean usesExternalStorage()
        {
            return false;
        }

        public Stream<Page> getEnqueuedDeserialized()
        {
            return getEnqueued().stream().map(PAGE_DESERIALIZER::deserialize);
        }

        public List<Slice> getEnqueued()
        {
            return ImmutableList.copyOf(enqueued.values());
        }

        public List<Integer> getEnqueuedPageCounts()
        {
            return ImmutableList.copyOf(enqueuedPageCounts);
        }

        public void clear()
        {
            enqueued.clear();
            enqueuedPageCounts.clear();
        }

        public Stream<Page> getEnqueuedDeserialized(int partition)
        {
            return getEnqueued(partition).stream().map(PAGE_DESERIALIZER::deserialize);
        }

        public List<Slice> getEnqueued(int partition)
        {
            Collection<Slice> serializedPages = enqueued.get(partition);
            return ImmutableList.copyOf(serializedPages);
        }

        public void throwOnEnqueue(RuntimeException throwOnEnqueue)
        {
            this.throwOnEnqueue = throwOnEnqueue;
        }

        @Override
        public void enqueue(int partition, List<Slice> pages)
        {
            if (throwOnEnqueue != null) {
                throw throwOnEnqueue;
            }
            enqueued.putAll(partition, pages);
            enqueuedPageCounts.add(pages.size());
        }

        @Override
        public OutputBufferInfo getInfo()
        {
            return null;
        }

        @Override
        public OutputBufferInfo getSummarizedInfo()
        {
            return null;
        }

        @Override
        public BufferState getState()
        {
            return BufferState.NO_MORE_BUFFERS;
        }

        @Override
        public double getUtilization()
        {
            return 0;
        }

        @Override
        public OutputBufferStatus getStatus()
        {
            return OutputBufferStatus.initial();
        }

        @Override
        public void addStateChangeListener(StateMachine.StateChangeListener<BufferState> stateChangeListener) {}

        @Override
        public void setOutputBuffers(OutputBuffers newOutputBuffers) {}

        @Override
        public ListenableFuture<BufferResult> get(OutputBufferId bufferId, long token, DataSize maxSize)
        {
            return null;
        }

        @Override
        public ListenableFuture<BufferResult> readAhead(OutputBufferId bufferId, long readerId, long sequenceId, long maxBytes)
        {
            return null;
        }

        @Override
        public void acknowledge(OutputBufferId bufferId, long token) {}

        @Override
        public void destroy(OutputBufferId bufferId) {}

        @Override
        public ListenableFuture<Void> isFull()
        {
            return immediateVoidFuture();
        }

        @Override
        public void enqueue(List<Slice> pages)
        {
            enqueued.putAll(0, pages);
            enqueuedPageCounts.add(pages.size());
        }

        @Override
        public void setNoMorePages() {}

        @Override
        public void destroy() {}

        @Override
        public void abort() {}

        @Override
        public long getPeakMemoryUsage()
        {
            return 0;
        }

        @Override
        public Optional<Throwable> getFailureCause()
        {
            return Optional.empty();
        }
    }

    private record SumModuloPartitionFunction(int partitionCount, int... hashChannels)
            implements PartitionFunction
    {
        private SumModuloPartitionFunction
        {
            checkArgument(partitionCount > 0);
        }

        @Override
        public int getPartition(Page page, int position)
        {
            long value = 0;
            for (int hashChannel : hashChannels) {
                value += BIGINT.getLong(page.getBlock(hashChannel), position);
            }

            return toIntExact(Math.abs(value) % partitionCount);
        }
    }

    private static final class SinglePartitionFailIfCalled
            implements PartitionFunction
    {
        @Override
        public int partitionCount()
        {
            return 1;
        }

        @Override
        public int getPartition(Page page, int position)
        {
            throw new UnsupportedOperationException("getPartition should not be called on single partitioned outputs");
        }
    }
}
