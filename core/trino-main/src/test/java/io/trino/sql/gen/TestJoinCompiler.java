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
package io.trino.sql.gen;

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import io.trino.block.BlockAssertions;
import io.trino.operator.InterpretedHashGenerator;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PagesHashStrategy;
import io.trino.operator.SimplePagesHashStrategy;
import io.trino.operator.join.JoinHashSupplier;
import io.trino.operator.join.LookupSource;
import io.trino.operator.join.LookupSourceSupplier;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.type.AbstractLongType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeOperatorDeclaration;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.JoinCompiler.LookupSourceSupplierFactory;
import io.trino.sql.gen.JoinCompiler.PagesHashStrategyFactory;
import io.trino.type.BlockTypeOperators;
import io.trino.type.BlockTypeOperators.BlockPositionEqual;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.operator.HashArraySizeSupplier.defaultHashArraySizeSupplier;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.SyntheticAddress.encodeSyntheticAddress;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static io.trino.spi.function.OperatorType.COMPARISON_UNORDERED_LAST;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.function.OperatorType.READ_VALUE;
import static io.trino.spi.function.OperatorType.XX_HASH_64;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TypeOperatorDeclaration.extractOperatorDeclaration;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingSession.testSession;
import static java.lang.invoke.MethodHandles.lookup;
import static java.util.Arrays.asList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestJoinCompiler
{
    private final TypeOperators typeOperators = new TypeOperators();
    private final BlockTypeOperators blockTypeOperators = new BlockTypeOperators(typeOperators);
    private final JoinCompiler joinCompiler = new JoinCompiler(typeOperators);

    @Test
    void testHashStrategyIsSharedWithLookupSourceFactory()
    {
        // a compiler of its own, so the assertion does not depend on what other tests compiled
        JoinCompiler joinCompiler = new JoinCompiler(typeOperators);
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        List<Integer> joinChannels = ImmutableList.of(0);

        // the lookup source takes its strategy from the cache rather than compiling its own
        joinCompiler.compileLookupSourceFactory(types, joinChannels, OptionalInt.empty(), Optional.empty());
        assertThat(joinCompiler.getHashStrategiesStats().getLoadCount()).isEqualTo(1);

        // so the equivalent factory reuses that strategy instead of compiling a second one
        joinCompiler.compilePagesHashStrategyFactory(types, joinChannels);
        assertThat(joinCompiler.getHashStrategiesStats().getLoadCount()).isEqualTo(1);
    }

    @Test
    void testGeneratedClassTopologyAndCaching()
    {
        JoinCompiler compiler = new JoinCompiler(typeOperators);

        PagesHashStrategyFactory firstHashFactory = compiler.compilePagesHashStrategyFactory(bigintTypes(1), channelIndexes(1));
        PagesHashStrategyFactory secondHashFactory = compiler.compilePagesHashStrategyFactory(bigintTypes(1), channelIndexes(1));
        PagesHashStrategy firstStrategy = firstHashFactory.createPagesHashStrategy(channels(1, 1));
        PagesHashStrategy secondStrategy = secondHashFactory.createPagesHashStrategy(channels(1, 1));
        Class<?> hashStrategyClass = firstStrategy.getClass();
        assertThat(secondStrategy.getClass()).isSameAs(hashStrategyClass);
        assertThat(hashStrategyClass).isAssignableTo(PagesHashStrategy.class);

        LookupSourceSupplierFactory firstLookupFactory = compiler.compileLookupSourceFactory(bigintTypes(1), channelIndexes(1), OptionalInt.empty(), Optional.empty());
        LookupSourceSupplierFactory secondLookupFactory = compiler.compileLookupSourceFactory(bigintTypes(1), channelIndexes(1), OptionalInt.empty(), Optional.empty());
        assertThat(secondLookupFactory).isSameAs(firstLookupFactory);

        LongArrayList addresses = new LongArrayList();
        addresses.add(encodeSyntheticAddress(0, 0));
        IntArrayList positionCounts = new IntArrayList();
        positionCounts.add(1);
        InterpretedHashGenerator hashGenerator = InterpretedHashGenerator.createChannelsHashGenerator(
                bigintTypes(1),
                new int[] {0},
                new NullSafeHashCompiler(typeOperators));
        LookupSourceSupplier supplier = firstLookupFactory.createLookupSourceSupplier(
                testSession(),
                addresses,
                channels(1, 1),
                positionCounts,
                Optional.empty(),
                OptionalInt.empty(),
                ImmutableList.of(),
                defaultHashArraySizeSupplier(),
                channelIndexes(1),
                hashGenerator);
        Class<?> lookupSupplierClass = supplier.getClass();
        assertThat(lookupSupplierClass).isNotSameAs(JoinHashSupplier.class);
        assertThat(lookupSupplierClass.getName()).isEqualTo(JoinHashSupplier.class.getName());
        assertThat(lookupSupplierClass).isAssignableTo(LookupSourceSupplier.class);
        assertThat(lookupSupplierClass.getClassLoader()).isNotSameAs(JoinHashSupplier.class.getClassLoader());
        assertThat(lookupSupplierClass.getClassLoader()).isNotSameAs(hashStrategyClass.getClassLoader());

        try (LookupSource lookupSource = supplier.get()) {
            assertThat(lookupSource.getJoinPositionCount()).isEqualTo(1);
        }
    }

    @Test
    void testPluginOperatorVisibility()
            throws ReflectiveOperationException
    {
        Class<? extends Type> pluginTypeClass = IsolatedClass.isolateClass(
                getClass().getClassLoader(),
                Type.class,
                TestingPluginType.class);
        assertThat(pluginTypeClass).isNotSameAs(TestingPluginType.class);
        Type pluginType = pluginTypeClass.getConstructor().newInstance();

        PagesHashStrategyFactory factory = new JoinCompiler(new TypeOperators())
                .compilePagesHashStrategyFactory(ImmutableList.of(pluginType), ImmutableList.of(0));
        ObjectArrayList<Block> blocks = new ObjectArrayList<>();
        blocks.add(longBlock(3, 10));
        PagesHashStrategy strategy = factory.createPagesHashStrategy(ImmutableList.of(blocks));
        Page page = new Page(blocks.get(0));

        assertThat(strategy.hashRow(1, page)).isEqualTo(341);
        assertThat(strategy.positionIdenticalToRow(0, 1, 1, page)).isTrue();
        assertThat(strategy.positionEqualsRowIgnoreNulls(0, 1, 1, page)).isTrue();
        assertThat(strategy.getClass().getClassLoader()).isNotSameAs(pluginTypeClass.getClassLoader());
    }

    @Test
    void testAuxiliaryMethodsAndShortCircuit()
    {
        ObjectArrayList<Block> firstChannel = new ObjectArrayList<>();
        firstChannel.add(BlockAssertions.createLongsBlock(11L, 12L, null));
        ObjectArrayList<Block> secondChannel = new ObjectArrayList<>();
        secondChannel.add(BlockAssertions.createLongsBlock(21L, 22L, null));
        PagesHashStrategy mappedStrategy = joinCompiler.compilePagesHashStrategyFactory(bigintTypes(2), channelIndexes(2))
                .createPagesHashStrategy(ImmutableList.of(firstChannel, secondChannel));
        Page swappedPage = new Page(secondChannel.get(0), firstChannel.get(0));
        assertThat(mappedStrategy.positionIdenticalToRow(0, 1, 1, swappedPage, new int[] {1, 0})).isTrue();
        assertThat(mappedStrategy.positionIdenticalToRow(0, 1, 1, swappedPage, new int[] {0, 1})).isFalse();
        assertThat(mappedStrategy.positionIdenticalToRow(0, 2, 2, swappedPage, new int[] {1, 0})).isTrue();
        assertThat(mappedStrategy.positionIdenticalToRow(0, 2, 1, swappedPage, new int[] {1, 0})).isFalse();

        ObjectArrayList<Block> sortChannel = new ObjectArrayList<>();
        sortChannel.add(BlockAssertions.createLongsBlock(1L, 2L, 1L, null));
        LookupSourceSupplierFactory sortedFactory = joinCompiler.compileLookupSourceFactory(
                bigintTypes(1),
                channelIndexes(1),
                OptionalInt.of(0),
                Optional.empty());
        PagesHashStrategy sortedStrategy = sortedFactory.pagesHashStrategyFactory()
                .createPagesHashStrategy(ImmutableList.of(sortChannel));
        assertThat(sortedStrategy.compareSortChannelPositions(0, 0, 0, 1)).isNegative();
        assertThat(sortedStrategy.compareSortChannelPositions(0, 1, 0, 0)).isPositive();
        assertThat(sortedStrategy.compareSortChannelPositions(0, 0, 0, 2)).isZero();
        assertThat(sortedStrategy.isSortChannelPositionNull(0, 0)).isFalse();
        assertThat(sortedStrategy.isSortChannelPositionNull(0, 3)).isTrue();

        assertThatThrownBy(() -> mappedStrategy.compareSortChannelPositions(0, 0, 0, 0))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> mappedStrategy.isSortChannelPositionNull(0, 0))
                .isInstanceOf(UnsupportedOperationException.class);

        Type countingType = new TestingPluginType();
        ObjectArrayList<Block> countingFirst = new ObjectArrayList<>();
        countingFirst.add(BlockAssertions.createLongsBlock(1));
        ObjectArrayList<Block> countingSecond = new ObjectArrayList<>();
        countingSecond.add(BlockAssertions.createLongsBlock(999));
        PagesHashStrategy countingStrategy = joinCompiler.compilePagesHashStrategyFactory(
                        ImmutableList.of(countingType, countingType),
                        channelIndexes(2))
                .createPagesHashStrategy(ImmutableList.of(countingFirst, countingSecond));

        TestingPluginType.resetEqualCalls();
        Page earlyMismatch = new Page(BlockAssertions.createLongsBlock(2), BlockAssertions.createLongsBlock(999));
        assertThat(countingStrategy.positionEqualsRowIgnoreNulls(0, 0, 0, earlyMismatch)).isFalse();
        assertThat(TestingPluginType.getEqualCalls()).isEqualTo(1);

        Page lateThrow = new Page(BlockAssertions.createLongsBlock(1), BlockAssertions.createLongsBlock(999));
        assertThatThrownBy(() -> countingStrategy.positionEqualsRowIgnoreNulls(0, 0, 0, lateThrow))
                .isInstanceOf(AssertionError.class)
                .hasMessage("throwing equality value evaluated");
    }

    @Test
    void testWideJoinChannels()
    {
        int channelCount = 524;
        PagesHashStrategyFactory factory = joinCompiler.compilePagesHashStrategyFactory(bigintTypes(channelCount), channelIndexes(channelCount));
        PagesHashStrategy strategy = factory.createPagesHashStrategy(channels(channelCount, 2));
        Page matchingPage = page(channelCount, 2);
        Page mismatchedPage = pageWithLastChannelOffset(channelCount, 2, 1);
        int[] identityChannels = IntStream.range(0, channelCount).toArray();

        assertThat(strategy.getChannelCount()).isEqualTo(channelCount);
        assertThat(strategy.hashRow(0, matchingPage)).isNotEqualTo(strategy.hashRow(1, matchingPage));
        assertThat(strategy.hashRow(0, matchingPage)).isNotEqualTo(strategy.hashRow(0, mismatchedPage));
        assertThat(strategy.positionIdenticalToRow(0, 0, 0, matchingPage)).isTrue();
        assertThat(strategy.positionIdenticalToRow(0, 0, 0, mismatchedPage)).isFalse();
        assertThat(strategy.positionIdenticalToRow(0, 0, 0, matchingPage, identityChannels)).isTrue();
        assertThat(strategy.positionIdenticalToRow(0, 0, 0, mismatchedPage, identityChannels)).isFalse();
        assertThat(strategy.positionEqualsRowIgnoreNulls(0, 0, 0, matchingPage)).isTrue();
        assertThat(strategy.positionEqualsRowIgnoreNulls(0, 0, 0, mismatchedPage)).isFalse();
        assertThat(strategy.positionIdenticalToPosition(0, 0, 0, 0)).isTrue();
        assertThat(strategy.positionIdenticalToPosition(0, 0, 0, 1)).isFalse();
        assertThat(strategy.positionEqualsPositionIgnoreNulls(0, 0, 0, 0)).isTrue();
        assertThat(strategy.positionEqualsPositionIgnoreNulls(0, 0, 0, 1)).isFalse();
        assertThat(strategy.rowIdenticalToRow(0, matchingPage, 0, matchingPage)).isTrue();
        assertThat(strategy.rowIdenticalToRow(0, matchingPage, 0, mismatchedPage)).isFalse();
    }

    @Test
    void testConstructorSizeLimitIsReportedAsCompilerLimit()
    {
        // 4,200 final channel_i field assignments exceed the 65,535-byte JVM constructor code limit
        assertThatThrownBy(() -> joinCompiler.compilePagesHashStrategyFactory(bigintTypes(4_200), channelIndexes(1)))
                .isInstanceOf(TrinoException.class)
                .satisfies(failure -> assertThat(((TrinoException) failure).getErrorCode())
                        .isEqualTo(QUERY_EXCEEDED_COMPILER_LIMIT.toErrorCode()));
    }

    @Test
    void testEmptyChannels()
    {
        // compile hash strategy with empty join channels
        PagesHashStrategyFactory pagesHashStrategyFactory = joinCompiler.compilePagesHashStrategyFactory(ImmutableList.of(BIGINT), ImmutableList.of());

        // create hash strategy with a single channel blocks
        ObjectArrayList<Block> channel = new ObjectArrayList<>();
        channel.add(BlockAssertions.createStringSequenceBlock(10, 20));
        channel.add(BlockAssertions.createStringSequenceBlock(20, 30));
        channel.add(BlockAssertions.createStringSequenceBlock(15, 25));

        List<ObjectArrayList<Block>> channels = ImmutableList.of(channel);
        PagesHashStrategy hashStrategy = pagesHashStrategyFactory.createPagesHashStrategy(channels);

        assertThat(hashStrategy.getChannelCount()).isEqualTo(1);
        assertThat(hashStrategy.getSizeInBytes()).isGreaterThan(0L);
        assertThat(hashStrategy.hashRow(0, new Page(channel.get(0)))).isEqualTo(0L);
        assertThat(hashStrategy.positionEqualsPositionIgnoreNulls(0, 5, 0, 5)).isTrue();
        assertThat(hashStrategy.positionIdenticalToPosition(0, 5, 0, 5)).isTrue();
        assertThat(hashStrategy.positionIdenticalToRow(0, 5, 5, new Page(channel.get(0)))).isTrue();
        assertThat(hashStrategy.rowIdenticalToRow(5, new Page(channel.get(0)), 5, new Page(channel.get(0)))).isTrue();
        assertThat(hashStrategy.positionEqualsRowIgnoreNulls(0, 5, 5, new Page(channel.get(0)))).isTrue();
        assertThat(hashStrategy.positionEqualsPositionIgnoreNulls(0, 5, 0, 5)).isTrue();
    }

    @Test
    public void testSingleChannel()
    {
        List<Type> joinTypes = ImmutableList.of(VARCHAR);
        List<Integer> joinChannels = Ints.asList(0);

        // compile a single channel hash strategy
        PagesHashStrategyFactory pagesHashStrategyFactory = joinCompiler.compilePagesHashStrategyFactory(joinTypes, joinChannels);

        // create hash strategy with a single channel blocks -- make sure there is some overlap in values
        ObjectArrayList<Block> channel = new ObjectArrayList<>();
        channel.add(BlockAssertions.createStringSequenceBlock(10, 20));
        channel.add(BlockAssertions.createStringSequenceBlock(20, 30));
        channel.add(BlockAssertions.createStringSequenceBlock(15, 25));

        List<ObjectArrayList<Block>> channels = ImmutableList.of(channel);
        PagesHashStrategy hashStrategy = pagesHashStrategyFactory.createPagesHashStrategy(channels);

        // verify channel count
        assertThat(hashStrategy.getChannelCount()).isEqualTo(1);

        BlockTypeOperators blockTypeOperators = new BlockTypeOperators();
        BlockPositionEqual equalOperator = blockTypeOperators.getEqualOperator(VARCHAR);
        BlockPositionIsIdentical identicalOperator = blockTypeOperators.getIdenticalOperator(VARCHAR);

        // verify hashStrategy is consistent with equals and hash code from block
        for (int leftBlockIndex = 0; leftBlockIndex < channel.size(); leftBlockIndex++) {
            Block leftBlock = channel.get(leftBlockIndex);

            PageBuilder pageBuilder = new PageBuilder(ImmutableList.of(VARCHAR));

            for (int leftBlockPosition = 0; leftBlockPosition < leftBlock.getPositionCount(); leftBlockPosition++) {
                // position must be equal to itself
                assertThat(hashStrategy.positionEqualsPositionIgnoreNulls(leftBlockIndex, leftBlockPosition, leftBlockIndex, leftBlockPosition)).isTrue();

                // check equality of every position against every other position in the block
                for (int rightBlockIndex = 0; rightBlockIndex < channel.size(); rightBlockIndex++) {
                    Block rightBlock = channel.get(rightBlockIndex);
                    for (int rightBlockPosition = 0; rightBlockPosition < rightBlock.getPositionCount(); rightBlockPosition++) {
                        boolean expected = equalOperator.equalNullSafe(leftBlock, leftBlockPosition, rightBlock, rightBlockPosition);
                        boolean expectedIdentical = identicalOperator.isIdentical(leftBlock, leftBlockPosition, rightBlock, rightBlockPosition);
                        assertThat(hashStrategy.positionIdenticalToRow(leftBlockIndex, leftBlockPosition, rightBlockPosition, new Page(rightBlock))).isEqualTo(expectedIdentical);
                        assertThat(hashStrategy.rowIdenticalToRow(leftBlockPosition, new Page(leftBlock), rightBlockPosition, new Page(rightBlock))).isEqualTo(expectedIdentical);
                        assertThat(hashStrategy.positionEqualsRowIgnoreNulls(leftBlockIndex, leftBlockPosition, rightBlockPosition, new Page(rightBlock))).isEqualTo(expected);
                        assertThat(hashStrategy.positionEqualsPositionIgnoreNulls(leftBlockIndex, leftBlockPosition, rightBlockIndex, rightBlockPosition)).isEqualTo(expected);
                        assertThat(hashStrategy.positionIdenticalToPosition(leftBlockIndex, leftBlockPosition, rightBlockIndex, rightBlockPosition)).isEqualTo(expectedIdentical);
                    }
                }

                // check equality of every position against every other position in the block cursor
                for (int rightBlockIndex = 0; rightBlockIndex < channel.size(); rightBlockIndex++) {
                    Block rightBlock = channel.get(rightBlockIndex);
                    for (int rightBlockPosition = 0; rightBlockPosition < rightBlock.getPositionCount(); rightBlockPosition++) {
                        boolean expected = equalOperator.equalNullSafe(leftBlock, leftBlockPosition, rightBlock, rightBlockPosition);
                        boolean expectedIdentical = identicalOperator.isIdentical(leftBlock, leftBlockPosition, rightBlock, rightBlockPosition);
                        assertThat(hashStrategy.positionIdenticalToRow(leftBlockIndex, leftBlockPosition, rightBlockPosition, new Page(rightBlock))).isEqualTo(expectedIdentical);
                        assertThat(hashStrategy.rowIdenticalToRow(leftBlockPosition, new Page(leftBlock), rightBlockPosition, new Page(rightBlock))).isEqualTo(expectedIdentical);
                        assertThat(hashStrategy.positionEqualsRowIgnoreNulls(leftBlockIndex, leftBlockPosition, rightBlockPosition, new Page(rightBlock))).isEqualTo(expected);
                        assertThat(hashStrategy.positionEqualsPositionIgnoreNulls(leftBlockIndex, leftBlockPosition, rightBlockIndex, rightBlockPosition)).isEqualTo(expected);
                        assertThat(hashStrategy.positionIdenticalToPosition(leftBlockIndex, leftBlockPosition, rightBlockIndex, rightBlockPosition)).isEqualTo(expectedIdentical);
                    }
                }

                // write position to output block
                pageBuilder.declarePosition();
                hashStrategy.appendTo(leftBlockIndex, leftBlockPosition, pageBuilder, 0);
            }

            // verify output block matches
            assertBlockEquals(VARCHAR, pageBuilder.build().getBlock(0), leftBlock);
        }
    }

    @Test
    public void testMultiChannel()
    {
        // compile a single channel hash strategy
        List<Type> types = ImmutableList.of(VARCHAR, VARCHAR, BIGINT, DOUBLE, BOOLEAN, VARCHAR);
        List<Type> outputTypes = ImmutableList.of(VARCHAR, BIGINT, DOUBLE, BOOLEAN, VARCHAR);
        List<Integer> joinChannels = Ints.asList(1, 2, 3, 4);
        List<Integer> outputChannels = Ints.asList(1, 2, 3, 4, 0);

        // crate hash strategy with a single channel blocks -- make sure there is some overlap in values
        ObjectArrayList<Block> extraChannel = new ObjectArrayList<>();
        extraChannel.add(BlockAssertions.createStringSequenceBlock(10, 20));
        extraChannel.add(BlockAssertions.createStringSequenceBlock(20, 30));
        extraChannel.add(BlockAssertions.createStringSequenceBlock(15, 25));
        ObjectArrayList<Block> varcharChannel = new ObjectArrayList<>();
        varcharChannel.add(BlockAssertions.createStringSequenceBlock(10, 20));
        varcharChannel.add(BlockAssertions.createStringSequenceBlock(20, 30));
        varcharChannel.add(BlockAssertions.createStringSequenceBlock(15, 25));
        ObjectArrayList<Block> longChannel = new ObjectArrayList<>();
        longChannel.add(BlockAssertions.createLongSequenceBlock(10, 20));
        longChannel.add(BlockAssertions.createLongSequenceBlock(20, 30));
        longChannel.add(BlockAssertions.createLongSequenceBlock(15, 25));
        ObjectArrayList<Block> doubleChannel = new ObjectArrayList<>();
        doubleChannel.add(BlockAssertions.createDoubleSequenceBlock(10, 20));
        doubleChannel.add(BlockAssertions.createDoubleSequenceBlock(20, 30));
        doubleChannel.add(BlockAssertions.createDoubleSequenceBlock(15, 25));
        ObjectArrayList<Block> booleanChannel = new ObjectArrayList<>();
        booleanChannel.add(BlockAssertions.createBooleanSequenceBlock(10, 20));
        booleanChannel.add(BlockAssertions.createBooleanSequenceBlock(20, 30));
        booleanChannel.add(BlockAssertions.createBooleanSequenceBlock(15, 25));
        ObjectArrayList<Block> extraUnusedChannel = new ObjectArrayList<>();
        extraUnusedChannel.add(BlockAssertions.createBooleanSequenceBlock(10, 20));
        extraUnusedChannel.add(BlockAssertions.createBooleanSequenceBlock(20, 30));
        extraUnusedChannel.add(BlockAssertions.createBooleanSequenceBlock(15, 25));

        List<ObjectArrayList<Block>> channels = ImmutableList.of(extraChannel, varcharChannel, longChannel, doubleChannel, booleanChannel, extraUnusedChannel);
        PagesHashStrategyFactory pagesHashStrategyFactory = joinCompiler.compilePagesHashStrategyFactory(types, joinChannels, Optional.of(outputChannels));
        PagesHashStrategy hashStrategy = pagesHashStrategyFactory.createPagesHashStrategy(channels);
        // todo add tests for filter function
        PagesHashStrategy expectedHashStrategy = new SimplePagesHashStrategy(types, outputChannels, channels, joinChannels, Optional.empty(), blockTypeOperators);

        // verify channel count
        assertThat(hashStrategy.getChannelCount()).isEqualTo(outputChannels.size());
        // verify size
        int instanceSize = instanceSize(hashStrategy.getClass());
        long sizeInBytes = instanceSize +
                (channels.size() > 0 ? sizeOf(channels.get(0).elements()) * channels.size() : 0) +
                channels.stream()
                        .flatMap(List::stream)
                        .mapToLong(Block::getRetainedSizeInBytes)
                        .sum();
        assertThat(hashStrategy.getSizeInBytes()).isEqualTo(sizeInBytes);

        // verify hashStrategy is consistent with equals and hash code from block
        for (int leftBlockIndex = 0; leftBlockIndex < varcharChannel.size(); leftBlockIndex++) {
            PageBuilder pageBuilder = new PageBuilder(outputTypes);

            Block[] leftBlocks = new Block[4];
            leftBlocks[0] = varcharChannel.get(leftBlockIndex);
            leftBlocks[1] = longChannel.get(leftBlockIndex);
            leftBlocks[2] = doubleChannel.get(leftBlockIndex);
            leftBlocks[3] = booleanChannel.get(leftBlockIndex);

            int leftPositionCount = varcharChannel.get(leftBlockIndex).getPositionCount();
            for (int leftBlockPosition = 0; leftBlockPosition < leftPositionCount; leftBlockPosition++) {
                // position must be equal to itself
                assertThat(hashStrategy.positionEqualsPositionIgnoreNulls(leftBlockIndex, leftBlockPosition, leftBlockIndex, leftBlockPosition)).isTrue();
                assertThat(hashStrategy.positionIdenticalToPosition(leftBlockIndex, leftBlockPosition, leftBlockIndex, leftBlockPosition)).isTrue();

                // check equality of every position against every other position in the block
                for (int rightBlockIndex = 0; rightBlockIndex < varcharChannel.size(); rightBlockIndex++) {
                    Block rightBlock = varcharChannel.get(rightBlockIndex);
                    for (int rightBlockPosition = 0; rightBlockPosition < rightBlock.getPositionCount(); rightBlockPosition++) {
                        assertThat(hashStrategy.positionEqualsPositionIgnoreNulls(leftBlockIndex, leftBlockPosition, rightBlockIndex, rightBlockPosition)).isEqualTo(expectedHashStrategy.positionEqualsPositionIgnoreNulls(leftBlockIndex, leftBlockPosition, rightBlockIndex, rightBlockPosition));
                        assertThat(hashStrategy.positionIdenticalToPosition(leftBlockIndex, leftBlockPosition, rightBlockIndex, rightBlockPosition)).isEqualTo(expectedHashStrategy.positionIdenticalToPosition(leftBlockIndex, leftBlockPosition, rightBlockIndex, rightBlockPosition));
                    }
                }

                // check equality of every position against every other position in the block cursor
                for (int rightBlockIndex = 0; rightBlockIndex < varcharChannel.size(); rightBlockIndex++) {
                    Block[] rightBlocks = new Block[4];
                    rightBlocks[0] = varcharChannel.get(rightBlockIndex);
                    rightBlocks[1] = longChannel.get(rightBlockIndex);
                    rightBlocks[2] = doubleChannel.get(rightBlockIndex);
                    rightBlocks[3] = booleanChannel.get(rightBlockIndex);

                    int rightPositionCount = varcharChannel.get(rightBlockIndex).getPositionCount();
                    for (int rightPosition = 0; rightPosition < rightPositionCount; rightPosition++) {
                        boolean expected = expectedHashStrategy.positionEqualsRowIgnoreNulls(leftBlockIndex, leftBlockPosition, rightPosition, new Page(rightBlocks));
                        boolean expectedIdentical = expectedHashStrategy.positionIdenticalToRow(leftBlockIndex, leftBlockPosition, rightPosition, new Page(rightBlocks));

                        assertThat(hashStrategy.positionIdenticalToRow(leftBlockIndex, leftBlockPosition, rightPosition, new Page(rightBlocks))).isEqualTo(expectedIdentical);
                        assertThat(hashStrategy.rowIdenticalToRow(leftBlockPosition, new Page(leftBlocks), rightPosition, new Page(rightBlocks))).isEqualTo(expectedIdentical);
                        assertThat(hashStrategy.positionEqualsRowIgnoreNulls(leftBlockIndex, leftBlockPosition, rightPosition, new Page(rightBlocks))).isEqualTo(expected);
                    }
                }

                // write position to output block
                pageBuilder.declarePosition();
                hashStrategy.appendTo(leftBlockIndex, leftBlockPosition, pageBuilder, 0);
            }

            // verify output block matches
            Page page = pageBuilder.build();
            assertPageEquals(outputTypes, page, new Page(
                    varcharChannel.get(leftBlockIndex),
                    longChannel.get(leftBlockIndex),
                    doubleChannel.get(leftBlockIndex),
                    booleanChannel.get(leftBlockIndex),
                    extraChannel.get(leftBlockIndex)));
        }
    }

    @Test
    public void testHashRowMatchesInterpretedHashGenerator()
    {
        // hashRow on the JoinCompiler-generated PagesHashStrategy must agree with
        // InterpretedHashGenerator on every row. DefaultPagesHash builds with the latter,
        // and non-batched probe paths hash via the former; any divergence would silently
        // drop join matches there.
        List<Type> joinTypes = ImmutableList.of(VARCHAR, BIGINT, DOUBLE, BOOLEAN);
        int[] joinChannelsArray = {0, 1, 2, 3};

        PagesHashStrategyFactory pagesHashStrategyFactory = joinCompiler.compilePagesHashStrategyFactory(joinTypes, Ints.asList(joinChannelsArray));
        InterpretedHashGenerator hashGenerator = InterpretedHashGenerator.createChannelsHashGenerator(joinTypes, joinChannelsArray, new NullSafeHashCompiler(typeOperators));

        ObjectArrayList<Block> varcharChannel = new ObjectArrayList<>();
        varcharChannel.add(BlockAssertions.createStringSequenceBlock(10, 20));
        varcharChannel.add(BlockAssertions.createStringSequenceBlock(15, 25));
        ObjectArrayList<Block> longChannel = new ObjectArrayList<>();
        longChannel.add(BlockAssertions.createLongSequenceBlock(10, 20));
        longChannel.add(BlockAssertions.createLongSequenceBlock(15, 25));
        ObjectArrayList<Block> doubleChannel = new ObjectArrayList<>();
        doubleChannel.add(BlockAssertions.createDoubleSequenceBlock(10, 20));
        doubleChannel.add(BlockAssertions.createDoubleSequenceBlock(15, 25));
        ObjectArrayList<Block> booleanChannel = new ObjectArrayList<>();
        booleanChannel.add(BlockAssertions.createBooleanSequenceBlock(10, 20));
        booleanChannel.add(BlockAssertions.createBooleanSequenceBlock(15, 25));

        PagesHashStrategy pagesHashStrategy = pagesHashStrategyFactory.createPagesHashStrategy(
                ImmutableList.of(varcharChannel, longChannel, doubleChannel, booleanChannel));

        for (int blockIndex = 0; blockIndex < varcharChannel.size(); blockIndex++) {
            Block[] joinBlocks = {
                    varcharChannel.get(blockIndex),
                    longChannel.get(blockIndex),
                    doubleChannel.get(blockIndex),
                    booleanChannel.get(blockIndex),
            };
            int positionCount = joinBlocks[0].getPositionCount();
            Page page = new Page(joinBlocks);

            long[] batchedHashes = new long[positionCount];
            hashGenerator.hashBlocksBatched(joinBlocks, batchedHashes, 0, positionCount);

            for (int position = 0; position < positionCount; position++) {
                long hashRow = pagesHashStrategy.hashRow(position, page);
                long hashPosition = hashGenerator.hashPosition(position, page);
                assertThat(hashRow).isEqualTo(hashPosition);
                assertThat(hashRow).isEqualTo(batchedHashes[position]);
            }
        }
    }

    @Test
    void testStructuralChannel()
    {
        // ARRAY equality has a nullable return; compiling the hash strategy must adapt it to DEFAULT_ON_NULL.
        Type arrayType = new ArrayType(BIGINT);
        List<Integer> joinChannels = Ints.asList(0);

        PagesHashStrategyFactory pagesHashStrategyFactory = joinCompiler.compilePagesHashStrategyFactory(ImmutableList.of(arrayType), joinChannels);

        ObjectArrayList<Block> channel = new ObjectArrayList<>();
        channel.add(BlockAssertions.createArrayBigintBlock(asList(
                asList(1L, 2L),
                asList(1L, null),
                null,
                asList(1L, 2L),
                asList(3L))));

        PagesHashStrategy hashStrategy = pagesHashStrategyFactory.createPagesHashStrategy(ImmutableList.of(channel));

        assertThat(hashStrategy.getChannelCount()).isEqualTo(1);

        BlockTypeOperators blockTypeOperators = new BlockTypeOperators();
        BlockPositionEqual equalOperator = blockTypeOperators.getEqualOperator(arrayType);
        BlockPositionIsIdentical identicalOperator = blockTypeOperators.getIdenticalOperator(arrayType);

        Block block = channel.get(0);
        for (int leftPosition = 0; leftPosition < block.getPositionCount(); leftPosition++) {
            for (int rightPosition = 0; rightPosition < block.getPositionCount(); rightPosition++) {
                boolean expectedIdentical = identicalOperator.isIdentical(block, leftPosition, block, rightPosition);
                assertThat(hashStrategy.positionIdenticalToPosition(0, leftPosition, 0, rightPosition)).isEqualTo(expectedIdentical);
                assertThat(hashStrategy.positionIdenticalToRow(0, leftPosition, rightPosition, new Page(block))).isEqualTo(expectedIdentical);
                assertThat(hashStrategy.rowIdenticalToRow(leftPosition, new Page(block), rightPosition, new Page(block))).isEqualTo(expectedIdentical);

                // positionEquals*IgnoreNulls callers guarantee non-null inputs; a non-null array with a null element compares as no match.
                if (!block.isNull(leftPosition) && !block.isNull(rightPosition)) {
                    boolean expected = equalOperator.equal(block, leftPosition, block, rightPosition);
                    assertThat(hashStrategy.positionEqualsPositionIgnoreNulls(0, leftPosition, 0, rightPosition)).isEqualTo(expected);
                    assertThat(hashStrategy.positionEqualsRowIgnoreNulls(0, leftPosition, rightPosition, new Page(block))).isEqualTo(expected);
                }
            }
        }
    }

    @Test
    void testManyOutputChannels()
    {
        // the per-channel appendTo code of 3000 channels exceeds the 64KB JVM method size limit unless it is split
        int channelCount = 3000;
        ImmutableList.Builder<Type> typesBuilder = ImmutableList.builder();
        ImmutableList.Builder<ObjectArrayList<Block>> channels = ImmutableList.builder();
        for (int channel = 0; channel < channelCount; channel++) {
            ObjectArrayList<Block> blocks = new ObjectArrayList<>();
            if (channel % 2 == 0) {
                typesBuilder.add(BIGINT);
                blocks.add(BlockAssertions.createLongSequenceBlock(channel, channel + 3));
            }
            else {
                typesBuilder.add(VARCHAR);
                blocks.add(BlockAssertions.createStringSequenceBlock(channel, channel + 3));
            }
            channels.add(blocks);
        }
        List<Type> types = typesBuilder.build();
        // output the channels in reverse order, so each output position maps to a different channel
        List<Integer> outputChannels = IntStream.range(0, channelCount)
                .map(channel -> channelCount - 1 - channel)
                .boxed()
                .collect(toImmutableList());
        List<Type> outputTypes = outputChannels.stream()
                .map(types::get)
                .collect(toImmutableList());

        PagesHashStrategy hashStrategy = joinCompiler.compilePagesHashStrategyFactory(types, Ints.asList(0), Optional.of(outputChannels))
                .createPagesHashStrategy(channels.build());

        assertThat(hashStrategy.getChannelCount()).isEqualTo(channelCount);

        // appendTo the page builder at a non-zero output channel offset, after a leading BIGINT column
        PageBuilder pageBuilder = new PageBuilder(ImmutableList.<Type>builder().add(BIGINT).addAll(outputTypes).build());
        int position = 2;
        pageBuilder.declarePosition();
        BIGINT.writeLong(pageBuilder.getBlockBuilder(0), -1);
        hashStrategy.appendTo(0, position, pageBuilder, 1);

        Page page = pageBuilder.build();
        assertThat(BIGINT.getLong(page.getBlock(0), 0)).isEqualTo(-1);
        for (int output = 0; output < channelCount; output++) {
            int channel = channelCount - 1 - output;
            Block pageBlock = page.getBlock(output + 1);
            if (channel % 2 == 0) {
                assertThat(BIGINT.getLong(pageBlock, 0)).isEqualTo(channel + position);
            }
            else {
                assertThat(VARCHAR.getSlice(pageBlock, 0).toStringUtf8()).isEqualTo(String.valueOf(channel + position));
            }
        }
    }

    @Test
    public void testIdentical()
    {
        List<Type> joinTypes = ImmutableList.of(DOUBLE);
        List<Integer> joinChannels = Ints.asList(0);

        // compile a single channel hash strategy
        PagesHashStrategyFactory pagesHashStrategyFactory = joinCompiler.compilePagesHashStrategyFactory(joinTypes, joinChannels);

        // create hash strategy with a single channel blocks -- make sure there is some overlap in values
        ObjectArrayList<Block> channel = new ObjectArrayList<>();
        channel.add(BlockAssertions.createDoubleSequenceBlock(10, 20));
        channel.add(BlockAssertions.createDoublesBlock(Double.NaN, null, Double.NaN, 1.0, null));
        channel.add(BlockAssertions.createDoubleSequenceBlock(20, 30));
        channel.add(BlockAssertions.createDoubleSequenceBlock(15, 25));

        PagesHashStrategy hashStrategy = pagesHashStrategyFactory.createPagesHashStrategy(ImmutableList.of(channel));

        // verify channel count
        assertThat(hashStrategy.getChannelCount()).isEqualTo(1);

        BlockTypeOperators blockTypeOperators = new BlockTypeOperators();
        BlockPositionIsIdentical identicalOperator = blockTypeOperators.getIdenticalOperator(DOUBLE);

        // verify hashStrategy is consistent with DISTINCT from block
        for (int leftBlockIndex = 0; leftBlockIndex < channel.size(); leftBlockIndex++) {
            Block leftBlock = channel.get(leftBlockIndex);

            for (int leftBlockPosition = 0; leftBlockPosition < leftBlock.getPositionCount(); leftBlockPosition++) {
                // position must not be distinct from itself
                assertThat(hashStrategy.positionIdenticalToPosition(leftBlockIndex, leftBlockPosition, leftBlockIndex, leftBlockPosition)).isTrue();

                // check distinctiveness of every position against every other position in the block
                for (int rightBlockIndex = 0; rightBlockIndex < channel.size(); rightBlockIndex++) {
                    Block rightBlock = channel.get(rightBlockIndex);
                    for (int rightBlockPosition = 0; rightBlockPosition < rightBlock.getPositionCount(); rightBlockPosition++) {
                        boolean expectedIdentical = identicalOperator.isIdentical(leftBlock, leftBlockPosition, rightBlock, rightBlockPosition);
                        assertThat(hashStrategy.positionIdenticalToRow(leftBlockIndex, leftBlockPosition, rightBlockPosition, new Page(rightBlock))).isEqualTo(expectedIdentical);
                        assertThat(hashStrategy.rowIdenticalToRow(leftBlockPosition, new Page(leftBlock), rightBlockPosition, new Page(rightBlock))).isEqualTo(expectedIdentical);
                        assertThat(hashStrategy.positionIdenticalToPosition(leftBlockIndex, leftBlockPosition, rightBlockIndex, rightBlockPosition)).isEqualTo(expectedIdentical);
                    }
                }

                // check equality of every position against every other position in the block cursor
                for (int rightBlockIndex = 0; rightBlockIndex < channel.size(); rightBlockIndex++) {
                    Block rightBlock = channel.get(rightBlockIndex);
                    for (int rightBlockPosition = 0; rightBlockPosition < rightBlock.getPositionCount(); rightBlockPosition++) {
                        boolean expectedIdentical = identicalOperator.isIdentical(leftBlock, leftBlockPosition, rightBlock, rightBlockPosition);
                        assertThat(hashStrategy.positionIdenticalToRow(leftBlockIndex, leftBlockPosition, rightBlockPosition, new Page(rightBlock))).isEqualTo(expectedIdentical);
                        assertThat(hashStrategy.rowIdenticalToRow(leftBlockPosition, new Page(leftBlock), rightBlockPosition, new Page(rightBlock))).isEqualTo(expectedIdentical);
                        assertThat(hashStrategy.positionIdenticalToPosition(leftBlockIndex, leftBlockPosition, rightBlockIndex, rightBlockPosition)).isEqualTo(expectedIdentical);
                    }
                }
            }
        }
    }

    private static List<Type> bigintTypes(int channelCount)
    {
        return IntStream.range(0, channelCount)
                .mapToObj(_ -> (Type) BIGINT)
                .collect(toImmutableList());
    }

    private static List<Integer> channelIndexes(int channelCount)
    {
        return IntStream.range(0, channelCount)
                .boxed()
                .collect(toImmutableList());
    }

    private static List<ObjectArrayList<Block>> channels(int channelCount, int positions)
    {
        ImmutableList.Builder<ObjectArrayList<Block>> channels = ImmutableList.builder();
        for (int channel = 0; channel < channelCount; channel++) {
            ObjectArrayList<Block> blocks = new ObjectArrayList<>();
            blocks.add(longBlock(positions, channel * 1_000L));
            channels.add(blocks);
        }
        return channels.build();
    }

    private static Page page(int channelCount, int positions)
    {
        return pageWithLastChannelOffset(channelCount, positions, 0);
    }

    private static Page pageWithLastChannelOffset(int channelCount, int positions, long lastChannelDelta)
    {
        Block[] blocks = new Block[channelCount];
        for (int channel = 0; channel < channelCount; channel++) {
            long offset = channel * 1_000L;
            if (channel == channelCount - 1) {
                offset += lastChannelDelta;
            }
            blocks[channel] = longBlock(positions, offset);
        }
        return new Page(positions, blocks);
    }

    private static Block longBlock(int positions, long offset)
    {
        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(positions);
        for (int position = 0; position < positions; position++) {
            BIGINT.writeLong(builder, offset + position);
        }
        return builder.build();
    }

    public static final class TestingPluginType
            extends AbstractLongType
    {
        private static final long THROWING_VALUE = 999;
        private static final TypeOperatorDeclaration TYPE_OPERATORS = extractOperatorDeclaration(TestingPluginType.class, lookup(), long.class);
        private static final AtomicInteger EQUAL_CALLS = new AtomicInteger();

        public TestingPluginType()
        {
            super(new TypeDescriptor("join_plugin_type"));
        }

        @Override
        public String getDisplayName()
        {
            return "join_plugin_type";
        }

        @Override
        public TypeOperatorDeclaration getTypeOperatorDeclaration(TypeOperators typeOperators)
        {
            return TYPE_OPERATORS;
        }

        @Override
        public Object getObjectValue(Block block, int position)
        {
            if (block.isNull(position)) {
                return null;
            }
            return getLong(block, position);
        }

        @ScalarOperator(READ_VALUE)
        private static long read(@BlockPosition LongArrayBlock block, @BlockIndex int position)
        {
            return block.getLong(position);
        }

        @ScalarOperator(EQUAL)
        private static boolean equal(long left, long right)
        {
            EQUAL_CALLS.incrementAndGet();
            if (left == THROWING_VALUE || right == THROWING_VALUE) {
                throw new AssertionError("throwing equality value evaluated");
            }
            return left == right;
        }

        @ScalarOperator(HASH_CODE)
        private static long hashCodeOperator(long value)
        {
            return value * 31;
        }

        @ScalarOperator(XX_HASH_64)
        private static long xxHash64(long value)
        {
            return value * 37;
        }

        @ScalarOperator(COMPARISON_UNORDERED_LAST)
        private static long compare(long left, long right)
        {
            return Long.compare(left, right);
        }

        static void resetEqualCalls()
        {
            EQUAL_CALLS.set(0);
        }

        static int getEqualCalls()
        {
            return EQUAL_CALLS.get();
        }
    }
}
