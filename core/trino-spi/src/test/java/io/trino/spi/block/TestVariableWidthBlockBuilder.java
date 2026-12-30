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
package io.trino.spi.block;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.stream.IntStream;

import static io.airlift.slice.SizeOf.SIZE_OF_INT;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.GENERIC_INSUFFICIENT_RESOURCES;
import static io.trino.spi.block.BlockUtil.MAX_ARRAY_SIZE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.ceil;
import static java.lang.Math.max;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestVariableWidthBlockBuilder
        extends AbstractTestBlockBuilder<String>
{
    private static final int BLOCK_BUILDER_INSTANCE_SIZE = instanceSize(VariableWidthBlockBuilder.class);
    private static final int VARCHAR_VALUE_SIZE = 7;
    private static final int VARCHAR_ENTRY_SIZE = SIZE_OF_INT + VARCHAR_VALUE_SIZE;
    private static final int EXPECTED_ENTRY_COUNT = 3;

    @Test
    public void testFixedBlockIsFull()
    {
        testIsFull(PageBuilder.withMaxPageSize(VARCHAR_ENTRY_SIZE * EXPECTED_ENTRY_COUNT, ImmutableList.of(VARCHAR)));
    }

    @Test
    public void testAppendRangeUpdatesBlockBuilderStatus()
    {
        VariableWidthBlockBuilder sourceBuilder = new VariableWidthBlockBuilder(null, 5, 64);
        sourceBuilder.writeEntry(utf8Slice("ignored"));
        sourceBuilder.writeEntry(utf8Slice("hello"));
        sourceBuilder.appendNull();
        sourceBuilder.writeEntry(utf8Slice("world!!"));
        sourceBuilder.writeEntry(utf8Slice("tail"));
        VariableWidthBlock source = sourceBuilder.buildValueBlock();

        int expectedBytes = 3 * (Integer.BYTES + Byte.BYTES) + "hello".length() + "world!!".length();
        PageBuilderStatus pageBuilderStatus = new PageBuilderStatus(expectedBytes);
        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(pageBuilderStatus.createBlockBuilderStatus(), 4, 0);

        builder.appendRange(source, 1, 3);
        assertThat(pageBuilderStatus.getSizeInBytes()).isEqualTo(expectedBytes);
        assertThat(pageBuilderStatus.isFull()).isTrue();
    }

    @Test
    public void testAppendPositionsUpdatesBlockBuilderStatus()
    {
        VariableWidthBlockBuilder sourceBuilder = new VariableWidthBlockBuilder(null, 5, 64);
        sourceBuilder.writeEntry(utf8Slice("ignored"));
        sourceBuilder.writeEntry(utf8Slice("hello"));
        sourceBuilder.appendNull();
        sourceBuilder.writeEntry(utf8Slice("world!!"));
        sourceBuilder.writeEntry(utf8Slice("tail"));
        VariableWidthBlock source = sourceBuilder.buildValueBlock();

        int expectedBytes = 3 * (Integer.BYTES + Byte.BYTES) + "hello".length() + "world!!".length();
        PageBuilderStatus pageBuilderStatus = new PageBuilderStatus(expectedBytes);
        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(pageBuilderStatus.createBlockBuilderStatus(), 4, 0);

        builder.appendPositions(source, new int[] {-1, 3, 2, 1, -1}, 1, 3);
        assertThat(pageBuilderStatus.getSizeInBytes()).isEqualTo(expectedBytes);
        assertThat(pageBuilderStatus.isFull()).isTrue();
    }

    @Test
    public void testAppendPositionsFromSeveralBlocksUpdatesBlockBuilderStatus()
    {
        ValueBlock[] sources = {
                blockFromValues(List.of("first")),
                blockFromValues(Arrays.asList("second", null)),
        };
        int firstBytes = 2 * (Integer.BYTES + Byte.BYTES) + "first".length() + "second".length();
        int secondBytes = 3 * (Integer.BYTES + Byte.BYTES) + 2 * "second".length();
        PageBuilderStatus pageBuilderStatus = new PageBuilderStatus(firstBytes + secondBytes);
        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(pageBuilderStatus.createBlockBuilderStatus(), 1, 0);

        builder.appendPositions(sources, new int[] {0, 1}, new int[] {0, 0}, 0, 2);
        assertThat(pageBuilderStatus.getSizeInBytes()).isEqualTo(firstBytes);
        assertThat(pageBuilderStatus.isFull()).isFalse();
        // a null has no bytes besides the fixed size of a position
        builder.appendPositions(sources, new int[] {1, 1, 1}, new int[] {0, 1, 0}, 0, 3);
        assertThat(pageBuilderStatus.getSizeInBytes()).isEqualTo(firstBytes + secondBytes);
        assertThat(pageBuilderStatus.isFull()).isTrue();
    }

    @Test
    public void testAppendPositionsFromSeveralBlocksExceedsMaxArraySize()
    {
        String value = "a".repeat(1 << 20);
        ValueBlock[] sources = {blockFromValues(List.of(value)), blockFromValues(Arrays.asList((String) null))};
        PageBuilderStatus pageBuilderStatus = new PageBuilderStatus(Integer.MAX_VALUE);
        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(pageBuilderStatus.createBlockBuilderStatus(), 1, 0);
        builder.append(sources[0], 0);
        long sizeInBytes = pageBuilderStatus.getSizeInBytes();

        // the total size fits in an int, overflows to a negative int, and overflows to a small positive int
        for (int valueCount : new int[] {2047, 2048, 4097}) {
            int[] blockIndexes = new int[valueCount + 1];
            blockIndexes[0] = 1;
            assertThatThrownBy(() -> builder.appendPositions(sources, blockIndexes, new int[valueCount + 1], 0, valueCount + 1))
                    .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(GENERIC_INSUFFICIENT_RESOURCES.toErrorCode()));
            assertThat(builder.getPositionCount()).isEqualTo(1);
            assertThat(builder.buildValueBlock().mayHaveNull()).isFalse();
            assertThat(pageBuilderStatus.getSizeInBytes()).isEqualTo(sizeInBytes);
        }
    }

    @Test
    public void testInitialEntryCapacity()
    {
        assertInitialEntryCapacity(0, 1, 1);
        assertInitialEntryCapacity(1, 1, 1);
        assertInitialEntryCapacity(3, 1, 3);
        assertInitialEntryCapacity(1, 5, 5);
        assertInitialEntryCapacity(100, 1, 100);
    }

    private static void assertInitialEntryCapacity(int expectedEntries, int requiredEntries, int expectedCapacity)
    {
        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, expectedEntries, 0);
        assertThat(builder.buildValueBlock().getRawOffsets()).hasSize(1);

        VariableWidthBlock value = new VariableWidthBlockBuilder(null, 1, 0).writeEntry(EMPTY_SLICE).buildValueBlock();
        builder.appendRepeated(value, 0, requiredEntries);

        VariableWidthBlock block = builder.buildValueBlock();
        assertThat(block.getRawOffsets()).hasSize(expectedCapacity + 1);
        assertThat(toStrings(block)).isEqualTo(nCopies(requiredEntries, ""));
    }

    @Test
    public void testInvalidExpectedEntries()
    {
        for (int expectedEntries : new int[] {-1, Integer.MAX_VALUE}) {
            VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, expectedEntries, 0);
            assertThatThrownBy(() -> builder.writeEntry(EMPTY_SLICE))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Invalid currentSize or minimumSize");
        }
    }

    @Test
    public void testInvalidInitialCapacity()
    {
        VariableWidthBlock value = new VariableWidthBlockBuilder(null, 1, 0).writeEntry(EMPTY_SLICE).buildValueBlock();
        for (int count : new int[] {MAX_ARRAY_SIZE + 1, Integer.MAX_VALUE}) {
            VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, 1, 0);
            assertThatThrownBy(() -> builder.appendRepeated(value, 0, count))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Invalid currentSize or minimumSize");
        }

        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, 1, 0);
        assertThatThrownBy(() -> builder.appendRepeated(value, 0, MAX_ARRAY_SIZE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Cannot grow array beyond size " + MAX_ARRAY_SIZE);
    }

    @Test
    public void testGrowthAfterInitialAllocation()
    {
        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, 1, 0);
        builder.appendNull();
        assertThat(builder.buildValueBlock().getRawOffsets()).containsExactly(0, 0);

        builder.writeEntry(utf8Slice("value"));
        VariableWidthBlock block = builder.buildValueBlock();
        assertThat(block.getRawOffsets()).hasSize(65);
        assertThat(block.getPositionCount()).isEqualTo(2);
        assertThat(block.isNull(0)).isTrue();
        assertThat(block.isNull(1)).isFalse();
        assertThat(block.getSlice(1)).isEqualTo(utf8Slice("value"));
    }

    @Test
    public void testNewBlockBuilderLike()
    {
        int entries = 12345;
        double resetSkew = 1.25;
        VariableWidthBlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, entries, entries);
        for (int i = 0; i < entries; i++) {
            blockBuilder.writeEntry(Slices.wrappedBuffer((byte) i));
        }
        blockBuilder = (VariableWidthBlockBuilder) blockBuilder.newBlockBuilderLike(null);
        // force to initialize capacity
        blockBuilder.writeEntry(Slices.wrappedBuffer((byte) 1));

        long actualArraySize = sizeOf(new int[(int) ceil(resetSkew * (entries + 1))]);
        long actualBytesSize = sizeOf(new byte[(int) ceil(resetSkew * entries)]);
        assertThat(blockBuilder.getRetainedSizeInBytes()).isEqualTo(BLOCK_BUILDER_INSTANCE_SIZE + actualBytesSize + actualArraySize);
    }

    @Test
    public void testNewBlockBuilderLikeWithExpectedEntries()
    {
        VariableWidthBlockBuilder previous = new VariableWidthBlockBuilder(null, 100, 0);
        for (int i = 0; i < 100; i++) {
            previous.writeEntry(utf8Slice("abcdefgh"));
        }

        assertNewBlockBuilderLikeSize(previous, 25, 250);
        assertNewBlockBuilderLikeSize(previous, 100, 1000);
        // growth is capped at twice the previous bytes
        assertNewBlockBuilderLikeSize(previous, 400, 2000);
    }

    @Test
    public void testNewBlockBuilderLikeCapsGrowthFromSingleWideRow()
    {
        VariableWidthBlockBuilder previous = new VariableWidthBlockBuilder(null, 1, 0);
        previous.writeEntry(Slices.allocate(100 * 1024));

        assertNewBlockBuilderLikeSize(previous, 8192, 256_000);
    }

    @Test
    public void testNewBlockBuilderLikeRejectsInvalidExpectedEntries()
    {
        VariableWidthBlockBuilder previous = new VariableWidthBlockBuilder(null, 100, 0);
        for (int i = 0; i < 100; i++) {
            previous.writeEntry(utf8Slice("abcdefgh"));
        }

        assertThatThrownBy(() -> previous.newBlockBuilderLike(Integer.MAX_VALUE, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expectedEntries");
        assertThatThrownBy(() -> previous.newBlockBuilderLike(-1, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expectedEntries");
    }

    private static void assertNewBlockBuilderLikeSize(VariableWidthBlockBuilder previous, int expectedEntries, int expectedBytes)
    {
        VariableWidthBlockBuilder next = (VariableWidthBlockBuilder) previous.newBlockBuilderLike(expectedEntries, null);
        next.writeEntry(utf8Slice("abcdefgh"));
        long expectedSize = BLOCK_BUILDER_INSTANCE_SIZE + sizeOf(new int[expectedEntries + 1]) + sizeOf(new byte[expectedBytes]);
        assertThat(next.getRetainedSizeInBytes()).isEqualTo(expectedSize);
        assertThat(toStrings(next.buildValueBlock())).containsExactly("abcdefgh");
    }

    private void testIsFull(PageBuilder pageBuilder)
    {
        BlockBuilder blockBuilder = pageBuilder.getBlockBuilder(0);
        assertThat(pageBuilder.isEmpty()).isTrue();
        while (!pageBuilder.isFull()) {
            pageBuilder.declarePosition();
            VARCHAR.writeSlice(blockBuilder, Slices.allocate(VARCHAR_VALUE_SIZE));
        }
        assertThat(blockBuilder.getPositionCount()).isEqualTo(EXPECTED_ENTRY_COUNT);
        assertThat(pageBuilder.isFull()).isEqualTo(true);
    }

    @Test
    public void testBuilderProducesNullRleForNullRows()
    {
        // empty block
        assertIsAllNulls(blockBuilder().build(), 0);

        // single null
        assertIsAllNulls(blockBuilder().appendNull().build(), 1);

        // multiple nulls
        assertIsAllNulls(blockBuilder().appendNull().appendNull().build(), 2);
    }

    @Test
    public void testAppendRepeatedEmpty()
    {
        VariableWidthBlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, 1, 100);
        ValueBlock value = VARCHAR.createBlockBuilder(null, 1)
                .writeEntry(utf8Slice("ignored"))
                .writeEntry(Slices.EMPTY_SLICE)
                .writeEntry(utf8Slice("ignored"))
                .buildValueBlock();
        blockBuilder.appendRepeated(value, 1, 10);

        List<String> strings = toStrings(blockBuilder.buildValueBlock());
        assertThat(strings).isEqualTo(nCopies(10, ""));

        blockBuilder.appendNull();
        blockBuilder.appendRepeated(value, 1, 2);
        assertThat(blockToValues(blockBuilder.buildValueBlock())).endsWith(null, "", "");
    }

    @Test
    public void testAppendRepeatedSingle()
    {
        VariableWidthBlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, 1, 100);
        VariableWidthBlock value = VARCHAR.createBlockBuilder(null, 1)
                .writeEntry(utf8Slice("ignored"))
                .writeEntry(utf8Slice("ab"))
                .writeEntry(utf8Slice("ignored"))
                .buildValueBlock();
        blockBuilder.appendRepeated(value, 1, 1);

        List<String> strings = toStrings(blockBuilder.buildValueBlock());
        assertThat(strings).isEqualTo(ImmutableList.of("ab"));
    }

    @Test
    public void testAppendRepeated1Byte()
    {
        VariableWidthBlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, 1, 100);
        VariableWidthBlock value = VARCHAR.createBlockBuilder(null, 1)
                .writeEntry(utf8Slice("ignored"))
                .writeEntry(utf8Slice("X"))
                .writeEntry(utf8Slice("ignored"))
                .writeEntry(utf8Slice("Y"))
                .writeEntry(utf8Slice("ignored"))
                .buildValueBlock();
        blockBuilder.appendRepeated(value, 1, 3);
        blockBuilder.appendRepeated(value, 3, 2);

        List<String> strings = toStrings(blockBuilder.buildValueBlock());
        assertThat(strings).isEqualTo(ImmutableList.of("X", "X", "X", "Y", "Y"));
    }

    @Test
    public void testAppendRepeated2Bytes()
    {
        VariableWidthBlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, 1, 100);
        VariableWidthBlock value = VARCHAR.createBlockBuilder(null, 1)
                .writeEntry(utf8Slice("ignored"))
                .writeEntry(utf8Slice("ab"))
                .writeEntry(utf8Slice("ignored"))
                .writeEntry(utf8Slice("Y"))
                .writeEntry(utf8Slice("ignored"))
                .buildValueBlock();
        blockBuilder.appendRepeated(value, 1, 3);

        List<String> strings = toStrings(blockBuilder.buildValueBlock());
        assertThat(strings).isEqualTo(ImmutableList.of("ab", "ab", "ab"));
    }

    @Test
    public void testAppendRepeatedMultipleBytesOddNumberOfTimes()
    {
        VariableWidthBlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, 1, 100);
        VariableWidthBlock value = VARCHAR.createBlockBuilder(null, 1)
                .writeEntry(utf8Slice("ignored"))
                .writeEntry(utf8Slice("abc"))
                .writeEntry(utf8Slice("ignored"))
                .buildValueBlock();
        blockBuilder.appendRepeated(value, 1, 5);

        List<String> strings = toStrings(blockBuilder.buildValueBlock());
        assertThat(strings).isEqualTo(nCopies(5, "abc"));
    }

    @Test
    public void testAppendRepeatedMultipleBytesEvenNumberOfTimes()
    {
        VariableWidthBlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, 1, 100);
        VariableWidthBlock value = VARCHAR.createBlockBuilder(null, 1)
                .writeEntry(utf8Slice("ignored"))
                .writeEntry(utf8Slice("abc"))
                .writeEntry(utf8Slice("ignored"))
                .buildValueBlock();
        blockBuilder.appendRepeated(value, 1, 6);

        List<String> strings = toStrings(blockBuilder.buildValueBlock());
        assertThat(strings).isEqualTo(nCopies(6, "abc"));
    }

    @Test
    public void testAppendRepeatedMultipleBytesPowerOf2NumberOfTimes()
    {
        VariableWidthBlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, 1, 100);
        VariableWidthBlock value = VARCHAR.createBlockBuilder(null, 1)
                .writeEntry(utf8Slice("ignored"))
                .writeEntry(utf8Slice("abc"))
                .writeEntry(utf8Slice("ignored"))
                .buildValueBlock();
        blockBuilder.appendRepeated(value, 1, 8);

        List<String> strings = toStrings(blockBuilder.buildValueBlock());
        assertThat(strings).isEqualTo(nCopies(8, "abc"));
    }

    @Test
    public void testAppendPositionsOfVariousLengths()
    {
        Random random = new Random(8473);
        // lengths around the sizes of the chunks that values are copied in
        for (int maxLength : new int[] {0, 12, 16, 17, 32, 33, 64, 65, 128, 129, 192, 193, 256, 257, 300}) {
            // values of any length up to the longest, and the same with a few values that are ten times longer
            assertAppendPositionsOfBlock(randomBlock(random, 500, 0, maxLength, false), random);
            assertAppendPositionsOfBlock(randomBlock(random, 500, 0, maxLength, true), random);
            if (maxLength > 30) {
                // values close to the longest
                assertAppendPositionsOfBlock(randomBlock(random, 500, maxLength - 30, maxLength, false), random);
            }
        }
    }

    @Test
    public void testAppendPositionsOfValuesAtTheEndOfArrays()
    {
        Random random = new Random(3391);
        // For every number of chunks, values of a length that takes that many, followed by short values. The chunks of
        // the short values would run past the end of the arrays, so they are skipped one after the other.
        int[] valueLengths = {10, 20, 50, 100, 170, 250};
        int[] chunkedCopyLengths = {16, 32, 64, 128, 192, 256};
        for (int i = 0; i < valueLengths.length; i++) {
            int[] lengths = new int[44];
            Arrays.fill(lengths, 0, 40, valueLengths[i]);
            lengths[40] = 3;
            lengths[41] = 0;
            lengths[42] = 2;
            lengths[43] = 1;
            VariableWidthBlock block = blockOfLengths(random, lengths);
            // every other long value, and the short values
            int[] positions = IntStream.concat(IntStream.range(0, 20).map(position -> 2 * position), IntStream.range(40, 44)).toArray();

            assertThat(VariableWidthBlockBuilder.isNearlyRange(positions, 0, positions.length)).isFalse();
            assertThat(ChunkedValueCopy.chunkedCopyLength(positions.length, 20 * valueLengths[i] + 6, valueLengths[i])).isEqualTo(chunkedCopyLengths[i]);
            assertAppendPositions(block, positions);
            assertAppendPositions(atEndOfArray(block), positions);
        }
    }

    @Test
    public void testChunkedCopyLength()
    {
        // chunks that cover the longest value
        assertThat(ChunkedValueCopy.chunkedCopyLength(100, 500, 16)).isEqualTo(16);
        assertThat(ChunkedValueCopy.chunkedCopyLength(100, 500, 17)).isEqualTo(32);
        assertThat(ChunkedValueCopy.chunkedCopyLength(100, 500, 33)).isEqualTo(64);
        assertThat(ChunkedValueCopy.chunkedCopyLength(100, 500, 64)).isEqualTo(64);
        // long values of similar lengths
        assertThat(ChunkedValueCopy.chunkedCopyLength(100, 6400, 65)).isEqualTo(128);
        assertThat(ChunkedValueCopy.chunkedCopyLength(100, 9600, 129)).isEqualTo(192);
        assertThat(ChunkedValueCopy.chunkedCopyLength(100, 12800, 256)).isEqualTo(256);
        // a few long values among short ones: chunks that cover twice the average length
        assertThat(ChunkedValueCopy.chunkedCopyLength(100, 800, 256)).isEqualTo(16);
        assertThat(ChunkedValueCopy.chunkedCopyLength(100, 1700, 257)).isEqualTo(64);
        assertThat(ChunkedValueCopy.chunkedCopyLength(100, 3200, 1000)).isEqualTo(64);
        // values that are too long, or whose lengths are too far apart
        assertThat(ChunkedValueCopy.chunkedCopyLength(100, 6399, 65)).isEqualTo(0);
        assertThat(ChunkedValueCopy.chunkedCopyLength(100, 3300, 1000)).isEqualTo(0);
        assertThat(ChunkedValueCopy.chunkedCopyLength(100, 25700, 257)).isEqualTo(0);
    }

    @Test
    public void testIsNearlyRange()
    {
        assertThat(VariableWidthBlockBuilder.isNearlyRange(new int[] {7}, 0, 1)).isTrue();
        assertThat(VariableWidthBlockBuilder.isNearlyRange(IntStream.range(5, 15).toArray(), 0, 10)).isTrue();
        assertThat(VariableWidthBlockBuilder.isNearlyRange(new int[] {5, 7}, 0, 2)).isFalse();
        // 64 positions that leave out two positions, which is one for every 32 that they include, and three
        int[] positions = IntStream.range(0, 67).filter(position -> position != 10 && position != 40).toArray();
        assertThat(VariableWidthBlockBuilder.isNearlyRange(positions, 0, 64)).isTrue();
        assertThat(VariableWidthBlockBuilder.isNearlyRange(positions, 1, 64)).isTrue();
        positions[63] = 66;
        assertThat(VariableWidthBlockBuilder.isNearlyRange(positions, 0, 64)).isFalse();
    }

    private static BlockBuilder blockBuilder()
    {
        return new VariableWidthBlockBuilder(null, 10, 0);
    }

    private static void assertIsAllNulls(Block block, int expectedPositionCount)
    {
        assertThat(block.getPositionCount()).isEqualTo(expectedPositionCount);
        if (expectedPositionCount <= 1) {
            assertThat(block.getClass()).isEqualTo(VariableWidthBlock.class);
        }
        else {
            assertThat(block.getClass()).isEqualTo(RunLengthEncodedBlock.class);
            assertThat(((RunLengthEncodedBlock) block).getValue().getClass()).isEqualTo(VariableWidthBlock.class);
        }
        if (expectedPositionCount > 0) {
            assertThat(block.isNull(0)).isTrue();
        }
    }

    private static List<String> toStrings(VariableWidthBlock block)
    {
        ImmutableList.Builder<String> list = ImmutableList.builder();
        for (int i = 0; i < block.getPositionCount(); i++) {
            list.add(VARCHAR.getSlice(block, i).toStringUtf8());
        }
        return list.build();
    }

    private static void assertAppendPositionsOfBlock(VariableWidthBlock block, Random random)
    {
        // the same values in a slice that starts inside its array, and a region that does not start at the first offset
        for (VariableWidthBlock source : List.of(block, atEndOfArray(block), block.getRegion(100, 300))) {
            int positionCount = source.getPositionCount();
            // positions in no order and with repeats, as the ids of a dictionary are
            assertAppendPositions(source, random.ints(400, 0, positionCount).toArray());

            // increasing positions that leave out most positions, which are copied in chunks where the lengths allow it
            int[] sparse = random.ints(0, positionCount - 1).distinct().limit(60).sorted().toArray();
            assertThat(VariableWidthBlockBuilder.isNearlyRange(sparse, 0, sparse.length)).isFalse();
            assertAppendPositions(source, sparse);
            // the same up to the last position, whose value is at the end of the array
            int[] sparseToEnd = Arrays.copyOf(sparse, sparse.length + 1);
            sparseToEnd[sparse.length] = positionCount - 1;
            assertAppendPositions(source, sparseToEnd);
            // the same followed by a lower position, which makes them positions in no order after many that are increasing
            int[] sparseThenLower = Arrays.copyOf(sparse, sparse.length + 1);
            sparseThenLower[sparse.length] = sparse[0];
            assertAppendPositions(source, sparseThenLower);
            // increasing positions that leave out one position in seven
            assertAppendPositions(source, IntStream.range(0, positionCount).filter(position -> position % 7 != 3).toArray());

            // positions that follow each other, whose values are copied as one range
            int[] range = IntStream.range(1, positionCount).toArray();
            assertThat(VariableWidthBlockBuilder.isNearlyRange(range, 0, range.length)).isTrue();
            assertAppendPositions(source, range);
        }
    }

    private static void assertAppendPositions(VariableWidthBlock source, int[] positions)
    {
        List<Slice> expected = new ArrayList<>();
        int size = 0;
        int maxLength = 0;
        boolean increasing = true;
        for (int i = 0; i < positions.length; i++) {
            Slice value = null;
            if (!source.isNull(positions[i])) {
                value = source.getSlice(positions[i]);
            }
            expected.add(value);
            size += source.getSliceLength(positions[i]);
            maxLength = max(maxLength, source.getSliceLength(positions[i]));
            increasing &= i == 0 || positions[i] > positions[i - 1];
        }

        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, positions.length, size);
        builder.appendPositions(source, positions, 0, positions.length);
        assertThat(toSlices(builder.buildValueBlock())).isEqualTo(expected);
        // values appended after values that the builder already has
        builder.appendPositions(source, positions, 1, positions.length - 1);
        List<Slice> expectedAfterBoth = new ArrayList<>(expected);
        expectedAfterBoth.addAll(expected.subList(1, positions.length));
        assertThat(toSlices(builder.buildValueBlock())).isEqualTo(expectedAfterBoth);

        if (!increasing) {
            return;
        }
        // Copying in chunks and copying ranges give the bytes of the values, one after the other. The target has no
        // room after the values, which the array of a builder has only when it is exactly full.
        byte[] expectedBytes = new byte[size];
        int[] targetOffsets = new int[positions.length + 1];
        for (int i = 0; i < positions.length; i++) {
            source.getSlice(positions[i]).getBytes(0, expectedBytes, targetOffsets[i], source.getSliceLength(positions[i]));
            targetOffsets[i + 1] = targetOffsets[i] + source.getSliceLength(positions[i]);
        }
        Slice rawSlice = source.getRawSlice();
        for (boolean copyInChunks : new boolean[] {true, false}) {
            byte[] copied = new byte[size];
            VariableWidthBlockBuilder.copyValues(rawSlice.byteArray(), rawSlice.byteArrayOffset(), source.getRawOffsets(), source.getRawArrayBase(), positions, 0, positions.length, copied, targetOffsets, 0, size, maxLength, copyInChunks);
            assertThat(copied).isEqualTo(expectedBytes);
        }
    }

    /// Returns a block of the same values whose slice starts inside its array and ends where the array does, as a
    /// slice of a buffer that several blocks share can.
    private static VariableWidthBlock atEndOfArray(VariableWidthBlock block)
    {
        Slice values = block.getRawSlice();
        Slice array = Slices.allocate(13 + values.length());
        array.setBytes(13, values);
        return new VariableWidthBlock(block.getPositionCount(), array.slice(13, values.length()), block.getRawOffsets(), Optional.ofNullable(block.getRawValueIsValid()));
    }

    private static VariableWidthBlock randomBlock(Random random, int positionCount, int minLength, int maxLength, boolean longValues)
    {
        int[] lengths = new int[positionCount];
        boolean[] nulls = new boolean[positionCount];
        for (int i = 0; i < positionCount; i++) {
            if (random.nextInt(10) == 0) {
                nulls[i] = true;
                continue;
            }
            lengths[i] = minLength + random.nextInt(maxLength - minLength + 1);
            if (longValues && random.nextInt(20) == 0) {
                lengths[i] *= 10;
            }
        }
        return blockOfLengths(random, lengths, nulls);
    }

    private static VariableWidthBlock blockOfLengths(Random random, int[] lengths)
    {
        return blockOfLengths(random, lengths, new boolean[lengths.length]);
    }

    private static VariableWidthBlock blockOfLengths(Random random, int[] lengths, boolean[] nulls)
    {
        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, lengths.length, 0);
        for (int i = 0; i < lengths.length; i++) {
            if (nulls[i]) {
                builder.appendNull();
                continue;
            }
            byte[] value = new byte[lengths[i]];
            random.nextBytes(value);
            builder.writeEntry(Slices.wrappedBuffer(value));
        }
        // a copy, so that the array of the block has no bytes after the values
        VariableWidthBlock built = builder.buildValueBlock();
        return new VariableWidthBlock(lengths.length, built.getRawSlice().copy(), built.getRawOffsets(), Optional.ofNullable(built.getRawValueIsValid()));
    }

    private static List<Slice> toSlices(VariableWidthBlock block)
    {
        List<Slice> values = new ArrayList<>();
        for (int position = 0; position < block.getPositionCount(); position++) {
            Slice value = null;
            if (!block.isNull(position)) {
                value = block.getSlice(position);
            }
            values.add(value);
        }
        return values;
    }

    @Override
    protected BlockBuilder createBlockBuilder()
    {
        return new VariableWidthBlockBuilder(null, 1, 100);
    }

    @Override
    protected List<String> getTestValues()
    {
        return List.of("", "bb", "cCc", "dddd", "eeEee");
    }

    @Override
    protected String getUnusedTestValue()
    {
        return "unused";
    }

    @Override
    protected ValueBlock blockFromValues(Iterable<String> values)
    {
        VariableWidthBlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, 1, 100);
        for (String value : values) {
            if (value == null) {
                blockBuilder.appendNull();
            }
            else {
                blockBuilder.writeEntry(utf8Slice(value));
            }
        }
        return blockBuilder.buildValueBlock();
    }

    @Override
    protected List<String> blockToValues(ValueBlock valueBlock)
    {
        VariableWidthBlock block = (VariableWidthBlock) valueBlock;
        List<String> actualValues = new ArrayList<>(block.getPositionCount());
        for (int i = 0; i < block.getPositionCount(); i++) {
            if (block.isNull(i)) {
                actualValues.add(null);
            }
            else {
                actualValues.add(block.getSlice(i).toStringUtf8());
            }
        }
        return actualValues;
    }
}
