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
import io.airlift.slice.Slices;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.function.ToLongFunction;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

class TestSpoolingPagePartitioner
{
    @Test
    void testEmptyPages()
    {
        assertThat(SpoolingPagePartitioner.partition(ImmutableList.of(), 1024)).isEmpty();
    }

    @Test
    void testTotalSizeWithinTargetFastPath()
    {
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, BIGINT);
        // 20 rows (540 B) + 1 row (27 B) = 567 B. With target == 567 B, lowerThreshold is 538.65 B,
        // so without the early return the first page alone would close its own partition.
        List<Page> pages = ImmutableList.of(
                createSequencePage(types, 20, 0, 0, 0),
                createSequencePage(types, 1, 20, 20, 20));
        long totalSize = reduce(pages, Page::getSizeInBytes);

        // Exact boundary: totalSize == targetSize
        List<List<Page>> exactPartitions = SpoolingPagePartitioner.partition(pages, totalSize);
        assertThat(exactPartitions).hasSize(1);
        assertThat(exactPartitions.getFirst()).containsExactlyElementsOf(pages);

        // Larger targetSize: totalSize < targetSize
        List<List<Page>> underTargetPartitions = SpoolingPagePartitioner.partition(pages, totalSize * 4);
        assertThat(underTargetPartitions).hasSize(1);
        assertThat(underTargetPartitions.getFirst()).containsExactlyElementsOf(pages);
    }

    @Test
    void testSingleHugeRowExceedingTarget()
    {
        BlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, 1);
        VARCHAR.writeSlice(blockBuilder, Slices.utf8Slice("x".repeat(5000)));
        Page hugeSingleRow = new Page(blockBuilder.build());

        List<List<Page>> partitions = SpoolingPagePartitioner.partition(ImmutableList.of(hugeSingleRow), 128);

        assertThat(partitions).hasSize(1);
        assertThat(size(partitions)).isEqualTo(hugeSingleRow.getSizeInBytes());
        assertThat(positions(partitions)).isEqualTo(1);
    }

    @Test
    void testPartitionPagesWithMaxSize()
    {
        testPartitionPages(100, 750);
        testPartitionPages(512, 158);
        testPartitionPages(1_000, 82);
        testPartitionPages(2_000, 41);
        testPartitionPages(3_000, 28);
        testPartitionPages(5_000, 17);
        testPartitionPages(10_000, 9);
        testPartitionPages(25_000, 4);
        testPartitionPages(40_000, 3);
        testPartitionPages(81_000, 1);
    }

    private void testPartitionPages(int maxPartitionSize, int expectedPartitions)
    {
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, BIGINT);
        List<Page> pages = ImmutableList.<Page>builder()
                .add(createSequencePage(types, 500, 0, 0, 0))
                .add(createSequencePage(types, 500, 500, 500, 500))
                .add(createSequencePage(types, 2000, 1000, 1000, 1000))
                .build();

        List<List<Page>> partitions = SpoolingPagePartitioner.partition(pages, maxPartitionSize);

        // Partitioning does not change size in bytes
        assertThat(size(partitions))
                .isEqualTo(reduce(pages, Page::getSizeInBytes))
                .isEqualTo(81000);

        // Partitioning does not change position count
        assertThat(positions(partitions))
                .isEqualTo(reduce(pages, Page::getPositionCount))
                .isEqualTo(3000);

        assertPartitionSizes(partitions, maxPartitionSize, expectedPartitions);
    }

    @Test
    void testPartitionPagesWithVariableLengthRows()
    {
        // A row far bigger than the average is kept whole, and the rows after it continue in order.
        List<String> skewedValues = ImmutableList.<String>builder()
                .add("a".repeat(1000))
                .add("r1", "r2", "r3", "r4", "r5", "r6", "r7", "r8", "r9")
                .build();
        Page skewedPage = createVarcharPage(skewedValues);

        List<List<Page>> partitions = SpoolingPagePartitioner.partition(ImmutableList.of(skewedPage), 120);
        assertThat(partitions).hasSize(2);
        assertThat(partitionPositions(partitions.get(0))).isEqualTo(1);
        assertThat(partitionPositions(partitions.get(1))).isEqualTo(9);
        assertVarcharValues(partitions, skewedValues);

        // Same skewed page preceded by a buffered small page: the buffered page is flushed before the oversized row.
        List<String> prefixValues = ImmutableList.of("abc", "def");
        Page prefixPage = createVarcharPage(prefixValues);
        List<Page> bufferedInput = ImmutableList.of(prefixPage, skewedPage);
        List<List<Page>> bufferedPartitions = SpoolingPagePartitioner.partition(bufferedInput, 120);
        assertThat(bufferedPartitions).hasSize(3);
        assertThat(partitionPositions(bufferedPartitions.get(0))).isEqualTo(2);
        assertThat(partitionPositions(bufferedPartitions.get(1))).isEqualTo(1);
        assertThat(partitionPositions(bufferedPartitions.get(2))).isEqualTo(9);
        assertVarcharValues(bufferedPartitions, ImmutableList.<String>builder()
                .addAll(prefixValues)
                .addAll(skewedValues)
                .build());

        // Skewed rows of 512, 512, 1000, 1000, 24, 24 bytes (including 5-byte VariableWidthBlock per-row overhead)
        // at a 1 KB target must keep the two 1,000-byte rows in separate partitions within UPPER_BOUND.
        List<String> twoLargeValues = ImmutableList.of(
                "0:" + "a".repeat(505),
                "1:" + "b".repeat(505),
                "2:" + "c".repeat(993),
                "3:" + "d".repeat(993),
                "4:" + "e".repeat(17),
                "5:" + "f".repeat(17));
        Page twoLargePage = createVarcharPage(twoLargeValues);
        long target1Kb = 1024;
        long upper1Kb = (long) (target1Kb * (1 + SpoolingPagePartitioner.UPPER_BOUND));
        List<List<Page>> twoLargePartitions = SpoolingPagePartitioner.partition(ImmutableList.of(twoLargePage), target1Kb);
        assertThat(twoLargePartitions).hasSize(4);
        assertThat(twoLargePartitions)
                .allSatisfy(partition -> assertThat(reduce(partition, Page::getSizeInBytes)).isLessThanOrEqualTo(upper1Kb));
        assertThat(twoLargePartitions.stream().map(TestSpoolingPagePartitioner::partitionPositions))
                .containsExactly(2L, 1L, 2L, 1L);
        assertVarcharValues(twoLargePartitions, twoLargeValues);

        // Dense middle: small rows flanking a block of large rows must stay within UPPER_BOUND.
        ImmutableList.Builder<String> denseMiddleValues = ImmutableList.builder();
        for (int i = 0; i < 200; i++) {
            denseMiddleValues.add("s" + i + "_" + "x".repeat(10));
        }
        for (int i = 0; i < 20; i++) {
            denseMiddleValues.add("L" + i + "_" + "y".repeat(1990));
        }
        for (int i = 0; i < 200; i++) {
            denseMiddleValues.add("t" + i + "_" + "z".repeat(10));
        }
        List<String> expectedDenseMiddle = denseMiddleValues.build();
        Page denseMiddlePage = createVarcharPage(expectedDenseMiddle);
        long denseTarget = 4_000;
        long denseUpper = (long) (denseTarget * (1 + SpoolingPagePartitioner.UPPER_BOUND));
        List<List<Page>> densePartitions = SpoolingPagePartitioner.partition(ImmutableList.of(denseMiddlePage), denseTarget);
        assertThat(densePartitions).hasSizeGreaterThan(10);
        assertThat(densePartitions)
                .allSatisfy(partition -> assertThat(reduce(partition, Page::getSizeInBytes)).isLessThanOrEqualTo(denseUpper));
        assertVarcharValues(densePartitions, expectedDenseMiddle);
    }

    @Test
    void testPartitionRlePage()
    {
        BlockBuilder singleValue = VARCHAR.createBlockBuilder(null, 1);
        VARCHAR.writeSlice(singleValue, Slices.utf8Slice("a".repeat(95)));
        Block rleBlock = RunLengthEncodedBlock.create(singleValue.build(), 10_000);
        Page rlePage = new Page(rleBlock);

        long targetSize = 100_000;
        List<List<Page>> partitions = SpoolingPagePartitioner.partition(ImmutableList.of(rlePage), targetSize);

        assertThat(size(partitions)).isEqualTo(rlePage.getSizeInBytes());
        assertThat(positions(partitions)).isEqualTo(10_000);
        assertThat(partitions).hasSize(10);
        assertThat(partitions)
                .allSatisfy(partition -> assertThat(reduce(partition, Page::getSizeInBytes)).isEqualTo(targetSize));
    }

    @Test
    void testPartitionDictionaryPage()
    {
        BlockBuilder dictBuilder = VARCHAR.createBlockBuilder(null, 64);
        for (int i = 0; i < 64; i++) {
            VARCHAR.writeSlice(dictBuilder, Slices.utf8Slice("v" + i + "_".repeat(20)));
        }
        int[] ids = new int[10_000];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = i & 63;
        }
        Page dictPage = new Page(DictionaryBlock.create(ids.length, dictBuilder.build(), ids));

        long targetSize = 50_000;
        long lowerThreshold = (long) (targetSize * (1 - SpoolingPagePartitioner.LOWER_BOUND));
        long upperThreshold = (long) (targetSize * (1 + SpoolingPagePartitioner.UPPER_BOUND));
        List<List<Page>> partitions = SpoolingPagePartitioner.partition(ImmutableList.of(dictPage), targetSize);

        assertThat(positions(partitions)).isEqualTo(10_000);
        assertThat(partitions).hasSizeGreaterThan(1);
        for (int i = 0; i < partitions.size() - 1; i++) {
            assertThat(reduce(partitions.get(i), Page::getSizeInBytes))
                    .isBetween(lowerThreshold, upperThreshold);
        }
        assertThat(reduce(partitions.getLast(), Page::getSizeInBytes))
                .isLessThanOrEqualTo(upperThreshold);
        List<Page> flattened = flatten(partitions);
        int position = 0;
        for (Page page : flattened) {
            for (int i = 0; i < page.getPositionCount(); i++) {
                assertThat(VARCHAR.getObjectValue(page.getBlock(0), i))
                        .isEqualTo("v" + (position & 63) + "_".repeat(20));
                position++;
            }
        }
        assertThat(position).isEqualTo(10_000);
    }

    @Test
    void testPartitionSkewedDictionaryPage()
    {
        // One-row dictionary slices report the real entry size while multi-row slices report the dictionary average.
        // Subtracting 1-row sizes from remainingPageSize can drive it to zero; the remaining tail must still respect UPPER_BOUND.
        String largeValue = "L" + "a".repeat(15_994);
        String mediumValue = "M" + "b".repeat(7_994);
        BlockBuilder dictBuilder = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeSlice(dictBuilder, Slices.utf8Slice(largeValue));
        VARCHAR.writeSlice(dictBuilder, Slices.utf8Slice(mediumValue));

        int totalRows = 1_000;
        int[] ids = new int[totalRows];
        for (int i = 0; i < totalRows; i++) {
            ids[i] = i < 750 ? 0 : 1;
        }
        Page dictPage = new Page(DictionaryBlock.create(totalRows, dictBuilder.build(), ids));

        long targetSize = 16_000;
        long upperThreshold = (long) (targetSize * (1 + SpoolingPagePartitioner.UPPER_BOUND));
        List<List<Page>> partitions = SpoolingPagePartitioner.partition(ImmutableList.of(dictPage), targetSize);

        assertThat(positions(partitions)).isEqualTo(totalRows);
        assertThat(partitions).hasSize(875);
        assertThat(partitions)
                .allSatisfy(partition -> assertThat(reduce(partition, Page::getSizeInBytes)).isLessThanOrEqualTo(upperThreshold));

        int position = 0;
        for (Page page : flatten(partitions)) {
            for (int i = 0; i < page.getPositionCount(); i++) {
                assertThat(VARCHAR.getObjectValue(page.getBlock(0), i))
                        .isEqualTo(position < 750 ? largeValue : mediumValue);
                position++;
            }
        }
        assertThat(position).isEqualTo(totalRows);
    }

    @Test
    void testPartitionManySmallPages()
    {
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, BIGINT);
        ImmutableList.Builder<Page> pagesBuilder = ImmutableList.builderWithExpectedSize(10_000);
        for (int i = 0; i < 10_000; i++) {
            pagesBuilder.add(createSequencePage(types, 10, i * 10, i * 10, i * 10));
        }
        List<Page> pages = pagesBuilder.build();
        long targetSize = 500_000;

        List<List<Page>> partitions = SpoolingPagePartitioner.partition(pages, targetSize);

        assertThat(size(partitions)).isEqualTo(reduce(pages, Page::getSizeInBytes));
        assertThat(positions(partitions)).isEqualTo(100_000);
        assertPartitionSizes(partitions, targetSize, 6);
    }

    private void assertPartitionSizes(List<List<Page>> partitions, long maxPartitionSize, int expectedPartitions)
    {
        assertThat(partitions).hasSize(expectedPartitions);

        // Last partition can be smaller than maxPartitionSize
        for (int i = 0; i < partitions.size() - 1; i++) {
            List<Page> partition = partitions.get(i);
            long partitionSize = reduce(partition, Page::getSizeInBytes);
            assertThat(partitionSize)
                    .isBetween(
                            (long) (maxPartitionSize * (1 - SpoolingPagePartitioner.LOWER_BOUND)),
                            (long) (maxPartitionSize * (1 + SpoolingPagePartitioner.UPPER_BOUND)));
        }

        List<Page> pages = flatten(partitions);

        // Verify that the partitioned pages contain the expected values in expected order
        long currentPosition = 0;
        for (Page page : pages) {
            for (int position = 0; position < page.getPositionCount(); position++) {
                for (int channel = 0; channel < page.getChannelCount(); channel++) {
                    assertThat(BIGINT.getObjectValue(page.getBlock(channel), position)).isEqualTo(currentPosition);
                }
                currentPosition++;
            }
        }
    }

    private static Page createVarcharPage(List<String> values)
    {
        BlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, values.size());
        for (String value : values) {
            VARCHAR.writeSlice(blockBuilder, Slices.utf8Slice(value));
        }
        return new Page(blockBuilder.build());
    }

    private static void assertVarcharValues(List<List<Page>> partitions, List<String> expectedValues)
    {
        ImmutableList.Builder<Object> actualValues = ImmutableList.builderWithExpectedSize(expectedValues.size());
        for (Page page : flatten(partitions)) {
            for (int i = 0; i < page.getPositionCount(); i++) {
                actualValues.add(VARCHAR.getObjectValue(page.getBlock(0), i));
            }
        }
        assertThat(actualValues.build()).containsExactlyElementsOf(expectedValues);
    }

    private static long partitionPositions(List<Page> pages)
    {
        return reduce(pages, Page::getPositionCount);
    }

    private static long size(List<List<Page>> partitions)
    {
        return calculate(partitions, Page::getSizeInBytes);
    }

    private static long positions(List<List<Page>> partitions)
    {
        return calculate(partitions, Page::getPositionCount);
    }

    private static long calculate(List<List<Page>> partitions, ToLongFunction<Page> pageFunction)
    {
        return partitions.stream()
                .mapToLong(pages -> reduce(pages, pageFunction))
                .sum();
    }

    private static long reduce(List<Page> pages, ToLongFunction<Page> pageFunction)
    {
        return pages.stream().mapToLong(pageFunction).sum();
    }

    private static List<Page> flatten(List<List<Page>> partitions)
    {
        return partitions.stream()
                .flatMap(List::stream)
                .collect(toImmutableList());
    }
}
