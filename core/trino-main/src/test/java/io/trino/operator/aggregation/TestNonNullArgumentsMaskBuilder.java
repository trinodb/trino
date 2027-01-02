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
package io.trino.operator.aggregation;

import io.trino.spi.Page;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.operator.aggregation.NonNullArgumentsMaskBuilder.selectPositionsByWord;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestNonNullArgumentsMaskBuilder
{
    private static final Supplier<AggregationMaskBuilder> INTERPRETED_MASK_BUILDER_SUPPLIER = () -> new InterpretedAggregationMaskBuilder(1);
    private static final Supplier<AggregationMaskBuilder> MASK_BUILDER_SUPPLIER = () -> new NonNullArgumentsMaskBuilder(1);

    @Test
    public void testChannelCountBoundaries()
    {
        int positionCount = 130;
        for (int channelCount : new int[] {0, 1, 512}) {
            int[] channels = IntStream.range(0, channelCount).toArray();
            AggregationMaskBuilder builder = new NonNullArgumentsMaskBuilder(channels);
            // Mutate caller's channel array to verify isolation
            Arrays.fill(channels, -1);

            assertThat(builder.getRetainedSizeInBytes()).isEqualTo(sizeOfIntArray(0));

            // Empty page
            assertAggregationMaskAll(builder.buildAggregationMask(buildMultiColumnPageAllNotNull(channelCount, 0), Optional.empty()), 0);
            assertThat(builder.getRetainedSizeInBytes()).isEqualTo(sizeOfIntArray(0));

            // All not-null page with no mask
            Page allNotNullPage = buildMultiColumnPageAllNotNull(channelCount, positionCount);
            assertAggregationMaskAll(builder.buildAggregationMask(allNotNullPage, Optional.empty()), positionCount);
            assertThat(builder.getRetainedSizeInBytes()).isEqualTo(sizeOfIntArray(0));

            // RLE masks on all-not-null page
            assertAggregationMaskAll(builder.buildAggregationMask(allNotNullPage, Optional.of(createMaskBlockRle(positionCount, (byte) 1))), positionCount);
            assertAggregationMaskPositions(builder.buildAggregationMask(allNotNullPage, Optional.of(createMaskBlockRle(positionCount, (byte) 0))), positionCount);
            assertAggregationMaskPositions(builder.buildAggregationMask(allNotNullPage, Optional.of(createMaskBlockNullsRle(positionCount, true))), positionCount);

            // BitArrayBlock mask selecting positions across 64-bit word boundaries
            byte[] mask = new byte[positionCount];
            mask[1] = 1;
            mask[2] = 1;
            mask[64] = 1;
            mask[128] = 1;
            mask[129] = 1;
            Block bitArrayMask = createMaskBlock(positionCount, mask);
            Block dictionaryMask = createMaskBlockAsDictionary(positionCount, mask);

            if (channelCount == 0) {
                assertAggregationMaskPositions(builder.buildAggregationMask(allNotNullPage, Optional.of(bitArrayMask)), positionCount, 1, 2, 64, 128, 129);
                assertThat(builder.getRetainedSizeInBytes()).isEqualTo(sizeOfIntArray(positionCount));
                assertAggregationMaskPositions(builder.buildAggregationMask(allNotNullPage, Optional.of(dictionaryMask)), positionCount, 1, 2, 64, 128, 129);
            }
            else {
                // ValueBlock with nulls in last channel (and channel 0 when channelCount > 1) exercises
                // selectPositionsByWord multi-bitmap intersection across multiple nullable channels
                boolean[] lastChannelNulls = new boolean[positionCount];
                Arrays.fill(lastChannelNulls, true);
                lastChannelNulls[1] = false;
                lastChannelNulls[2] = false;
                lastChannelNulls[64] = false;
                lastChannelNulls[129] = false;
                Block lastValueBlock = createIntBlockRegion(lastChannelNulls);

                Page valueNullPage;
                if (channelCount > 1) {
                    boolean[] firstChannelNulls = new boolean[positionCount];
                    Arrays.fill(firstChannelNulls, true);
                    firstChannelNulls[1] = false;
                    firstChannelNulls[64] = false;
                    firstChannelNulls[128] = false;
                    firstChannelNulls[129] = false;
                    Block firstValueBlock = createIntBlockRegion(firstChannelNulls);
                    valueNullPage = buildMultiColumnPageWithFirstAndLastChannels(channelCount, positionCount, firstValueBlock, lastValueBlock);
                }
                else {
                    lastChannelNulls[2] = true;
                    lastValueBlock = createIntBlockRegion(lastChannelNulls);
                    valueNullPage = buildMultiColumnPageWithLastChannel(channelCount, positionCount, lastValueBlock);
                }
                assertAggregationMaskPositions(builder.buildAggregationMask(valueNullPage, Optional.empty()), positionCount, 1, 64, 129);
                assertThat(builder.getRetainedSizeInBytes()).isEqualTo(sizeOfIntArray(positionCount));

                // Dictionary mask combined with multiple nullable argument channels
                assertAggregationMaskPositions(builder.buildAggregationMask(valueNullPage, Optional.of(dictionaryMask)), positionCount, 1, 64, 129);

                // DictionaryBlock argument forces selectPositionsByWord to return -1 and exercises scalar fallback
                Block dictionaryValues = new IntArrayBlock(3, Optional.of(toValidity(new boolean[] {true, false, true})), new int[3]).getRegion(1, 2);
                int[] lastIds = new int[positionCount];
                Arrays.fill(lastIds, 1);
                lastIds[2] = 0;
                lastIds[64] = 0;
                lastIds[65] = 0;
                lastIds[128] = 0;
                Block lastDictBlock = createDictionaryRegion(dictionaryValues, lastIds);

                Page dictionaryArgPage;
                if (channelCount > 1) {
                    int[] firstIds = new int[positionCount];
                    Arrays.fill(firstIds, 1);
                    firstIds[1] = 0;
                    firstIds[2] = 0;
                    firstIds[65] = 0;
                    firstIds[128] = 0;
                    Block firstDictBlock = createDictionaryRegion(dictionaryValues, firstIds);
                    dictionaryArgPage = buildMultiColumnPageWithFirstAndLastChannels(channelCount, positionCount, firstDictBlock, lastDictBlock);
                }
                else {
                    lastIds[64] = 1;
                    lastDictBlock = createDictionaryRegion(dictionaryValues, lastIds);
                    dictionaryArgPage = buildMultiColumnPageWithLastChannel(channelCount, positionCount, lastDictBlock);
                }
                assertAggregationMaskPositions(builder.buildAggregationMask(dictionaryArgPage, Optional.empty()), positionCount, 2, 65, 128);
                assertAggregationMaskPositions(builder.buildAggregationMask(dictionaryArgPage, Optional.of(bitArrayMask)), positionCount, 2, 128);
                assertAggregationMaskPositions(builder.buildAggregationMask(dictionaryArgPage, Optional.of(dictionaryMask)), positionCount, 2, 128);

                // RLE all-null argument channel short-circuits to select none
                Block rleNullBlock = RunLengthEncodedBlock.create(new IntArrayBlock(1, Optional.of(toValidity(new boolean[] {true})), new int[1]), positionCount);
                Page rleNullPage = buildMultiColumnPageWithLastChannel(channelCount, positionCount, rleNullBlock);
                assertAggregationMaskPositions(builder.buildAggregationMask(rleNullPage, Optional.empty()), positionCount);
            }

            // Selected-positions buffer is retained across subsequent smaller select-all pages
            assertAggregationMaskAll(builder.buildAggregationMask(buildMultiColumnPageAllNotNull(channelCount, 3), Optional.empty()), 3);
            assertThat(builder.getRetainedSizeInBytes()).isEqualTo(sizeOfIntArray(positionCount));
        }
    }

    @Test
    public void testSupplier()
    {
        testSupplier(INTERPRETED_MASK_BUILDER_SUPPLIER);
        testSupplier(MASK_BUILDER_SUPPLIER);
    }

    private void testSupplier(Supplier<AggregationMaskBuilder> maskBuilderSupplier)
    {
        // each builder produced from a supplier could be completely independent
        assertThat(maskBuilderSupplier.get()).isNotSameAs(maskBuilderSupplier.get());

        Page page = buildSingleColumnPage(5);
        assertThat(maskBuilderSupplier.get().buildAggregationMask(page, Optional.empty()))
                .isNotSameAs(maskBuilderSupplier.get().buildAggregationMask(page, Optional.empty()));

        boolean[] nullFlags = new boolean[5];
        nullFlags[1] = true;
        nullFlags[3] = true;
        Page pageWithNulls = buildSingleColumnPage(nullFlags);
        assertThat(maskBuilderSupplier.get().buildAggregationMask(pageWithNulls, Optional.empty()))
                .isNotSameAs(maskBuilderSupplier.get().buildAggregationMask(pageWithNulls, Optional.empty()));
        assertThat(maskBuilderSupplier.get().buildAggregationMask(pageWithNulls, Optional.empty()).getSelectedPositions())
                .isNotSameAs(maskBuilderSupplier.get().buildAggregationMask(pageWithNulls, Optional.empty()).getSelectedPositions());
        assertThat(maskBuilderSupplier.get().buildAggregationMask(pageWithNulls, Optional.empty()).getSelectedPositions())
                .isEqualTo(maskBuilderSupplier.get().buildAggregationMask(pageWithNulls, Optional.empty()).getSelectedPositions());

        // a single mask builder is allowed to share arrays across builds
        AggregationMaskBuilder maskBuilder = maskBuilderSupplier.get();
        assertThat(maskBuilder.buildAggregationMask(pageWithNulls, Optional.empty()).getSelectedPositions())
                .isSameAs(maskBuilder.buildAggregationMask(pageWithNulls, Optional.empty()).getSelectedPositions());
        assertThat(maskBuilder.getRetainedSizeInBytes()).isEqualTo(sizeOfIntArray(5));

        // the shared array is kept for later builds, even when a smaller page selects every position
        assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPage(3), Optional.empty()), 3);
        assertThat(maskBuilder.getRetainedSizeInBytes()).isEqualTo(sizeOfIntArray(5));
    }

    @Test
    public void testUnsetNulls()
    {
        testUnsetNulls(INTERPRETED_MASK_BUILDER_SUPPLIER);
        testUnsetNulls(MASK_BUILDER_SUPPLIER);
    }

    private void testUnsetNulls(Supplier<AggregationMaskBuilder> maskBuilderSupplier)
    {
        AggregationMaskBuilder maskBuilder = maskBuilderSupplier.get();
        AggregationMask aggregationMask = maskBuilder.buildAggregationMask(buildSingleColumnPage(0), Optional.empty());
        assertAggregationMaskAll(aggregationMask, 0);

        for (int positionCount : new int[] {7, 8, 9, 63, 64, 65, 127, 128, 129}) {
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPageRle(positionCount, Optional.of(true)), Optional.empty()), positionCount);

            assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.empty()), positionCount);

            boolean[] nullFlags = new boolean[positionCount];
            assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPage(nullFlags), Optional.empty()), positionCount);

            Arrays.fill(nullFlags, true);
            nullFlags[1] = false;
            nullFlags[3] = false;
            nullFlags[5] = false;
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(nullFlags), Optional.empty()), positionCount, 1, 3, 5);

            nullFlags[3] = true;
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(nullFlags), Optional.empty()), positionCount, 1, 5);

            nullFlags[2] = false;
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(nullFlags), Optional.empty()), positionCount, 1, 2, 5);

            assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPageRle(positionCount, Optional.empty()), Optional.empty()), positionCount);
            assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPageRle(positionCount, Optional.of(false)), Optional.empty()), positionCount);
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPageRle(positionCount, Optional.of(true)), Optional.empty()), positionCount);
        }
    }

    @Test
    public void testApplyMask()
    {
        testApplyMask(INTERPRETED_MASK_BUILDER_SUPPLIER);
        testApplyMask(MASK_BUILDER_SUPPLIER);
    }

    private void testApplyMask(Supplier<AggregationMaskBuilder> maskBuilderSupplier)
    {
        AggregationMaskBuilder maskBuilder = maskBuilderSupplier.get();

        for (int positionCount : new int[] {7, 8, 9, 63, 64, 65, 127, 128, 129}) {
            assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockRle(positionCount, (byte) 1))), positionCount);

            byte[] mask = new byte[positionCount];
            Arrays.fill(mask, (byte) 1);

            assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlock(positionCount, mask))), positionCount);
            assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockAsDictionary(positionCount, mask))), positionCount);

            Arrays.fill(mask, (byte) 0);
            mask[1] = 1;
            mask[3] = 1;
            mask[5] = 1;
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlock(positionCount, mask))), positionCount, 1, 3, 5);
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockAsDictionary(positionCount, mask))), positionCount, 1, 3, 5);

            mask[3] = 0;
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlock(positionCount, mask))), positionCount, 1, 5);
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockAsDictionary(positionCount, mask))), positionCount, 1, 5);

            mask[2] = 1;
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlock(positionCount, mask))), positionCount, 1, 2, 5);
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockAsDictionary(positionCount, mask))), positionCount, 1, 2, 5);

            assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockRle(positionCount, (byte) 1))), positionCount);
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockRle(positionCount, (byte) 0))), positionCount);
        }
    }

    @Test
    public void testApplyMaskNulls()
    {
        testApplyMaskNulls(INTERPRETED_MASK_BUILDER_SUPPLIER);
        testApplyMaskNulls(MASK_BUILDER_SUPPLIER);
    }

    private void testApplyMaskNulls(Supplier<AggregationMaskBuilder> maskBuilderSupplier)
    {
        AggregationMaskBuilder maskBuilder = maskBuilderSupplier.get();

        for (int positionCount : new int[] {7, 8, 9, 63, 64, 65, 127, 128, 129}) {
            byte[] mask = new byte[positionCount];
            Arrays.fill(mask, (byte) 1);

            assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlock(positionCount, mask))), positionCount);
            assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockAsDictionary(positionCount, mask))), positionCount);

            boolean[] nullFlags = new boolean[positionCount];
            assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockNulls(nullFlags))), positionCount);
            assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockNullsAsDictionary(nullFlags))), positionCount);

            Arrays.fill(nullFlags, true);
            nullFlags[1] = false;
            nullFlags[3] = false;
            nullFlags[5] = false;
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockNulls(nullFlags))), positionCount, 1, 3, 5);
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockNullsAsDictionary(nullFlags))), positionCount, 1, 3, 5);

            nullFlags[3] = true;
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockNulls(nullFlags))), positionCount, 1, 5);
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockNullsAsDictionary(nullFlags))), positionCount, 1, 5);

            nullFlags[1] = true;
            nullFlags[5] = true;
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockNulls(nullFlags))), positionCount);
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockNullsAsDictionary(nullFlags))), positionCount);

            assertAggregationMaskAll(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockNullsRle(positionCount, false))), positionCount);
            assertAggregationMaskPositions(maskBuilder.buildAggregationMask(buildSingleColumnPage(positionCount), Optional.of(createMaskBlockNullsRle(positionCount, true))), positionCount);
        }
    }

    @Test
    public void testSelectPositionsByWordClearsValidityBitmaps()
    {
        boolean[] nulls = new boolean[9];
        nulls[2] = true;
        nulls[7] = true;
        Block valueBlock = new IntArrayBlock(9, Optional.of(toValidity(nulls)), new int[9]);
        int[] selectedPositions = new int[9];

        Bitmap[] validities = new Bitmap[1];
        assertThat(selectPositionsByWord(selectedPositions, 9, null, new Page(valueBlock), new int[] {0}, validities)).isEqualTo(7);
        assertThat(selectedPositions).startsWith(0, 1, 3, 4, 5, 6, 8);
        assertThat(validities).containsOnlyNulls();

        // the first argument's bitmap is stored before the dictionary argument forces row-by-row selection
        Page arguments = new Page(valueBlock, DictionaryBlock.create(9, valueBlock, new int[] {0, 2, 0, 2, 0, 2, 0, 2, 0}));
        validities = new Bitmap[2];
        assertThat(selectPositionsByWord(selectedPositions, 9, null, arguments, new int[] {0, 1}, validities)).isEqualTo(-1);
        assertThat(validities).containsOnlyNulls();
        assertAggregationMaskPositions(new NonNullArgumentsMaskBuilder(0, 1).buildAggregationMask(arguments, Optional.empty()), 9, 0, 4, 6, 8);
    }

    private static Block createIntBlockRegion(boolean[] nulls)
    {
        boolean[] rawNulls = new boolean[nulls.length + 1];
        System.arraycopy(nulls, 0, rawNulls, 1, nulls.length);
        return new IntArrayBlock(rawNulls.length, Optional.of(toValidity(rawNulls)), new int[rawNulls.length]).getRegion(1, nulls.length);
    }

    private static Block createDictionaryRegion(Block dictionary, int[] ids)
    {
        int[] rawIds = new int[ids.length + 1];
        System.arraycopy(ids, 0, rawIds, 1, ids.length);
        return DictionaryBlock.create(rawIds.length, dictionary, rawIds).getRegion(1, ids.length);
    }

    private static Block createMaskBlock(int positionCount, byte[] mask)
    {
        return new BitArrayBlock(positionCount, Optional.empty(), toBits(mask));
    }

    private static Block createMaskBlockRle(int positionCount, byte mask)
    {
        return RunLengthEncodedBlock.create(createMaskBlock(1, new byte[] {mask}), positionCount);
    }

    private static Block createMaskBlockAsDictionary(int positionCount, byte[] mask)
    {
        // spread the mask out and then create a dictionary block choosing only the original mask values
        // this ensures that the mask builder unwraps the dictionary block
        byte[] newMask = new byte[positionCount * 2];
        for (int i = positionCount - 1; i >= 0; i--) {
            newMask[i * 2] = mask[i];
            newMask[(i * 2) + 1] = (byte) (mask[i] == 0 ? 1 : 0);
        }
        Block block = DictionaryBlock.create(positionCount * 2, createMaskBlock(positionCount * 2, newMask), IntStream.range(0, positionCount * 2).toArray());
        return block.getPositions(IntStream.range(0, positionCount).map(i -> i * 2).toArray(), 0, positionCount);
    }

    private static Block createMaskBlockNulls(boolean[] nulls)
    {
        int positionCount = nulls.length;
        return new BitArrayBlock(positionCount, Optional.of(toValidity(nulls)), allocateWords(positionCount, true));
    }

    private static Block createMaskBlockNullsAsDictionary(boolean[] nulls)
    {
        // both dictionary entries hold the value true, and the first one is null
        Block dictionary = createMaskBlockNulls(new boolean[] {true, false});
        return createDictionaryRegion(dictionary, IntStream.range(0, nulls.length).map(i -> nulls[i] ? 0 : 1).toArray());
    }

    private static Block createMaskBlockNullsRle(int positionCount, boolean nullValue)
    {
        return RunLengthEncodedBlock.create(createMaskBlockNulls(new boolean[] {nullValue}), positionCount);
    }

    private static long[] toValidity(boolean[] isNull)
    {
        long[] validity = new long[wordsForBits(isNull.length)];
        for (int position = 0; position < isNull.length; position++) {
            if (!isNull[position]) {
                set(validity, 0, position);
            }
        }
        return validity;
    }

    private static long[] toBits(byte[] values)
    {
        long[] bits = new long[wordsForBits(values.length)];
        for (int position = 0; position < values.length; position++) {
            if (values[position] != 0) {
                set(bits, 0, position);
            }
        }
        return bits;
    }

    private static Page buildSingleColumnPage(int positionCount)
    {
        boolean[] ignoredColumnNulls = new boolean[positionCount];
        Arrays.fill(ignoredColumnNulls, true);
        return new Page(
                new ShortArrayBlock(positionCount, Optional.of(toValidity(ignoredColumnNulls)), new short[positionCount]),
                // provide a null array to ensure null checks do not fail
                new IntArrayBlock(positionCount, Optional.of(toValidity(new boolean[positionCount])), new int[positionCount]));
    }

    private static Page buildSingleColumnPage(boolean[] nulls)
    {
        int positionCount = nulls.length;
        boolean[] ignoredColumnNulls = new boolean[positionCount];
        Arrays.fill(ignoredColumnNulls, true);
        return new Page(
                new ShortArrayBlock(positionCount, Optional.of(toValidity(ignoredColumnNulls)), new short[positionCount]),
                new IntArrayBlock(positionCount, Optional.of(toValidity(nulls)), new int[positionCount]));
    }

    private static Page buildSingleColumnPageRle(int positionCount, Optional<Boolean> nullValue)
    {
        Optional<long[]> nulls = nullValue.map(value -> toValidity(new boolean[] {value}));
        boolean[] ignoredColumnNulls = new boolean[positionCount];
        Arrays.fill(ignoredColumnNulls, true);
        return new Page(
                new ShortArrayBlock(positionCount, Optional.of(toValidity(ignoredColumnNulls)), new short[positionCount]),
                RunLengthEncodedBlock.create(new IntArrayBlock(1, nulls, new int[positionCount]), positionCount));
    }

    private static Page buildMultiColumnPageAllNotNull(int channelCount, int positionCount)
    {
        if (channelCount == 0) {
            return new Page(positionCount);
        }
        Block notNullBlock = new IntArrayBlock(positionCount, Optional.empty(), new int[positionCount]);
        Block[] blocks = new Block[channelCount];
        Arrays.fill(blocks, notNullBlock);
        return new Page(positionCount, blocks);
    }

    private static Page buildMultiColumnPageWithLastChannel(int channelCount, int positionCount, Block lastChannelBlock)
    {
        Block notNullBlock = new IntArrayBlock(positionCount, Optional.empty(), new int[positionCount]);
        Block[] blocks = new Block[channelCount];
        Arrays.fill(blocks, notNullBlock);
        blocks[channelCount - 1] = lastChannelBlock;
        return new Page(positionCount, blocks);
    }

    private static Page buildMultiColumnPageWithFirstAndLastChannels(int channelCount, int positionCount, Block firstChannelBlock, Block lastChannelBlock)
    {
        Block notNullBlock = new IntArrayBlock(positionCount, Optional.empty(), new int[positionCount]);
        Block[] blocks = new Block[channelCount];
        Arrays.fill(blocks, notNullBlock);
        blocks[0] = firstChannelBlock;
        blocks[channelCount - 1] = lastChannelBlock;
        return new Page(positionCount, blocks);
    }

    private static void assertAggregationMaskAll(AggregationMask aggregationMask, int expectedPositionCount)
    {
        assertThat(aggregationMask.isSelectAll()).isTrue();
        assertThat(aggregationMask.isSelectNone()).isEqualTo(expectedPositionCount == 0);
        assertThat(aggregationMask.getPositionCount()).isEqualTo(expectedPositionCount);
        assertThat(aggregationMask.getSelectedPositionCount()).isEqualTo(expectedPositionCount);
        assertThatThrownBy(aggregationMask::getSelectedPositions).isInstanceOf(IllegalStateException.class);
    }

    private static void assertAggregationMaskPositions(AggregationMask aggregationMask, int expectedPositionCount, int... expectedPositions)
    {
        assertThat(aggregationMask.isSelectAll()).isFalse();
        assertThat(aggregationMask.isSelectNone()).isEqualTo(expectedPositions.length == 0);
        assertThat(aggregationMask.getPositionCount()).isEqualTo(expectedPositionCount);
        assertThat(aggregationMask.getSelectedPositionCount()).isEqualTo(expectedPositions.length);
        // AssertJ is buggy and does not allow starts with to contain an empty array
        if (expectedPositions.length > 0) {
            assertThat(aggregationMask.getSelectedPositions()).startsWith(expectedPositions);
        }
    }
}
