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
package io.trino.block;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.array.BlockBigArray;
import io.trino.array.ReferenceCountMap;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantBlockBuilder;
import io.trino.spi.variant.Variant;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.Random;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.utf8Slice;
import static java.util.Arrays.copyOfRange;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestVariantBlock
        extends AbstractTestBlock
{
    @Test
    void test()
    {
        Variant[] expectedValues = createTestValue(17);
        assertFixedWithValues(expectedValues);
        assertFixedWithValues(alternatingNullValues(expectedValues));
    }

    @Test
    void testCopyRegion()
    {
        Variant[] expectedValues = createTestValue(100);
        Block block = createBlockBuilderWithValues(expectedValues).build();
        Block actual = block.copyRegion(10, 10);
        Block expected = createBlockBuilderWithValues(copyOfRange(expectedValues, 10, 20)).build();
        assertThat(actual.getPositionCount()).isEqualTo(expected.getPositionCount());
        assertThat(actual.getSizeInBytes()).isEqualTo(expected.getSizeInBytes());
    }

    @Test
    void testCopyPositions()
    {
        Variant[] expectedValues = alternatingNullValues(createTestValue(17));
        BlockBuilder blockBuilder = createBlockBuilderWithValues(expectedValues);
        assertBlockFilteredPositions(expectedValues, blockBuilder.build(), 0, 2, 4, 6, 7, 9, 10, 16);
    }

    @Test
    void testPositionAccessorsBounds()
    {
        VariantBlock block = (VariantBlock) createBlockBuilderWithValues(createTestValue(4)).build();
        VariantBlock region = block.getRegion(1, 2);

        assertThatThrownBy(() -> region.getValueOffset(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position -1 in block with 2 positions");
        assertThatThrownBy(() -> region.getValueOffset(2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position 2 in block with 2 positions");
        assertThatThrownBy(() -> region.getValueLength(2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position 2 in block with 2 positions");
        assertThatThrownBy(() -> region.getMetadataOffset(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position -1 in block with 2 positions");
        assertThatThrownBy(() -> region.getMetadataOffset(2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position 2 in block with 2 positions");
        assertThatThrownBy(() -> region.getMetadataLength(2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position 2 in block with 2 positions");
        assertThatThrownBy(() -> region.getMetadata(2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position 2 in block with 2 positions");
    }

    @Test
    void testVariantRegionsWithSharedMetadataCacheInBlockBigArray()
    {
        Variant objectA = Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofInt(1)));
        Variant objectB = Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofInt(2)));
        VariantBlock variantBlock = (VariantBlock) createBlockBuilderWithValues(new Variant[] {objectA, objectB, objectA, objectB}).build();
        ArrayBlock arrayBlock = ArrayBlock.fromElementBlock(2, Optional.empty(), new int[] {0, 2, 4}, variantBlock);

        // Extract regions before reading metadata so both share the parent block's VariantMetadataCache
        VariantBlock firstRegion = (VariantBlock) arrayBlock.getArray(0);
        VariantBlock secondRegion = (VariantBlock) arrayBlock.getArray(1);

        BlockBigArray bigArray = new BlockBigArray();
        bigArray.ensureCapacity(2);
        long initialSize = bigArray.sizeOf();

        // Cold region tracked and cleared before cache population
        bigArray.set(0, firstRegion);
        assertThat(bigArray.sizeOf()).isGreaterThan(initialSize);
        bigArray.set(0, null);
        assertThat(bigArray.sizeOf()).isEqualTo(initialSize);

        // Cold region tracked, warmed while tracked, then cleared: ReferenceCountMap key must stay stable
        ReferenceCountMap referenceCountMap = new ReferenceCountMap();
        firstRegion.retainedBytesForEachPart((part, _) -> referenceCountMap.incrementAndGet(part));
        assertThat(firstRegion.getMetadata(0)).isSameAs(secondRegion.getMetadata(0));
        firstRegion.retainedBytesForEachPart((part, _) -> assertThat(referenceCountMap.decrementAndGet(part)).isEqualTo(0));
        assertThat(referenceCountMap).isEmpty();

        // Warmed regions sharing VariantMetadataCache count the cache once and return sizeOf() to initialSize on clear
        bigArray.set(0, firstRegion);
        long sizeWithOneRegion = bigArray.sizeOf();
        bigArray.set(1, secondRegion);
        assertThat(bigArray.sizeOf() - sizeWithOneRegion).isEqualTo(instanceSize(VariantBlock.class));

        bigArray.set(0, null);
        bigArray.set(1, null);
        assertThat(bigArray.sizeOf()).isEqualTo(initialSize);
    }

    private void assertFixedWithValues(Variant[] expectedValues)
    {
        Block block = createBlockBuilderWithValues(expectedValues).build();
        assertBlock(block, expectedValues);
    }

    private static BlockBuilder createBlockBuilderWithValues(Variant[] expectedValues)
    {
        VariantBlockBuilder blockBuilder = new VariantBlockBuilder(null, expectedValues.length);
        writeValues(expectedValues, blockBuilder);
        return blockBuilder;
    }

    private static void writeValues(Variant[] expectedValues, VariantBlockBuilder blockBuilder)
    {
        for (Variant expectedValue : expectedValues) {
            if (expectedValue == null) {
                blockBuilder.appendNull();
            }
            else {
                blockBuilder.writeEntry(expectedValue);
            }
        }
    }

    private static Variant[] createTestValue(int positionCount)
    {
        Variant[] expectedValues = new Variant[positionCount];
        Random random = new Random(0);
        for (int position = 0; position < positionCount; position++) {
            int value = random.nextInt();
            expectedValues[position] = switch (position % 3) {
                case 0 -> Variant.ofInt(value);
                case 1 -> Variant.ofObject(ImmutableMap.of(utf8Slice("value"), Variant.ofInt(value)));
                default -> Variant.ofArray(ImmutableList.of(Variant.ofInt(value), Variant.ofString("item")));
            };
        }
        return expectedValues;
    }

    @Override
    protected <T> void assertPositionValue(Block block, int position, T expectedValue)
    {
        if (expectedValue == null) {
            assertThat(block.isNull(position)).isTrue();
            return;
        }

        VariantBlock variantBlock = (VariantBlock) block;
        Variant variant = variantBlock.getVariant(position);
        assertThat(variant).isEqualTo(expectedValue);
    }
}
