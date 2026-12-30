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

import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA;
import static org.assertj.core.api.Assertions.assertThat;

final class TestVariantMetadataCache
{
    @Test
    void testRunLengthEncodedMetadataCached()
    {
        Variant firstObject = Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofInt(1)));
        Variant secondObject = Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofInt(2)));

        VariableWidthBlockBuilder singleMetadata = new VariableWidthBlockBuilder(null, 1, 32);
        singleMetadata.writeEntry(firstObject.metadata().toSlice());
        Block rleMetadata = RunLengthEncodedBlock.create(singleMetadata.buildValueBlock(), 3);

        VariableWidthBlockBuilder values = new VariableWidthBlockBuilder(null, 3, 64);
        values.writeEntry(firstObject.data());
        values.writeEntry(secondObject.data());
        values.writeEntry(Variant.ofInt(42).data());

        VariantBlock block = VariantBlock.create(3, rleMetadata, values.buildValueBlock(), Optional.empty());
        long initialRetainedSize = block.getRetainedSizeInBytes();
        Metadata first = block.getMetadata(0);
        assertThat(first.dictionarySize()).isEqualTo(1);
        assertThat(first.get(0)).isEqualTo(utf8Slice("a"));
        assertThat(block.getMetadata(1)).isSameAs(first);
        assertThat(block.getVariant(0).metadata()).isSameAs(first);
        assertThat(block.getVariant(1).metadata()).isSameAs(first);
        // Non-container values bypass the metadata dictionary and return EMPTY_METADATA directly
        assertThat(block.getMetadata(2)).isSameAs(EMPTY_METADATA);
        assertThat(block.getVariant(2).metadata()).isSameAs(EMPTY_METADATA);
        // The retained size accounts for the one parsed metadata before it is read
        assertThat(initialRetainedSize).isEqualTo(
                instanceSize(VariantBlock.class) +
                        rleMetadata.getRetainedSizeInBytes() +
                        block.getValues().getRetainedSizeInBytes() +
                        instanceSize(VariantMetadataCache.class) +
                        VariantMetadataCache.METADATA_ENTRY_SIZE);
        // The block can be tracked by its retained size, so reading metadata must not change it
        assertThat(block.getRetainedSizeInBytes()).isEqualTo(initialRetainedSize);
    }

    @Test
    void testDictionaryEncodedMetadataCached()
    {
        Variant objectA = Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofInt(1)));
        Variant objectB = Variant.ofObject(Map.of(utf8Slice("b"), Variant.ofInt(2)));

        VariableWidthBlockBuilder dictionaryBuilder = new VariableWidthBlockBuilder(null, 2, 64);
        dictionaryBuilder.writeEntry(objectA.metadata().toSlice());
        dictionaryBuilder.writeEntry(objectB.metadata().toSlice());
        Block dictionaryMetadata = DictionaryBlock.create(4, dictionaryBuilder.buildValueBlock(), new int[] {0, 1, 0, 1});

        VariableWidthBlockBuilder values = new VariableWidthBlockBuilder(null, 4, 64);
        values.writeEntry(objectA.data());
        values.writeEntry(objectB.data());
        values.writeEntry(objectA.data());
        values.writeEntry(objectB.data());

        VariantBlock block = VariantBlock.create(4, dictionaryMetadata, values.buildValueBlock(), Optional.empty());
        // Take regions before reading metadata to verify regions share the eagerly created cache
        VariantBlock firstRegion = block.getRegion(0, 2);
        VariantBlock secondRegion = block.getRegion(2, 2);

        long initialRetainedSize = block.getRetainedSizeInBytes();
        Metadata first = firstRegion.getMetadata(0);
        assertThat(first.dictionarySize()).isEqualTo(1);
        assertThat(first.get(0)).isEqualTo(utf8Slice("a"));

        Metadata second = firstRegion.getMetadata(1);
        assertThat(second.dictionarySize()).isEqualTo(1);
        assertThat(second.get(0)).isEqualTo(utf8Slice("b"));

        assertThat(secondRegion.getMetadata(0)).isSameAs(first);
        assertThat(secondRegion.getMetadata(1)).isSameAs(second);
        assertThat(first).isNotEqualTo(second);
        // The retained size accounts for the parsed metadata of the whole dictionary before any of it is read
        assertThat(initialRetainedSize).isEqualTo(
                instanceSize(VariantBlock.class) +
                        dictionaryMetadata.getRetainedSizeInBytes() +
                        block.getValues().getRetainedSizeInBytes() +
                        instanceSize(VariantMetadataCache.class) +
                        sizeOfObjectArray(2) +
                        2L * VariantMetadataCache.METADATA_ENTRY_SIZE +
                        VariantMetadataCache.CACHED_METADATA_SIZE);
        assertThat(block.getRetainedSizeInBytes()).isEqualTo(initialRetainedSize);
    }

    @Test
    void testOneToOneDictionarySkipsByIdCacheAndReusesConsecutiveMetadata()
    {
        Variant objectA1 = Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofInt(1)));
        Variant objectA2 = Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofInt(2)));
        Variant objectB = Variant.ofObject(Map.of(utf8Slice("b"), Variant.ofInt(3)));

        // Mimic a nullable Parquet/ORC column wrapped by toNotNullSupressedBlock where each non-null row gets a unique dictionary id
        VariableWidthBlockBuilder dictionaryBuilder = new VariableWidthBlockBuilder(null, 4, 64);
        dictionaryBuilder.writeEntry(objectA1.metadata().toSlice());
        dictionaryBuilder.writeEntry(objectA2.metadata().toSlice());
        dictionaryBuilder.writeEntry(objectB.metadata().toSlice());
        dictionaryBuilder.appendNull();
        Block dictionaryMetadata = DictionaryBlock.create(4, dictionaryBuilder.buildValueBlock(), new int[] {0, 1, 2, 3});

        VariableWidthBlockBuilder values = new VariableWidthBlockBuilder(null, 4, 64);
        values.writeEntry(objectA1.data());
        values.writeEntry(objectA2.data());
        values.writeEntry(objectB.data());
        values.appendNull();

        VariantBlock block = VariantBlock.create(4, dictionaryMetadata, values.buildValueBlock(), Optional.of(new long[] {0b0111L}));
        Metadata first = block.getMetadata(0);
        assertThat(first.dictionarySize()).isEqualTo(1);
        assertThat(first.get(0)).isEqualTo(utf8Slice("a"));
        // Even with distinct dictionary IDs, consecutive identical metadata bytes reuse the previous parsed Metadata
        assertThat(block.getMetadata(1)).isSameAs(first);

        Metadata third = block.getMetadata(2);
        assertThat(third.dictionarySize()).isEqualTo(1);
        assertThat(third.get(0)).isEqualTo(utf8Slice("b"));
        // Re-reading position 0 after switching to "b" reparses because the 1:1 dictionary skips the by-id array
        Metadata rereadFirst = block.getMetadata(0);
        assertThat(rereadFirst).isEqualTo(first);
        assertThat(rereadFirst).isNotSameAs(first);
    }

    @Test
    void testVariableWidthMetadataCachedAcrossRegions()
    {
        Variant firstObject = Variant.ofObject(Map.of(utf8Slice("k"), Variant.ofInt(1)));
        Variant secondObject = Variant.ofObject(Map.of(utf8Slice("k"), Variant.ofInt(2)));
        Variant thirdObject = Variant.ofObject(Map.of(utf8Slice("other"), Variant.ofString("hello")));

        VariantBlockBuilder builder = new VariantBlockBuilder(null, 4);
        builder.writeEntry(firstObject);
        builder.writeEntry(secondObject);
        builder.writeEntry(thirdObject);
        builder.writeEntry(Variant.ofLong(99));
        VariantBlock block = builder.buildValueBlock();

        Metadata firstMetadata = block.getMetadata(0);
        assertThat(block.getMetadata(0)).isSameAs(firstMetadata);
        // Consecutive rows with equal metadata bytes reuse the previous parsed Metadata instance
        assertThat(block.getMetadata(1)).isSameAs(firstMetadata);
        assertThat(block.getMetadata(3)).isSameAs(EMPTY_METADATA);

        Metadata thirdMetadata = block.getMetadata(2);
        assertThat(thirdMetadata).isNotEqualTo(firstMetadata);

        VariantBlock region = block.getRegion(1, 2);
        assertThat(region.getMetadata(1)).isSameAs(thirdMetadata);
    }
}
