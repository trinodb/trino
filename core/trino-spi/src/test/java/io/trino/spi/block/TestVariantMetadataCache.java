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
        assertThat(block.getMetadata(1)).isSameAs(first);
        assertThat(block.getVariant(0).metadata()).isSameAs(first);
        assertThat(block.getVariant(1).metadata()).isSameAs(first);
        // Non-container values bypass the metadata dictionary and return EMPTY_METADATA directly
        assertThat(block.getMetadata(2)).isSameAs(EMPTY_METADATA);
        assertThat(block.getVariant(2).metadata()).isSameAs(EMPTY_METADATA);
        assertThat(block.getRetainedSizeInBytes()).isGreaterThan(initialRetainedSize);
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
        long initialRetainedSize = block.getRetainedSizeInBytes();
        Metadata first = block.getMetadata(0);
        long afterFirstRetainedSize = block.getRetainedSizeInBytes();
        Metadata second = block.getMetadata(1);
        long afterSecondRetainedSize = block.getRetainedSizeInBytes();

        assertThat(block.getMetadata(2)).isSameAs(first);
        assertThat(block.getMetadata(3)).isSameAs(second);
        assertThat(first).isNotEqualTo(second);
        // Retained size accounts for both the cache array and each distinct parsed Metadata entry
        assertThat(afterFirstRetainedSize).isGreaterThan(initialRetainedSize);
        assertThat(afterSecondRetainedSize).isGreaterThan(afterFirstRetainedSize);
    }

    @Test
    void testOneToOneDictionaryReusesIdenticalConsecutiveMetadata()
    {
        Variant firstObject = Variant.ofObject(Map.of(utf8Slice("k"), Variant.ofInt(1)));
        Variant secondObject = Variant.ofObject(Map.of(utf8Slice("k"), Variant.ofInt(2)));
        Variant thirdObject = Variant.ofObject(Map.of(utf8Slice("k"), Variant.ofInt(3)));

        // Mimic a nullable Parquet/ORC column wrapped by toNotNullSupressedBlock where each non-null row gets a unique dictionary id
        VariableWidthBlockBuilder dictionaryBuilder = new VariableWidthBlockBuilder(null, 4, 64);
        dictionaryBuilder.writeEntry(firstObject.metadata().toSlice());
        dictionaryBuilder.writeEntry(secondObject.metadata().toSlice());
        dictionaryBuilder.writeEntry(thirdObject.metadata().toSlice());
        dictionaryBuilder.appendNull();
        Block dictionaryMetadata = DictionaryBlock.create(4, dictionaryBuilder.buildValueBlock(), new int[] {0, 1, 2, 3});

        VariableWidthBlockBuilder values = new VariableWidthBlockBuilder(null, 4, 64);
        values.writeEntry(firstObject.data());
        values.writeEntry(secondObject.data());
        values.writeEntry(thirdObject.data());
        values.appendNull();

        VariantBlock block = VariantBlock.create(4, dictionaryMetadata, values.buildValueBlock(), Optional.of(new long[] {0b0111L}));
        Metadata first = block.getMetadata(0);
        // Even with distinct dictionary IDs, identical metadata bytes reuse the previous parsed Metadata
        assertThat(block.getMetadata(1)).isSameAs(first);
        assertThat(block.getMetadata(2)).isSameAs(first);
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
