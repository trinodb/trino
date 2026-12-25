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
package io.trino.plugin.iceberg;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSetMultimap;
import com.google.common.collect.SetMultimap;
import io.airlift.slice.Slice;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.reader.TestingParquetDataSource;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.parquet.writer.VariantShreddingMode;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.block.ShreddedVariantTesting.randomFileSchema;
import static io.trino.block.ShreddedVariantTesting.randomVariant;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.block.ShreddedVariantTesting.widenIntegers;
import static io.trino.parquet.ParquetTestUtils.getShreddedVariants;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.plugin.iceberg.util.IcebergParquetSchemaConverter.convert;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static org.assertj.core.api.Assertions.assertThat;

/// Verifies that the files follow the specification, by reading them with the implementation of Iceberg.
class TestShreddedVariantInterop
{
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "v", Types.VariantType.get()),
            Types.NestedField.optional(2, "a", Types.ListType.ofOptional(3, Types.VariantType.get())));

    @Test
    void testIcebergReadsRandomVariants()
    {
        SetMultimap<VariantShreddingMode, String> shreddedVariants = HashMultimap.create();
        for (int seed = 0; seed < 200; seed++) {
            try {
                assertIcebergReadsRandomVariants(new Random(seed), shreddedVariants);
            }
            catch (Throwable e) {
                throw new AssertionError("Failed for seed " + seed, e);
            }
        }
        assertThat(shreddedVariants).isEqualTo(ImmutableSetMultimap.of(
                VariantShreddingMode.PRESERVE,
                "v",
                VariantShreddingMode.PRESERVE,
                "a.list.element",
                VariantShreddingMode.AUTO,
                "v",
                VariantShreddingMode.AUTO,
                "a.list.element"));
    }

    /// @param shreddedVariants collects the paths of the shredded variants
    private static void assertIcebergReadsRandomVariants(Random random, SetMultimap<VariantShreddingMode, String> shreddedVariants)
            throws IOException
    {
        VariantShreddingSchema shreddingSchema = randomFileSchema(random, 3);
        int rowCount = random.nextInt(1, 100);
        List<Variant> values = new ArrayList<>();
        for (int i = 0; i < rowCount; i++) {
            values.add(random.nextInt(8) == 0 ? null : randomVariant(random, shreddingSchema));
        }

        // The first page decides how the file is shredded when the schema is preserved
        VariantShreddingMode mode = random.nextBoolean() ? VariantShreddingMode.PRESERVE : VariantShreddingMode.AUTO;
        ParquetWriterOptions options = ParquetWriterOptions.builder()
                .setVariantShreddingMode(mode)
                .setMaxPageValueCount(random.nextInt(1, 100))
                .build();
        int[] offsets = IntStream.rangeClosed(0, rowCount).map(row -> row / 3 * 3).toArray();
        List<Page> pages = new ArrayList<>();
        for (Block variants : ImmutableList.of(
                shred(values, shreddingSchema, random.nextBoolean()),
                shred(values, randomFileSchema(random, 3), random.nextBoolean()))) {
            pages.add(new Page(variants, ArrayBlock.fromElementBlock(rowCount, Optional.empty(), offsets, variants)));
        }
        Slice file = writeParquetFile(options, convert(SCHEMA, "table"), ImmutableMap.of(), pages);
        shreddedVariants.putAll(mode, getShreddedVariants(MetadataReader.readFooter(new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions()), Optional.empty()).getFileMetaData().getSchema()));

        int row = 0;
        try (CloseableIterable<Record> records = Parquet.read(new InMemoryInputFile(file.getBytes()))
                .project(SCHEMA)
                .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(SCHEMA, fileSchema))
                .build()) {
            for (Record record : records) {
                int position = row % rowCount;
                assertVariant(record.getField("v"), values.get(position));
                List<?> elements = (List<?>) record.getField("a");
                assertThat(elements).hasSize(offsets[position + 1] - offsets[position]);
                for (int i = 0; i < elements.size(); i++) {
                    assertVariant(elements.get(i), values.get(offsets[position] + i));
                }
                row++;
            }
        }
        assertThat(row).isEqualTo(rowCount * pages.size());
    }

    private static void assertVariant(Object icebergVariant, Variant expected)
    {
        if (expected == null) {
            assertThat(icebergVariant).isNull();
            return;
        }
        org.apache.iceberg.variants.Variant variant = (org.apache.iceberg.variants.Variant) icebergVariant;
        ByteBuffer metadata = ByteBuffer.allocate(variant.metadata().sizeInBytes()).order(LITTLE_ENDIAN);
        variant.metadata().writeTo(metadata, 0);
        ByteBuffer value = ByteBuffer.allocate(variant.value().sizeInBytes()).order(LITTLE_ENDIAN);
        variant.value().writeTo(value, 0);
        Variant actual = Variant.from(Metadata.from(wrappedBuffer(metadata.array())), wrappedBuffer(value.array()));
        assertThat(widenIntegers(actual.toObject())).isEqualTo(widenIntegers(expected.toObject()));
    }
}
