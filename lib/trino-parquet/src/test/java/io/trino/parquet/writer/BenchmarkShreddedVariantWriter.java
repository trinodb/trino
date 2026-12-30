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
package io.trino.parquet.writer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.CountingOutputStream;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.reader.TestingParquetDataSource;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.schema.MessageType;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.ParquetTestUtils.createParquetWriter;
import static io.trino.parquet.ParquetTestUtils.createVariantGroup;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.parquet.writer.ShreddedVariantSchemaConverter.shredVariantType;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.VariantEncoder.encodeObject;
import static io.trino.spi.variant.VariantEncoder.encodedObjectSize;
import static java.io.OutputStream.nullOutputStream;
import static java.util.Comparator.comparing;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;

@State(Scope.Thread)
@OutputTimeUnit(SECONDS)
@Measurement(iterations = 10, time = 500, timeUnit = MILLISECONDS)
@Warmup(iterations = 10, time = 500, timeUnit = MILLISECONDS)
@Fork(2)
public class BenchmarkShreddedVariantWriter
{
    private static final int ROWS = 20_000;
    private static final int ROWS_PER_PAGE = 1_000;
    private static final int RARE_FIELDS = 100;
    private static final List<Type> FIELD_TYPES = ImmutableList.of(BIGINT, DOUBLE, VARCHAR);
    private static final MessageType UNSHREDDED_SCHEMA = new MessageType("schema", createVariantGroup("v", OPTIONAL));

    public enum MetadataSharing
    {
        // Every row has its own metadata, with only the names of its fields
        PER_ROW,
        // All rows have the same metadata, with the names of all fields
        SHARED,
    }

    @Param({"50", "200"})
    public int fieldCount;

    @Param
    public MetadataSharing metadata;

    private MessageType shreddedSchema;
    private List<Page> unshreddedPages;
    private List<Page> shreddedPages;

    @Setup
    public void setup()
            throws IOException
    {
        setup(ROWS);
        System.out.printf("%nFile size: unshredded %,d bytes, shredded %,d bytes%n", writeUnshredded(), shred());
    }

    void setup(int rowCount)
            throws IOException
    {
        ObjectSchema schema = new ObjectSchema(
                IntStream.range(0, fieldCount)
                        .mapToObj(i -> new ObjectSchema.Field(fieldName(i), new PrimitiveSchema(FIELD_TYPES.get(i % FIELD_TYPES.size()), true)))
                        .sorted(comparing(ObjectSchema.Field::name))
                        .collect(toImmutableList()),
                true);
        shreddedSchema = new MessageType("schema", shredVariantType(UNSHREDDED_SCHEMA.getType("v").asGroupType(), schema));

        Random random = new Random(23423523L);
        unshreddedPages = new ArrayList<>();
        for (int row = 0; row < rowCount; row += ROWS_PER_PAGE) {
            BlockBuilder builder = VARIANT.createBlockBuilder(null, ROWS_PER_PAGE);
            for (int i = 0; i < ROWS_PER_PAGE; i++) {
                VARIANT.writeObject(builder, createVariant(random));
            }
            unshreddedPages.add(new Page(switch (metadata) {
                case PER_ROW -> builder.build();
                case SHARED -> shareMetadata((VariantBlock) builder.build());
            }));
        }

        // A copy gets the pages of the reader
        shreddedPages = new ArrayList<>();
        Slice file = writeParquetFile(ParquetWriterOptions.builder().build(), shreddedSchema, ImmutableMap.of(), unshreddedPages);
        TestingParquetDataSource dataSource = new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, ImmutableList.of(VARIANT), ImmutableList.of("v"))) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                shreddedPages.add(page.getPage());
            }
        }
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long writeUnshredded()
            throws IOException
    {
        return write(UNSHREDDED_SCHEMA, VariantShreddingMode.DISABLED, unshreddedPages);
    }

    /// Writes pages that are already shredded with the schema of the file.
    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long copyShredded()
            throws IOException
    {
        return write(UNSHREDDED_SCHEMA, VariantShreddingMode.PRESERVE, shreddedPages);
    }

    /// Shreds pages in binary form with a given schema.
    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long shred()
            throws IOException
    {
        return write(shreddedSchema, VariantShreddingMode.DISABLED, unshreddedPages);
    }

    /// Does the work of [#shred] and chooses the schema.
    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long inferAndShred()
            throws IOException
    {
        return write(UNSHREDDED_SCHEMA, VariantShreddingMode.AUTO, unshreddedPages);
    }

    /// Returns the size of the file.
    private static long write(MessageType schema, VariantShreddingMode mode, List<Page> pages)
            throws IOException
    {
        CountingOutputStream output = new CountingOutputStream(nullOutputStream());
        try (ParquetWriter writer = createParquetWriter(output, ParquetWriterOptions.builder().setVariantShreddingMode(mode).build(), schema, ImmutableMap.of(), CompressionCodec.SNAPPY)) {
            for (Page page : pages) {
                writer.write(page);
            }
        }
        return output.getCount();
    }

    /// Creates an object that misses some of the fields and has one field without a column.
    private Variant createVariant(Random random)
    {
        ImmutableMap.Builder<Slice, Variant> fields = ImmutableMap.builder();
        for (int i = 0; i < fieldCount; i++) {
            if (random.nextInt(5) == 0) {
                continue;
            }
            fields.put(fieldName(i), switch (i % FIELD_TYPES.size()) {
                case 0 -> Variant.ofLong(random.nextLong());
                case 1 -> Variant.ofDouble(random.nextDouble());
                default -> Variant.ofString("value" + random.nextInt(100));
            });
        }
        // Too rare for a column
        fields.put(rareFieldName(random.nextInt(RARE_FIELDS)), Variant.ofLong(random.nextLong()));
        return Variant.ofObject(fields.buildOrThrow());
    }

    /// Returns the same variants with a single metadata value.
    private Block shareMetadata(VariantBlock block)
    {
        Metadata shared = Metadata.of(Stream.concat(
                        IntStream.range(0, fieldCount).mapToObj(BenchmarkShreddedVariantWriter::fieldName),
                        IntStream.range(0, RARE_FIELDS).mapToObj(BenchmarkShreddedVariantWriter::rareFieldName))
                .sorted()
                .collect(toImmutableList()));
        BlockBuilder values = VARBINARY.createBlockBuilder(null, block.getPositionCount());
        for (int position = 0; position < block.getPositionCount(); position++) {
            Variant variant = block.getVariant(position);
            int[] ids = variant.objectFieldNames().mapToInt(shared::id).toArray();
            List<Slice> fields = variant.objectValues().map(Variant::data).collect(toImmutableList());
            Slice value = Slices.allocate(encodedObjectSize(shared.dictionarySize() - 1, ids.length, fields.stream().mapToInt(Slice::length).sum()));
            int length = encodeObject(ids.length, i -> ids[i], fields::get, value, 0);
            VARBINARY.writeSlice(values, value, 0, length);
        }
        Block metadataBlock = RunLengthEncodedBlock.create(VARBINARY, shared.toSlice(), block.getPositionCount());
        return VariantBlock.create(block.getPositionCount(), metadataBlock, values.build(), Optional.empty());
    }

    private static Slice fieldName(int index)
    {
        return utf8Slice("field" + index);
    }

    private static Slice rareFieldName(int index)
    {
        return utf8Slice("rare" + index);
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkShreddedVariantWriter.class).run();
    }
}
