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
package io.trino.parquet.reader;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Variant;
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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.reader.ShreddedVariantGroups.toParquetType;
import static io.trino.parquet.reader.ShreddedVariantGroups.writeFile;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.util.Comparator.comparing;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;

@State(Scope.Thread)
@OutputTimeUnit(SECONDS)
@Measurement(iterations = 10, time = 500, timeUnit = MILLISECONDS)
@Warmup(iterations = 10, time = 500, timeUnit = MILLISECONDS)
@Fork(2)
public class BenchmarkShreddedVariantReader
{
    private static final int ROWS = 20_000;
    private static final int FIELDS_PER_NESTED_OBJECT = 10;
    private static final List<Type> FIELD_TYPES = ImmutableList.of(BIGINT, DOUBLE, VARCHAR);

    public enum Shape
    {
        // All fields are in the root object
        FLAT,
        // The root object has objects with ten fields each
        NESTED,
    }

    @Param
    public Shape shape;

    @Param({"50", "200"})
    public int fieldCount;

    /// Fraction of the variants that are null, and of the fields that are missing
    @Param({"0.0", "0.1"})
    public double nullFraction;

    private ParquetDataSource dataSource;
    private ParquetMetadata metadata;
    private List<VariantBlock> blocks;

    @Setup
    public void setup()
            throws IOException
    {
        setup(ROWS);
    }

    void setup(int rowCount)
            throws IOException
    {
        VariantShreddingSchema schema = switch (shape) {
            case FLAT -> createSchema(fieldCount);
            case NESTED -> new ObjectSchema(
                    IntStream.range(0, fieldCount / FIELDS_PER_NESTED_OBJECT)
                            .mapToObj(i -> new ObjectSchema.Field(fieldName(i), createSchema(FIELDS_PER_NESTED_OBJECT)))
                            .sorted(comparing(ObjectSchema.Field::name))
                            .collect(toImmutableList()),
                    true);
        };
        Random random = new Random(23423523L);
        MessageType messageType = new MessageType("schema", toParquetType("v", OPTIONAL, schema, random));
        List<Variant> values = new ArrayList<>();
        for (int row = 0; row < rowCount; row++) {
            values.add(random.nextDouble() < nullFraction ? null : createVariant(random));
        }

        Path file = Files.createTempFile("shredded-variant", ".parquet");
        try {
            writeFile(file, messageType, shred(values, schema, true));
            dataSource = new TestingParquetDataSource(wrappedBuffer(Files.readAllBytes(file)), ParquetReaderOptions.defaultOptions());
        }
        finally {
            Files.delete(file);
        }
        metadata = MetadataReader.readFooter(dataSource, Optional.empty());
        blocks = read();
    }

    /// Reads the column, which includes the work of [#createShredded].
    @Benchmark
    @OperationsPerInvocation(ROWS)
    public List<VariantBlock> read()
            throws IOException
    {
        List<VariantBlock> blocks = new ArrayList<>();
        try (ParquetReader reader = createParquetReader(dataSource, metadata, ImmutableList.of(VARIANT), ImmutableList.of("v"))) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                blocks.add((VariantBlock) page.getBlock(0));
            }
        }
        return blocks;
    }

    /// Creates the blocks from columns that are already read, which is mostly the validation of the columns.
    @Benchmark
    @OperationsPerInvocation(ROWS)
    public List<VariantBlock> createShredded()
    {
        List<VariantBlock> result = new ArrayList<>(blocks.size());
        for (VariantBlock block : blocks) {
            result.add(VariantBlock.createShredded(
                    block.getPositionCount(),
                    block.getShreddedMetadata(),
                    block.getShreddingSchema(),
                    block.getShreddedRoot(),
                    Optional.ofNullable(block.getRawValueIsValid())));
        }
        return result;
    }

    private static ObjectSchema createSchema(int fieldCount)
    {
        return new ObjectSchema(
                IntStream.range(0, fieldCount)
                        .mapToObj(i -> new ObjectSchema.Field(fieldName(i), new PrimitiveSchema(FIELD_TYPES.get(i % FIELD_TYPES.size()), true)))
                        .sorted(comparing(ObjectSchema.Field::name))
                        .collect(toImmutableList()),
                true);
    }

    private Variant createVariant(Random random)
    {
        return switch (shape) {
            case FLAT -> createObject(random, fieldCount);
            case NESTED -> {
                ImmutableMap.Builder<Slice, Variant> objects = ImmutableMap.builder();
                for (int i = 0; i < fieldCount / FIELDS_PER_NESTED_OBJECT; i++) {
                    if (random.nextDouble() >= nullFraction) {
                        objects.put(fieldName(i), createObject(random, FIELDS_PER_NESTED_OBJECT));
                    }
                }
                yield Variant.ofObject(objects.buildOrThrow());
            }
        };
    }

    private Variant createObject(Random random, int fieldCount)
    {
        ImmutableMap.Builder<Slice, Variant> fields = ImmutableMap.builder();
        for (int i = 0; i < fieldCount; i++) {
            if (random.nextDouble() >= nullFraction) {
                fields.put(fieldName(i), switch (i % FIELD_TYPES.size()) {
                    case 0 -> Variant.ofLong(random.nextLong());
                    case 1 -> Variant.ofDouble(random.nextDouble());
                    default -> Variant.ofString("value" + random.nextInt(100));
                });
            }
        }
        return Variant.ofObject(fields.buildOrThrow());
    }

    private static Slice fieldName(int index)
    {
        return utf8Slice("field" + index);
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkShreddedVariantReader.class).run();
    }
}
