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
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.variant.VariantEncoder.encodeObject;
import static io.trino.spi.variant.VariantEncoder.encodedObjectSize;
import static java.util.Comparator.comparing;

/// Measures building the binary form of objects from their shredded columns.
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Fork(2)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class BenchmarkShreddedVariantReconstruction
{
    private static final int POSITIONS = 1024;
    private static final int RARE_FIELDS = 100;
    private static final List<Type> FIELD_TYPES = ImmutableList.of(BIGINT, DOUBLE, VARCHAR);
    static final Slice BIGINT_FIELD = fieldName(0);
    static final Slice VARCHAR_FIELD = fieldName(2);

    public enum MetadataSharing
    {
        // The metadata of a row has the names of its own fields
        PER_ROW,
        // All rows have the same metadata, which has the names of all fields
        SHARED,
        SHARED_UNSORTED,
    }

    public enum Shape
    {
        FIELDS_5(5, 80),
        FIELDS_50(50, 80),
        FIELDS_200(200, 80),
        FIELDS_200_SPARSE(200, 5);

        private final int fieldCount;
        private final int presentPercent;

        Shape(int fieldCount, int presentPercent)
        {
            this.fieldCount = fieldCount;
            this.presentPercent = presentPercent;
        }
    }

    @Param
    public Shape shape;

    @Param
    public MetadataSharing metadata;

    private VariantBlock block;

    @Setup
    public void setup()
    {
        ObjectSchema schema = new ObjectSchema(
                IntStream.range(0, shape.fieldCount)
                        .mapToObj(i -> new ObjectSchema.Field(fieldName(i), new PrimitiveSchema(FIELD_TYPES.get(i % FIELD_TYPES.size()), true)))
                        .sorted(comparing(ObjectSchema.Field::name))
                        .collect(toImmutableList()),
                true);

        Random random = new Random(42);
        List<Slice> names = new ArrayList<>();
        IntStream.range(0, shape.fieldCount).mapToObj(BenchmarkShreddedVariantReconstruction::fieldName).forEach(names::add);
        IntStream.range(0, RARE_FIELDS).mapToObj(BenchmarkShreddedVariantReconstruction::rareName).forEach(names::add);
        if (metadata == MetadataSharing.SHARED_UNSORTED) {
            Collections.shuffle(names, random);
        }
        else {
            Collections.sort(names);
        }
        Metadata sharedMetadata = Metadata.of(names);

        // The last row is not read, see convertBlock
        block = shred(IntStream.rangeClosed(0, POSITIONS).mapToObj(_ -> createVariant(random, sharedMetadata)).collect(toImmutableList()), schema, true);
    }

    @Benchmark
    @OperationsPerInvocation(POSITIONS)
    public Variant[] getVariant()
    {
        Variant[] variants = new Variant[POSITIONS];
        for (int position = 0; position < POSITIONS; position++) {
            variants[position] = block.getVariant(position);
        }
        return variants;
    }

    /// Converts all rows at once, which a block does only one time. A region that is shorter than the block is a new block without
    /// a converted copy, and shares the columns.
    @Benchmark
    @OperationsPerInvocation(POSITIONS)
    public Block convertBlock()
    {
        return block.getRegion(0, POSITIONS).getValues();
    }

    /// Reads a BIGINT and a VARCHAR field of every row. The result is null for a missing field.
    @Benchmark
    @OperationsPerInvocation(POSITIONS)
    public Variant[] getFields()
    {
        Variant[] variants = new Variant[2 * POSITIONS];
        for (int position = 0; position < POSITIONS; position++) {
            variants[2 * position] = block.getShreddedObjectField(position, BIGINT_FIELD).orElse(null);
            variants[2 * position + 1] = block.getShreddedObjectField(position, VARCHAR_FIELD).orElse(null);
        }
        return variants;
    }

    /// Creates an object that misses some of the fields and has one field without a column.
    private Variant createVariant(Random random, Metadata sharedMetadata)
    {
        Map<Slice, Slice> fields = new TreeMap<>();
        for (int i = 0; i < shape.fieldCount; i++) {
            if (random.nextInt(100) >= shape.presentPercent) {
                continue;
            }
            Variant value = switch (i % FIELD_TYPES.size()) {
                case 0 -> Variant.ofLong(random.nextLong());
                case 1 -> Variant.ofDouble(random.nextDouble());
                default -> Variant.ofString("value" + random.nextInt(100));
            };
            fields.put(fieldName(i), value.data());
        }
        fields.put(rareName(random.nextInt(RARE_FIELDS)), Variant.ofLong(random.nextLong()).data());

        Metadata rowMetadata = metadata == MetadataSharing.PER_ROW ? Metadata.of(fields.keySet()) : sharedMetadata;
        int[] ids = fields.keySet().stream().mapToInt(rowMetadata::id).toArray();
        List<Slice> values = ImmutableList.copyOf(fields.values());
        Slice object = Slices.allocate(encodedObjectSize(
                IntStream.of(ids).max().orElseThrow(),
                ids.length,
                values.stream().mapToInt(Slice::length).sum()));
        encodeObject(ids.length, i -> ids[i], values::get, object, 0);
        return Variant.from(rowMetadata, object);
    }

    private static Slice fieldName(int index)
    {
        return utf8Slice("field" + index);
    }

    private static Slice rareName(int index)
    {
        return utf8Slice("rare" + index);
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkShreddedVariantReconstruction.class).run();
    }
}
