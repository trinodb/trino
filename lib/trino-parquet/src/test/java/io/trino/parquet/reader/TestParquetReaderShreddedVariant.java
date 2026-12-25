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
import io.airlift.units.DataSize;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ArrayNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.Type.Repetition;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.function.ObjIntConsumer;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.block.ShreddedVariantTesting.assertNotConvertedAndConvert;
import static io.trino.block.ShreddedVariantTesting.randomShreddingSchema;
import static io.trino.block.ShreddedVariantTesting.randomVariant;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.reader.ShreddedVariantGroups.toParquetType;
import static io.trino.parquet.reader.ShreddedVariantGroups.writeVariant;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.type.JsonType.JSON;
import static org.apache.parquet.schema.LogicalTypeAnnotation.listType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.mapType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.stringType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestParquetReaderShreddedVariant
{
    private static final List<String> COLUMN_NAMES = ImmutableList.of("id", "v", "r", "a", "m");
    private static final List<Type> TYPES = ImmutableList.of(
            BIGINT,
            VARIANT,
            rowType(field("v", VARIANT)),
            new ArrayType(VARIANT),
            new MapType(VARCHAR, VARIANT, new TypeOperators()));

    @TempDir
    private Path directory;

    @Test
    void testReadRandomVariants()
    {
        int skippedRows = 0;
        for (int seed = 0; seed < 200; seed++) {
            try {
                skippedRows += assertReadRandomVariants(new Random(seed));
            }
            catch (Throwable e) {
                throw new AssertionError("Failed for seed " + seed, e);
            }
        }
        assertThat(skippedRows).isPositive();
    }

    /// Returns the number of rows that the reader skipped because of the predicate.
    private int assertReadRandomVariants(Random random)
            throws IOException
    {
        VariantShreddingSchema schema = randomFileSchema(random);
        // Values that stop matching the schema of the file leave the typed columns of the later pages empty
        VariantShreddingSchema laterSchema = random.nextInt(3) == 0 ? randomFileSchema(random) : schema;
        Repetition repetition = random.nextInt(3) == 0 ? REQUIRED : OPTIONAL;
        int rowCount = random.nextInt(1, 200);
        List<Variant> values = new ArrayList<>();
        for (int row = 0; row < rowCount; row++) {
            values.add(repetition == OPTIONAL && random.nextInt(8) == 0 ? null : randomVariant(random, row < rowCount / 2 ? schema : laterSchema));
        }
        boolean completeMetadata = random.nextInt(4) != 0;
        VariantBlock shredded = shred(values, schema, completeMetadata);
        // Writers can omit the value column when all values are shredded
        VariantShreddingSchema fileSchema = omitUnusedValues(random, schema, shredded.getShreddedRoot());

        MessageType messageType = Types.buildMessage()
                .required(INT64).named("id")
                .addField(toParquetType("v", repetition, fileSchema, random))
                .optionalGroup()
                .addField(toParquetType("v", repetition, fileSchema, random))
                .named("r")
                .optionalGroup().as(listType())
                .repeatedGroup()
                .addField(toParquetType("element", repetition, fileSchema, random))
                .named("list")
                .named("a")
                .optionalGroup().as(mapType())
                .repeatedGroup()
                .required(BINARY).as(stringType()).named("key")
                .addField(toParquetType("value", repetition, fileSchema, random))
                .named("key_value")
                .named("m")
                .named("schema");
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(new LocalOutputFile(directory.resolve("random.parquet")))
                .withWriterVersion(random.nextBoolean() ? WriterVersion.PARQUET_1_0 : WriterVersion.PARQUET_2_0)
                .withDictionaryEncoding(random.nextBoolean())
                .withRowGroupRowCountLimit(random.nextInt(20, 200))
                // The size limit gives the columns different page boundaries
                .withPageSize(random.nextInt(64, 500))
                .withMinRowCountForPageSizeCheck(1);
        ShreddedVariantGroups.writeFile(builder, messageType, rowCount, (group, row) -> {
            group.append("id", (long) row);
            if (values.get(row) != null) {
                writeVariant(group.addGroup("v"), shredded, row);
            }
            int rowPosition = rowPosition(row, rowCount);
            if (rowPosition >= 0) {
                Group nested = group.addGroup("r");
                if (values.get(rowPosition) != null) {
                    writeVariant(nested.addGroup("v"), shredded, rowPosition);
                }
            }
            int[] elementPositions = elementPositions(row, rowCount);
            if (elementPositions != null) {
                Group array = group.addGroup("a");
                Group map = group.addGroup("m");
                for (int position : elementPositions) {
                    Group element = array.addGroup("list");
                    Group entry = map.addGroup("key_value").append("key", "key" + position);
                    if (values.get(position) != null) {
                        writeVariant(element.addGroup("element"), shredded, position);
                        writeVariant(entry.addGroup("value"), shredded, position);
                    }
                }
            }
        });

        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(random.nextInt(1, 100))
                .withMaxBufferSize(DataSize.of(random.nextInt(1, 20), KILOBYTE))
                .build();
        ParquetDataSource dataSource = dataSource(directory.resolve("random.parquet"), options);

        assertThat(readRows(dataSource, options, TupleDomain.all(), random, false, fileSchema, values, completeMetadata))
                .containsExactlyElementsOf(IntStream.range(0, rowCount).boxed().toList());

        // Skips the pages without any of the rows, and parts of the other pages
        int firstRow = random.nextInt(rowCount);
        int lastRow = random.nextInt(firstRow, rowCount);
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of(
                "id", Domain.create(ValueSet.ofRanges(Range.range(BIGINT, (long) firstRow, true, (long) lastRow, true)), false)));
        List<Integer> rows = readRows(dataSource, options, predicate, random, true, fileSchema, values, completeMetadata);
        assertThat(rows).containsAll(IntStream.rangeClosed(firstRow, lastRow).boxed().toList());
        return rowCount - rows.size();
    }

    /// Reads and checks the rows, and returns their numbers.
    private static List<Integer> readRows(
            ParquetDataSource dataSource,
            ParquetReaderOptions options,
            TupleDomain<String> predicate,
            Random random,
            boolean skipRows,
            VariantShreddingSchema fileSchema,
            List<Variant> values,
            boolean sameBytes)
            throws IOException
    {
        List<Integer> rows = new ArrayList<>();
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(dataSource, metadata, options, newSimpleAggregatedMemoryContext(), TYPES, COLUMN_NAMES, predicate)) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                Block ids = page.getBlock(0);
                IntStream.range(0, ids.getPositionCount())
                        .map(position -> (int) BIGINT.getLong(ids, position))
                        .forEach(rows::add);
                if (skipRows && random.nextBoolean()) {
                    if (random.nextBoolean()) {
                        continue;
                    }
                    int[] positions = IntStream.range(0, page.getPositionCount()).filter(_ -> random.nextInt(3) == 0).toArray();
                    page.selectPositions(positions, 0, positions.length);
                }
                assertPage(page, fileSchema, values, sameBytes);
            }
        }
        return rows;
    }

    private static void assertPage(SourcePage page, VariantShreddingSchema fileSchema, List<Variant> values, boolean sameBytes)
    {
        int rowCount = values.size();
        for (int position = 0; position < page.getPositionCount(); position++) {
            int row = (int) BIGINT.getLong(page.getBlock(0), position);
            assertVariant(page.getBlock(1), position, values.get(row), sameBytes);

            int rowPosition = rowPosition(row, rowCount);
            List<?> nested = (List<?>) TYPES.get(2).getObjectValue(page.getBlock(2), position);
            if (rowPosition < 0) {
                assertThat(nested).isNull();
            }
            else {
                assertVariant(nested.getFirst(), values.get(rowPosition), sameBytes);
            }

            int[] elementPositions = elementPositions(row, rowCount);
            List<?> array = (List<?>) TYPES.get(3).getObjectValue(page.getBlock(3), position);
            Map<?, ?> map = (Map<?, ?>) TYPES.get(4).getObjectValue(page.getBlock(4), position);
            if (elementPositions == null) {
                assertThat(array).isNull();
                assertThat(map).isNull();
                continue;
            }
            assertThat(array).hasSize(elementPositions.length);
            assertThat(map).hasSize(elementPositions.length);
            for (int i = 0; i < elementPositions.length; i++) {
                assertVariant(array.get(i), values.get(elementPositions[i]), sameBytes);
                assertThat(map.containsKey("key" + elementPositions[i])).isTrue();
                assertVariant(map.get("key" + elementPositions[i]), values.get(elementPositions[i]), sameBytes);
            }
        }
        VariantBlock block = (VariantBlock) page.getBlock(1).getUnderlyingValueBlock();
        assertThat(block.getShreddingSchema()).isEqualTo(fileSchema);
        assertNotConvertedAndConvert(block);
    }

    private static void assertVariant(Block block, int position, Variant expected, boolean sameBytes)
    {
        assertVariant(VARIANT.getObjectValue(block, position), expected, sameBytes);
    }

    private static void assertVariant(Object actual, Variant expected, boolean sameBytes)
    {
        if (expected == null) {
            assertThat(actual).isNull();
            return;
        }
        // Variant equality ignores differences such as the width of integers, and NaN is not equal to itself
        assertThat(((Variant) actual).toObject()).isEqualTo(expected.toObject());
        if (sameBytes) {
            assertThat(((Variant) actual).data()).isEqualTo(expected.data());
            assertThat(((Variant) actual).metadata()).isEqualTo(expected.metadata());
        }
    }

    /// Returns the position of the value in the row column, or -1 if the row is null.
    private static int rowPosition(int row, int rowCount)
    {
        return row % 5 == 0 ? -1 : rowCount - 1 - row;
    }

    /// Returns the positions of the values in the array and map columns, or null if they are null.
    private static int[] elementPositions(int row, int rowCount)
    {
        if (row % 5 == 1) {
            return null;
        }
        return IntStream.range(row, Math.min(row + row % 4, rowCount)).toArray();
    }

    private static VariantShreddingSchema randomFileSchema(Random random)
    {
        while (true) {
            VariantShreddingSchema schema = randomShreddingSchema(random, 3);
            // Parquet does not have groups without columns
            if (!hasObjectWithoutFields(schema)) {
                return schema;
            }
        }
    }

    private static boolean hasObjectWithoutFields(VariantShreddingSchema schema)
    {
        return switch (schema) {
            case UntypedSchema _, PrimitiveSchema _ -> false;
            case ObjectSchema objectSchema -> objectSchema.fields().isEmpty() ||
                    objectSchema.fields().stream().anyMatch(field -> hasObjectWithoutFields(field.schema()));
            case ArraySchema(VariantShreddingSchema elementSchema, _) -> hasObjectWithoutFields(elementSchema);
        };
    }

    private static VariantShreddingSchema omitUnusedValues(Random random, VariantShreddingSchema schema, ShreddedVariantNode node)
    {
        boolean hasUntypedValue = node.getUntypedValues() != null || random.nextBoolean();
        return switch (schema) {
            case UntypedSchema _ -> schema;
            case PrimitiveSchema(Type type, _) -> new PrimitiveSchema(type, hasUntypedValue);
            case ObjectSchema objectSchema -> {
                List<ObjectSchema.Field> fields = new ArrayList<>();
                for (int i = 0; i < objectSchema.fields().size(); i++) {
                    ObjectSchema.Field field = objectSchema.fields().get(i);
                    fields.add(new ObjectSchema.Field(field.name(), omitUnusedValues(random, field.schema(), ((ObjectNode) node).getFieldNode(i))));
                }
                yield new ObjectSchema(fields, hasUntypedValue);
            }
            case ArraySchema(VariantShreddingSchema elementSchema, _) -> new ArraySchema(omitUnusedValues(random, elementSchema, ((ArrayNode) node).getElementNode()), hasUntypedValue);
        };
    }

    @Test
    void testReadAsJson()
            throws IOException
    {
        VariantShreddingSchema schema = objectSchema(ImmutableMap.of("a", new PrimitiveSchema(INTEGER, true), "b", new PrimitiveSchema(VARCHAR, true)));
        List<Variant> values = Arrays.asList(
                Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofInt(1), utf8Slice("b"), Variant.ofString("x"), utf8Slice("c"), Variant.ofBoolean(true))),
                null,
                Variant.NULL_VALUE,
                Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofString("one"))));
        List<Object> expected = Arrays.asList("{\"a\":1,\"b\":\"x\",\"c\":true}", null, "null", "{\"a\":\"one\"}");
        assertThat(readColumn(writeFile("v", schema, values), "v", JSON))
                .containsExactlyElementsOf(expected);

        MessageType arraySchema = Types.buildMessage()
                .optionalGroup().as(listType())
                .repeatedGroup()
                .addField(toParquetType("element", OPTIONAL, schema, new Random(0)))
                .named("list")
                .named("a")
                .named("schema");
        VariantBlock shredded = shred(values, schema, true);
        Path arrayFile = writeFile(arraySchema, 1, (group, _) -> {
            Group array = group.addGroup("a");
            for (int position = 0; position < shredded.getPositionCount(); position++) {
                Group element = array.addGroup("list");
                if (!shredded.isNull(position)) {
                    writeVariant(element.addGroup("element"), shredded, position);
                }
            }
        });
        assertThat(readColumn(arrayFile, "a", new ArrayType(JSON)))
                .containsExactly(expected);

        Map<Type, Variant> unsupportedValues = ImmutableMap.of(
                TIME_MICROS, Variant.ofTimeMicrosNtz(1),
                TIMESTAMP_NANOS, Variant.ofTimestampNanosNtz(1),
                TIMESTAMP_TZ_NANOS, Variant.ofTimestampNanosUtc(1),
                UUID, Variant.ofUuid(new UUID(1, 2)));
        for (Map.Entry<Type, Variant> entry : unsupportedValues.entrySet()) {
            Path file = writeFile(
                    "v",
                    objectSchema(ImmutableMap.of("a", new ArraySchema(new PrimitiveSchema(entry.getKey(), true), true))),
                    ImmutableList.of(Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofArray(ImmutableList.of(entry.getValue()))))));
            assertThatThrownBy(() -> readColumn(file, "v", JSON))
                    .isInstanceOf(TrinoException.class)
                    .hasMessage("Reading a variant with a value of type %s as JSON is not supported", entry.getKey().getDisplayName());
        }
    }

    /// Column names are not case-sensitive in Trino, but the keys of a variant object are.
    @Test
    void testFieldNamesAreCaseSensitive()
            throws IOException
    {
        VariantShreddingSchema schema = objectSchema(ImmutableMap.of("userId", new PrimitiveSchema(INTEGER, true), "USERID", objectSchema(ImmutableMap.of("Id", new PrimitiveSchema(INTEGER, true)))));
        List<Variant> values = ImmutableList.of(Variant.ofObject(ImmutableMap.of(
                utf8Slice("userId"), Variant.ofInt(1),
                utf8Slice("USERID"), Variant.ofObject(ImmutableMap.of(utf8Slice("Id"), Variant.ofInt(2))),
                utf8Slice("userid"), Variant.ofInt(3))));
        assertThat(readColumn(writeFile("Event", schema, values), "event", VARIANT))
                .containsExactlyElementsOf(values);

        // Some writers do not annotate the column as a variant
        MessageType annotated = new MessageType("schema", toParquetType("Event", OPTIONAL, schema, new Random(0)));
        MessageType notAnnotated = Types.buildMessage()
                .optionalGroup()
                .addFields(annotated.getType("Event").asGroupType().getFields().toArray(org.apache.parquet.schema.Type[]::new))
                .named("Event")
                .named("schema");
        assertThat(readColumn(writeFile(notAnnotated, shred(values, schema, true)), "event", VARIANT))
                .containsExactlyElementsOf(values);
    }

    @Test
    void testDictionaryEncodedColumn()
            throws IOException
    {
        List<Variant> values = IntStream.range(0, 100)
                .mapToObj(row -> Variant.ofString("value" + row % 3))
                .toList();
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        ParquetDataSource dataSource = dataSource(writeFile("v", new PrimitiveSchema(VARCHAR, true), values), options);
        int rowCount = 0;
        int dictionaryPages = 0;
        try (ParquetReader reader = createParquetReader(dataSource, MetadataReader.readFooter(dataSource, Optional.empty()), ImmutableList.of(VARIANT), ImmutableList.of("v"))) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                PrimitiveNode root = (PrimitiveNode) ((VariantBlock) page.getBlock(0)).getShreddedRoot();
                // A page with one row does not use a dictionary
                if (page.getPositionCount() > 1) {
                    assertThat(root.getTypedValues()).isInstanceOf(DictionaryBlock.class);
                    dictionaryPages++;
                }
                assertThat(root.getUntypedValues()).isNull();
                rowCount += page.getPositionCount();
            }
        }
        assertThat(rowCount).isEqualTo(values.size());
        assertThat(dictionaryPages).isPositive();
    }

    @Test
    void testMissingValueIsVariantNull()
            throws IOException
    {
        // The specification requires a value, and says that a missing one must be read as Variant null
        MessageType schema = Types.buildMessage()
                .addField(toParquetType("shredded", REQUIRED, new PrimitiveSchema(INTEGER, true), new Random(0)))
                .addField(toParquetType("unshredded", REQUIRED, UntypedSchema.INSTANCE, new Random(0)))
                .named("schema");
        Path file = writeFile(schema, 1, (group, _) -> {
            for (String column : ImmutableList.of("shredded", "unshredded")) {
                group.addGroup(column).append("metadata", Binary.fromConstantByteArray(Metadata.EMPTY_METADATA.toSlice().getBytes()));
            }
        });
        assertThat(readColumn(file, "shredded", VARIANT)).containsExactly(Variant.NULL_VALUE);
        assertThat(readColumn(file, "unshredded", VARIANT)).containsExactly(Variant.NULL_VALUE);
    }

    @Test
    void testValueConflictsWithTypedValue()
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .addField(toParquetType("v", REQUIRED, new PrimitiveSchema(INTEGER, true), new Random(0)))
                .named("schema");
        Path file = writeFile(schema, 1, (group, _) -> group.addGroup("v")
                .append("metadata", Binary.fromConstantByteArray(Metadata.EMPTY_METADATA.toSlice().getBytes()))
                .append("value", Binary.fromConstantByteArray(Variant.ofInt(1).data().getBytes()))
                .append("typed_value", 1));
        assertThatThrownBy(() -> readColumn(file, "v", VARIANT))
                .cause()
                .isInstanceOf(ParquetCorruptionException.class)
                .hasMessageStartingWith("Malformed Parquet file. Invalid shredded variant column v: ")
                .hasCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testMissingMetadata()
            throws IOException
    {
        // The specification requires the metadata, but some writers make the column optional
        MessageType schema = MessageTypeParser.parseMessageType(
                """
                message schema {
                  optional group shredded (VARIANT(1)) { optional binary metadata; optional binary value; optional int32 typed_value; }
                  optional group unshredded (VARIANT(1)) { optional binary metadata; optional binary value; }
                  optional group missing (VARIANT(1)) { optional binary metadata; optional binary value; }
                }
                """);
        Path file = writeFile(schema, 1, (group, _) -> {
            group.addGroup("shredded").append("typed_value", 1);
            group.addGroup("unshredded").append("value", Binary.fromConstantByteArray(Variant.ofInt(1).data().getBytes()));
        });
        for (String column : ImmutableList.of("shredded", "unshredded")) {
            assertThatThrownBy(() -> readColumn(file, column, VARIANT))
                    .cause()
                    .isInstanceOf(ParquetCorruptionException.class)
                    .hasMessageStartingWith("Malformed Parquet file. Variant column " + column + " has a row without metadata");
        }
        assertThat(readColumn(file, "missing", VARIANT)).containsExactly((Object) null);
    }

    @Test
    void testNullAndMissingAndPresentValues()
            throws IOException
    {
        MessageType schema = MessageTypeParser.parseMessageType(
                """
                message schema {
                  optional group shredded (VARIANT(1)) { optional binary metadata; optional binary value; optional binary typed_value (STRING); }
                  optional group unshredded (VARIANT(1)) { optional binary metadata; optional binary value; }
                  optional group valueless (VARIANT(1)) { required binary metadata; optional binary value; }
                }
                """);
        Binary metadata = Binary.fromConstantByteArray(Metadata.EMPTY_METADATA_SLICE.getBytes());
        List<Variant> values = IntStream.range(0, 100)
                .mapToObj(row -> switch (row % 4) {
                    case 0 -> null;
                    case 1 -> Variant.NULL_VALUE;
                    case 2 -> Variant.ofString("text");
                    default -> Variant.ofInt(1);
                })
                .toList();
        Path file = writeFile(schema, values.size(), (group, row) -> {
            Variant value = values.get(row);
            if (value == null) {
                return;
            }
            Group shredded = group.addGroup("shredded").append("metadata", metadata);
            Group unshredded = group.addGroup("unshredded").append("metadata", metadata);
            group.addGroup("valueless").append("metadata", metadata);
            // Variant null is written as a missing value
            if (row % 4 == 2) {
                shredded.append("typed_value", "text");
            }
            if (row % 4 == 3) {
                shredded.append("value", Binary.fromConstantByteArray(value.data().getBytes()));
            }
            if (row % 4 >= 2) {
                unshredded.append("value", Binary.fromConstantByteArray(value.data().getBytes()));
            }
        });
        assertThat(readColumn(file, "shredded", VARIANT)).containsExactlyElementsOf(values);
        assertThat(readColumn(file, "unshredded", VARIANT)).containsExactlyElementsOf(values);
        assertThat(readColumn(file, "valueless", VARIANT))
                .containsExactlyElementsOf(values.stream().map(value -> value == null ? null : Variant.NULL_VALUE).toList());

        ParquetDataSource dataSource = dataSource(file, ParquetReaderOptions.defaultOptions());
        int checkedPages = 0;
        try (ParquetReader reader = createParquetReader(dataSource, MetadataReader.readFooter(dataSource, Optional.empty()), ImmutableList.of(VARIANT, VARIANT), ImmutableList.of("unshredded", "valueless"))) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                // Smaller pages do not have all kinds of rows
                if (page.getPositionCount() < 8) {
                    continue;
                }
                VariantBlock unshredded = (VariantBlock) page.getBlock(0);
                assertThat(unshredded.getMetadata()).isInstanceOf(DictionaryBlock.class);
                assertThat(unshredded.getValues()).isInstanceOf(DictionaryBlock.class);
                // The two values in the file, Variant null, and null
                assertThat(unshredded.getValues().getUnderlyingValueBlock().getPositionCount()).isEqualTo(4);

                VariantBlock valueless = (VariantBlock) page.getBlock(1);
                assertThat(valueless.getMetadata()).isInstanceOf(RunLengthEncodedBlock.class);
                assertThat(valueless.getValues().getUnderlyingValueBlock().getPositionCount()).isEqualTo(2);
                checkedPages++;
            }
        }
        assertThat(checkedPages).isPositive();
    }

    private static VariantShreddingSchema objectSchema(Map<String, VariantShreddingSchema> fields)
    {
        return new ObjectSchema(
                fields.entrySet().stream()
                        .map(entry -> new ObjectSchema.Field(utf8Slice(entry.getKey()), entry.getValue()))
                        .sorted(Comparator.comparing(ObjectSchema.Field::name))
                        .toList(),
                true);
    }

    private Path writeFile(String columnName, VariantShreddingSchema schema, List<Variant> values)
            throws IOException
    {
        return writeFile(new MessageType("schema", toParquetType(columnName, OPTIONAL, schema, new Random(0))), shred(values, schema, true));
    }

    private Path writeFile(MessageType schema, VariantBlock block)
            throws IOException
    {
        Path file = directory.resolve("file.parquet");
        ShreddedVariantGroups.writeFile(file, schema, block);
        return file;
    }

    private Path writeFile(MessageType schema, int rowCount, ObjIntConsumer<Group> rowWriter)
            throws IOException
    {
        Path file = directory.resolve("file.parquet");
        ShreddedVariantGroups.writeFile(ExampleParquetWriter.builder(new LocalOutputFile(file)), schema, rowCount, rowWriter);
        return file;
    }

    private static List<Object> readColumn(Path file, String columnName, Type type)
            throws IOException
    {
        ParquetDataSource dataSource = dataSource(file, ParquetReaderOptions.defaultOptions());
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.empty());
        List<Object> values = new ArrayList<>();
        try (ParquetReader reader = createParquetReader(dataSource, metadata, ImmutableList.of(type), ImmutableList.of(columnName))) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                for (int position = 0; position < page.getPositionCount(); position++) {
                    values.add(type.getObjectValue(page.getBlock(0), position));
                }
            }
        }
        return values;
    }

    private static ParquetDataSource dataSource(Path file, ParquetReaderOptions options)
            throws IOException
    {
        return new TestingParquetDataSource(wrappedBuffer(Files.readAllBytes(file)), options);
    }
}
