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
import io.airlift.units.DataSize;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.ParquetVariantUtils.ShreddedColumn;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.predicate.TupleDomainParquetPredicate.GuardedDomain;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.parquet.writer.VariantShreddingMode;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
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
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.ObjIntConsumer;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.ShreddedVariantTesting.FIELD_NAMES;
import static io.trino.block.ShreddedVariantTesting.assertNotConvertedAndConvert;
import static io.trino.block.ShreddedVariantTesting.createVariantBlock;
import static io.trino.block.ShreddedVariantTesting.randomFileSchema;
import static io.trino.block.ShreddedVariantTesting.randomVariant;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.block.ShreddedVariantTesting.widenIntegers;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.ParquetTestUtils.createVariantGroup;
import static io.trino.parquet.ParquetTestUtils.getShreddedVariants;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.parquet.ParquetVariantUtils.findShreddedColumn;
import static io.trino.parquet.ParquetVariantUtils.parseValueField;
import static io.trino.parquet.ParquetVariantUtils.pruneVariantType;
import static io.trino.parquet.reader.ShreddedVariantGroups.toParquetType;
import static io.trino.parquet.reader.ShreddedVariantGroups.writeVariant;
import static io.trino.parquet.writer.ShreddedVariantSchemaConverter.shredVariantType;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.block.ColumnarArray.toColumnarArray;
import static io.trino.spi.block.ColumnarMap.toColumnarMap;
import static io.trino.spi.block.RowBlock.getRowFieldsFromBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.type.JsonType.JSON;
import static io.trino.type.VariantOperators.dereference;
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
        int prunedFiles = 0;
        for (int seed = 0; seed < 200; seed++) {
            try {
                skippedRows += assertReadRandomVariants(new Random(seed));
                // Reads the file that is written for the seed
                prunedFiles += assertReadPrunedVariants(new Random(seed)) ? 1 : 0;
            }
            catch (Throwable e) {
                throw new AssertionError("Failed for seed " + seed, e);
            }
        }
        assertThat(skippedRows).isPositive();
        assertThat(prunedFiles).isGreaterThan(50);
    }

    /// Returns the number of rows that the reader skipped because of the predicate.
    private int assertReadRandomVariants(Random random)
            throws IOException
    {
        VariantShreddingSchema schema = randomFileSchema(random, 3);
        // Values that stop matching the schema of the file leave the typed columns of the later pages empty
        VariantShreddingSchema laterSchema = random.nextInt(3) == 0 ? randomFileSchema(random, 3) : schema;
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

        MessageType messageType = createMessageType(name -> toParquetType(name, repetition, fileSchema, random));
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

        assertThat(readRows(dataSource, options, TupleDomain.all(), random, false, values, completeMetadata, page -> assertShredded(page, Optional.of(fileSchema))))
                .containsExactlyElementsOf(IntStream.range(0, rowCount).boxed().toList());

        // Skips the pages without any of the rows, and parts of the other pages
        int firstRow = random.nextInt(rowCount);
        int lastRow = random.nextInt(firstRow, rowCount);
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of(
                "id", Domain.create(ValueSet.ofRanges(Range.range(BIGINT, (long) firstRow, true, (long) lastRow, true)), false)));
        List<Integer> rows = readRows(dataSource, options, predicate, random, true, values, completeMetadata, page -> assertShredded(page, Optional.of(fileSchema)));
        assertThat(rows).containsAll(IntStream.rangeClosed(firstRow, lastRow).boxed().toList());
        return rowCount - rows.size();
    }

    /// Verifies that random paths have the same result for a variant that is only read for these paths and for the whole variant.
    /// Returns whether the file has columns that are not needed for the paths.
    private boolean assertReadPrunedVariants(Random random)
            throws IOException
    {
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(random.nextInt(1, 100))
                .build();
        ParquetDataSource dataSource = dataSource(directory.resolve("random.parquet"), options);
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.empty());
        GroupType variant = metadata.getFileMetaData().getSchema().getType("v").asGroupType();

        List<List<String>> paths = new ArrayList<>();
        for (int i = random.nextInt(1, 4); i > 0; i--) {
            paths.add(randomPath(random, variant));
        }
        GroupType pruned = pruneVariantType(variant, parseValueField(dataSource.getId(), variant).orElseThrow(), paths);

        List<List<Object>> expected = new ArrayList<>();
        List<List<Object>> actual = new ArrayList<>();
        MessageType fullSchema = new MessageType("schema", variant);
        MessageType prunedSchema = new MessageType("schema", pruned);
        readVariants(dataSource, metadata, options, fullSchema, block -> evaluatePaths(block, paths, expected));
        readVariants(dataSource, metadata, options, prunedSchema, block -> evaluatePaths(block, paths, actual));
        assertThat(actual).as("%s in %s", paths, variant).containsExactlyElementsOf(expected);
        return prunedSchema.getPaths().size() < fullSchema.getPaths().size();
    }

    /// Returns the names of nested objects, which are normally fields of the shredded type.
    private static List<String> randomPath(Random random, GroupType group)
    {
        List<String> path = new ArrayList<>();
        do {
            boolean isObject = group != null && group.containsField("typed_value") && !group.getType("typed_value").isPrimitive() && group.getType("typed_value").getLogicalTypeAnnotation() == null;
            if (isObject && random.nextInt(4) != 0) {
                GroupType object = group.getType("typed_value").asGroupType();
                group = object.getType(random.nextInt(object.getFieldCount())).asGroupType();
                path.add(group.getName());
            }
            else {
                group = null;
                path.add(FIELD_NAMES.get(random.nextInt(FIELD_NAMES.size())).toStringUtf8());
            }
        }
        while (random.nextBoolean());
        return path;
    }

    private static void readVariants(ParquetDataSource dataSource, ParquetMetadata metadata, ParquetReaderOptions options, MessageType requestedSchema, Consumer<VariantBlock> consumer)
            throws IOException
    {
        try (ParquetReader reader = createParquetReader(dataSource, metadata, requestedSchema, options, ImmutableList.of(VARIANT), ImmutableList.of("v"), ImmutableList.of())) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                consumer.accept((VariantBlock) page.getBlock(0));
            }
        }
    }

    /// Adds the result of every path for each row, which is a value or an error.
    private static void evaluatePaths(VariantBlock block, List<List<String>> paths, List<List<Object>> results)
    {
        for (int position = 0; position < block.getPositionCount(); position++) {
            List<Object> result = new ArrayList<>();
            for (List<String> path : paths) {
                result.add(evaluatePath(block, position, path));
            }
            results.add(result);
        }
    }

    private static Object evaluatePath(VariantBlock block, int position, List<String> path)
    {
        if (block.isNull(position)) {
            return null;
        }
        try {
            Variant value = dereference(block, position, utf8Slice(path.getFirst()));
            for (String fieldName : path.subList(1, path.size())) {
                if (value == null) {
                    return null;
                }
                value = dereference(value, utf8Slice(fieldName));
            }
            if (value == null) {
                return null;
            }
            return Optional.ofNullable(value.toObject());
        }
        catch (TrinoException e) {
            return e.getMessage();
        }
    }

    /// A field with the wrong type, or a field of an object that is not shredded, can match a predicate on the field, but it is not
    /// in the column of the field.
    @Test
    void testPredicateOnShreddedField()
            throws IOException
    {
        VariantShreddingSchema schema = objectSchema(ImmutableMap.of("a", objectSchema(ImmutableMap.of("b", new PrimitiveSchema(BIGINT, true)))));
        MessageType messageType = Types.buildMessage()
                .required(INT64).named("id")
                .addField(shredVariantType(createVariantGroup("v", OPTIONAL), schema))
                .named("schema");
        // The pages of the column have the values 0, 200, ..., 1800. The statistics of the column exclude the first match, and those of the pages the second one.
        for (long match : ImmutableList.of(5000, 1001)) {
            Variant matchingValue = Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofObject(ImmutableMap.of(utf8Slice("b"), Variant.ofLong(match)))));
            List<Variant> values = new ArrayList<>();
            for (int rowGroup = 0; rowGroup < 5; rowGroup++) {
                for (int row = 0; row < 100; row++) {
                    values.add(switch (row % 10) {
                        case 1 -> null;
                        case 2 -> Variant.ofObject(ImmutableMap.of());
                        case 3 -> Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofObject(ImmutableMap.of())));
                        default -> Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofObject(ImmutableMap.of(utf8Slice("b"), Variant.ofLong(row / 10 * 200L)))));
                    });
                }
            }
            int leafRow = 150;
            int middleRow = 250;
            int rootRow = 350;
            int typedRow = 450;
            values.set(leafRow, Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofObject(ImmutableMap.of(utf8Slice("b"), Variant.ofString(Long.toString(match)))))));
            values.set(middleRow, Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofString("not an object"))));
            values.set(rootRow, Variant.ofString("not an object"));
            values.set(typedRow, matchingValue);

            Slice trinoFile = writeParquetFile(
                    ParquetWriterOptions.builder()
                            .setMaxRowGroupRowCount(100)
                            .setMaxPageValueCount(10)
                            .setBatchSize(10)
                            .build(),
                    messageType,
                    ImmutableMap.of(ImmutableList.of("id"), BIGINT),
                    ImmutableList.of(new Page(createLongSequenceBlock(0, values.size()), shred(values, schema, true))));
            assertReadsMatchingRows(new TestingParquetDataSource(trinoFile, ParquetReaderOptions.defaultOptions()), match, values);

            // Trino always shreds the objects, but other writers do not have to
            values.set(middleRow, matchingValue);
            values.set(rootRow, matchingValue);
            VariantBlock shredded = shred(values, schema, true);
            Path file = directory.resolve("file.parquet");
            ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(new LocalOutputFile(file))
                    .withRowGroupRowCountLimit(100)
                    .withPageRowCountLimit(10)
                    .withMinRowCountForPageSizeCheck(1);
            ShreddedVariantGroups.writeFile(builder, messageType, values.size(), (group, row) -> {
                group.append("id", (long) row);
                if (row == middleRow || row == rootRow) {
                    Group variant = group.addGroup("v")
                            .append("metadata", Binary.fromConstantByteArray(matchingValue.metadata().toSlice().getBytes()));
                    if (row == rootRow) {
                        variant.append("value", Binary.fromConstantByteArray(matchingValue.data().getBytes()));
                    }
                    else {
                        variant.addGroup("typed_value")
                                .addGroup("a").append("value", Binary.fromConstantByteArray(matchingValue.getObjectField(utf8Slice("a")).orElseThrow().data().getBytes()));
                    }
                }
                else if (values.get(row) != null) {
                    writeVariant(group.addGroup("v"), shredded, row);
                }
            });
            assertReadsMatchingRows(dataSource(file, ParquetReaderOptions.defaultOptions()), match, values);
        }
    }

    private static void assertReadsMatchingRows(ParquetDataSource dataSource, long match, List<Variant> values)
            throws IOException
    {
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.empty());
        MessageType schema = metadata.getFileMetaData().getSchema();
        ShreddedColumn field = parseValueField(dataSource.getId(), schema.getType("v").asGroupType())
                .flatMap(value -> findShreddedColumn(value, ImmutableList.of("a", "b")))
                .orElseThrow();
        assertThat(field.type()).isEqualTo(BIGINT);
        assertThat(field.untypedValues()).hasSize(3);
        GuardedDomain domain = new GuardedDomain(field.column(), Domain.singleValue(BIGINT, match), field.untypedValues());

        Map<Integer, Variant> rows = new HashMap<>();
        try (ParquetReader reader = createParquetReader(dataSource, metadata, schema, ParquetReaderOptions.defaultOptions(), ImmutableList.of(BIGINT, VARIANT), ImmutableList.of("id", "v"), ImmutableList.of(domain))) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                for (int position = 0; position < page.getPositionCount(); position++) {
                    rows.put((int) BIGINT.getLong(page.getBlock(0), position), (Variant) VARIANT.getObjectValue(page.getBlock(1), position));
                }
            }
        }
        // The first row group has only typed values, and the last one has only one page with the match
        assertThat(rows.keySet()).isEqualTo(IntStream.concat(IntStream.range(100, 400), IntStream.range(450, 460)).boxed().collect(toImmutableSet()));
        rows.forEach((row, value) -> assertVariant(value, values.get(row), false));
    }

    @Test
    void testWriteRandomVariants()
    {
        Set<String> inferredColumns = new HashSet<>();
        for (int seed = 0; seed < 300; seed++) {
            try {
                assertWriteRandomVariants(new Random(seed), inferredColumns);
            }
            catch (Throwable e) {
                throw new AssertionError("Failed for seed " + seed, e);
            }
        }
        assertThat(inferredColumns).containsExactlyInAnyOrder("v", "r.v", "a.list.element", "m.key_value.value");
    }

    /// @param inferredColumns collects the paths of the variants that the writer decided to shred
    private static void assertWriteRandomVariants(Random random, Set<String> inferredColumns)
            throws IOException
    {
        VariantShreddingSchema schema = randomFileSchema(random, 3);
        VariantShreddingSchema otherSchema = randomFileSchema(random, 3);
        Repetition repetition = random.nextInt(3) == 0 ? REQUIRED : OPTIONAL;
        int rowCount = random.nextInt(1, 200);
        List<Variant> values = new ArrayList<>();
        for (int row = 0; row < rowCount; row++) {
            values.add(repetition == OPTIONAL && random.nextInt(8) == 0 ? null : randomVariant(random, random.nextInt(4) == 0 ? otherSchema : schema));
        }

        // Every page has the values in one of these forms
        List<VariantBlock> forms = ImmutableList.of(
                shred(values, schema, true),
                shred(values, schema, false),
                shred(values, otherSchema, true),
                createVariantBlock(values));
        List<Page> pages = new ArrayList<>();
        int startRow = 0;
        while (startRow < rowCount) {
            int endRow = random.nextInt(startRow, rowCount) + 1;
            pages.add(createPage(forms.get(random.nextInt(forms.size())), startRow, endRow, random.nextBoolean()));
            startRow = endRow;
        }

        VariantShreddingMode mode = VariantShreddingMode.values()[random.nextInt(VariantShreddingMode.values().length)];
        MessageType messageType = createMessageType(name -> createVariantGroup(name, repetition));
        if (mode == VariantShreddingMode.DISABLED) {
            // Without a mode the writer can still be given a schema
            messageType = createMessageType(name -> shredVariantType(createVariantGroup(name, repetition), schema));
        }
        ParquetWriterOptions writerOptions = ParquetWriterOptions.builder()
                .setVariantShreddingMode(mode)
                .setMaxRowGroupRowCount(random.nextInt(20, 200))
                .setMaxPageValueCount(random.nextInt(1, 100))
                .setBatchSize(random.nextInt(1, 100))
                .build();
        Slice file = writeParquetFile(writerOptions, messageType, ImmutableMap.of(ImmutableList.of("id"), BIGINT, ImmutableList.of("m", "key_value", "key"), VARCHAR), pages);

        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(random.nextInt(1, 100))
                .build();
        ParquetDataSource dataSource = new TestingParquetDataSource(file, options);
        Consumer<SourcePage> assertColumns = switch (mode) {
            case DISABLED -> page -> assertShredded(page, Optional.of(withAllValues(schema)));
            case PRESERVE -> {
                Optional<VariantShreddingSchema> firstSchema = pages.stream()
                        .map(page -> (VariantBlock) page.getBlock(1).getUnderlyingValueBlock())
                        .filter(VariantBlock::isShredded)
                        .findFirst()
                        .map(block -> withAllValues(block.getShreddingSchema()));
                yield page -> assertShredded(page, firstSchema);
            }
            case AUTO -> {
                inferredColumns.addAll(getShreddedVariants(MetadataReader.readFooter(dataSource, Optional.empty()).getFileMetaData().getSchema()));
                yield _ -> {};
            }
        };
        List<Integer> rows = readRows(dataSource, options, TupleDomain.all(), random, false, values, false, page -> {
            assertMetadataIsComplete(page, values);
            assertColumns.accept(page);
        });
        assertThat(rows).containsExactlyElementsOf(IntStream.range(0, rowCount).boxed().toList());
    }

    /// Creates a page with the columns of [#assertPage].
    private static Page createPage(VariantBlock values, int startRow, int endRow, boolean dictionary)
    {
        int pageRows = endRow - startRow;
        int nullPosition = values.getPositionCount();
        Block valuesAndNull = values.copyWithAppendedNull();
        BlockBuilder ids = BIGINT.createFixedSizeBlockBuilder(pageRows);
        BlockBuilder keys = VARCHAR.createBlockBuilder(null, pageRows);
        long[] rowIsValid = new long[wordsForBits(pageRows)];
        long[] arrayIsValid = new long[wordsForBits(pageRows)];
        int[] rowPositions = new int[pageRows];
        int[] offsets = new int[pageRows + 1];
        IntArrayList elements = new IntArrayList();
        for (int i = 0; i < pageRows; i++) {
            BIGINT.writeLong(ids, startRow + i);
            int rowPosition = rowPosition(startRow + i, values.getPositionCount());
            rowPositions[i] = rowPosition < 0 ? nullPosition : rowPosition;
            if (rowPosition >= 0) {
                Bitmap.set(rowIsValid, 0, i);
            }
            int[] elementPositions = elementPositions(startRow + i, values.getPositionCount());
            if (elementPositions != null) {
                Bitmap.set(arrayIsValid, 0, i);
                for (int position : elementPositions) {
                    elements.add(position);
                    VARCHAR.writeSlice(keys, utf8Slice("key" + position));
                }
            }
            offsets[i + 1] = elements.size();
        }
        Block variants = dictionary ?
                DictionaryBlock.create(pageRows, valuesAndNull, IntStream.range(startRow, endRow).toArray()) :
                values.getRegion(startRow, pageRows);
        Block elementBlock = DictionaryBlock.create(elements.size(), valuesAndNull, elements.toIntArray());
        return new Page(
                ids.build(),
                variants,
                RowBlock.fromNotNullSuppressedFieldBlocks(pageRows, Optional.of(rowIsValid), new Block[] {DictionaryBlock.create(pageRows, valuesAndNull, rowPositions)}),
                ArrayBlock.fromElementBlock(pageRows, Optional.of(arrayIsValid), offsets, elementBlock),
                MapBlock.fromKeyValueBlock(Optional.of(arrayIsValid), offsets, keys.build(), elementBlock, (MapType) TYPES.get(4)));
    }

    /// The specification requires every field name in the metadata, although the Trino reader does not need them.
    private static void assertMetadataIsComplete(SourcePage page, List<Variant> values)
    {
        VariantBlock block = (VariantBlock) page.getBlock(1);
        Block metadata = block.isShredded() ? block.getShreddedMetadata() : block.getMetadata();
        for (int position = 0; position < block.getPositionCount(); position++) {
            Variant value = values.get((int) BIGINT.getLong(page.getBlock(0), position));
            if (value != null) {
                assertThat(fieldNames(Metadata.from(VARBINARY.getSlice(metadata, position)))).containsAll(fieldNames(value.metadata()));
            }
        }
    }

    private static List<Slice> fieldNames(Metadata metadata)
    {
        return IntStream.range(0, metadata.dictionarySize()).mapToObj(metadata::get).toList();
    }

    private static VariantShreddingSchema withAllValues(VariantShreddingSchema schema)
    {
        return switch (schema) {
            case UntypedSchema _ -> schema;
            case PrimitiveSchema(Type type, _) -> new PrimitiveSchema(type, true);
            case ObjectSchema objectSchema -> new ObjectSchema(
                    objectSchema.fields().stream()
                            .map(field -> new ObjectSchema.Field(field.name(), withAllValues(field.schema())))
                            .toList(),
                    true);
            case ArraySchema(VariantShreddingSchema elementSchema, _) -> new ArraySchema(withAllValues(elementSchema), true);
        };
    }

    /// Creates the schema for the columns of [#TYPES].
    private static MessageType createMessageType(Function<String, org.apache.parquet.schema.Type> variantType)
    {
        return Types.buildMessage()
                .required(INT64).named("id")
                .addField(variantType.apply("v"))
                .optionalGroup()
                .addField(variantType.apply("v"))
                .named("r")
                .optionalGroup().as(listType())
                .repeatedGroup()
                .addField(variantType.apply("element"))
                .named("list")
                .named("a")
                .optionalGroup().as(mapType())
                .repeatedGroup()
                .required(BINARY).as(stringType()).named("key")
                .addField(variantType.apply("value"))
                .named("key_value")
                .named("m")
                .named("schema");
    }

    /// Reads and checks the rows, and returns their numbers.
    private static List<Integer> readRows(
            ParquetDataSource dataSource,
            ParquetReaderOptions options,
            TupleDomain<String> predicate,
            Random random,
            boolean skipRows,
            List<Variant> values,
            boolean sameBytes,
            Consumer<SourcePage> assertColumns)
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
                assertPage(page, values, sameBytes);
                assertColumns.accept(page);
            }
        }
        return rows;
    }

    private static void assertPage(SourcePage page, List<Variant> values, boolean sameBytes)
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
    }

    /// Verifies the columns of [#TYPES] that hold variants, after the variants are read.
    private static void assertShredded(SourcePage page, Optional<VariantShreddingSchema> fileSchema)
    {
        List<Block> columns = ImmutableList.of(
                page.getBlock(1),
                getRowFieldsFromBlock(page.getBlock(2)).getFirst(),
                toColumnarArray(page.getBlock(3)).getElementsBlock(),
                toColumnarMap(page.getBlock(4)).getValuesBlock());
        for (Block column : columns) {
            VariantBlock block = (VariantBlock) column.getUnderlyingValueBlock();
            assertThat(block.isShredded()).isEqualTo(fileSchema.isPresent());
            if (fileSchema.isPresent()) {
                assertThat(block.getShreddingSchema()).isEqualTo(fileSchema.get());
                assertNotConvertedAndConvert(block);
            }
        }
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
        // Variant equality ignores differences such as the scale of decimals, and NaN is not equal to itself
        assertThat(widenIntegers(((Variant) actual).toObject())).isEqualTo(widenIntegers(expected.toObject()));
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
