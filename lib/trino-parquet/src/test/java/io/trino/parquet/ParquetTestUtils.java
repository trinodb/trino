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
package io.trino.parquet;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.parquet.crypto.FileDecryptionContext;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.FileMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.predicate.TupleDomainParquetPredicate;
import io.trino.parquet.predicate.TupleDomainParquetPredicate.GuardedDomain;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.reader.RowGroupInfo;
import io.trino.parquet.writer.ParquetSchemaConverter;
import io.trino.parquet.writer.ParquetWriter;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.variant.Header;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.RowGroup;
import org.apache.parquet.format.Util;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type.Repetition;
import org.apache.parquet.schema.Types;
import org.joda.time.DateTimeZone;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetTypeUtils.constructField;
import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
import static io.trino.parquet.ParquetTypeUtils.getDescriptors;
import static io.trino.parquet.ParquetTypeUtils.getParquetEncoding;
import static io.trino.parquet.ParquetTypeUtils.lookupColumnByName;
import static io.trino.parquet.predicate.PredicateUtils.buildPredicate;
import static io.trino.parquet.predicate.PredicateUtils.getFilteredRowGroups;
import static io.trino.spi.block.ArrayBlock.fromElementBlock;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.block.MapBlock.fromKeyValueBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static java.util.Locale.ENGLISH;
import static org.apache.parquet.schema.LogicalTypeAnnotation.variantType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.joda.time.DateTimeZone.UTC;

public class ParquetTestUtils
{
    private static final Random RANDOM = new Random(42);
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();

    private ParquetTestUtils() {}

    public static Optional<BloomFilter> readBloomFilter(ParquetDataSource source, ColumnChunkMetadata column, Optional<FileDecryptionContext> decryptionContext)
    {
        if (!BloomFilterReader.hasBloomFilter(column)) {
            return Optional.empty();
        }
        BloomFilterReader reader = new BloomFilterReader(source, decryptionContext, Optional.empty(), newSimpleAggregatedMemoryContext(), ParquetReaderOptions.defaultOptions());
        ImmutableList.Builder<Optional<BloomFilter>> results = ImmutableList.builder();
        reader.readBloomFilters(ImmutableList.of(column), chunk -> chunk, (_, filter) -> results.add(filter));
        return getOnlyElement(results.build());
    }

    public static Slice rewriteFooter(Slice originalFile, Consumer<ColumnMetaData> columnMutator)
            throws IOException
    {
        int originalFooterLength = originalFile.getInt(originalFile.length() - 8);
        int footerStart = originalFile.length() - 8 - originalFooterLength;
        FileMetaData fileMetaData = Util.readFileMetaData(originalFile.slice(footerStart, originalFooterLength).getInput());
        for (RowGroup rowGroup : fileMetaData.getRow_groups()) {
            for (ColumnChunk column : rowGroup.getColumns()) {
                if (column.getMeta_data() != null) {
                    columnMutator.accept(column.getMeta_data());
                }
            }
        }
        DynamicSliceOutput rewritten = new DynamicSliceOutput(originalFile.length());
        rewritten.writeBytes(originalFile.slice(0, footerStart));
        int newFooterStart = rewritten.size();
        Util.writeFileMetaData(fileMetaData, rewritten);
        rewritten.writeInt(rewritten.size() - newFooterStart);
        rewritten.writeBytes(originalFile.slice(originalFile.length() - 4, 4));
        return rewritten.slice();
    }

    public static Slice writeParquetFile(ParquetWriterOptions writerOptions, List<Type> types, List<String> columnNames, List<Page> inputPages)
            throws IOException
    {
        checkArgument(types.size() == columnNames.size());
        ParquetSchemaConverter schemaConverter = new ParquetSchemaConverter(types, columnNames, false, false);
        return writeParquetFile(writerOptions, schemaConverter.getMessageType(), schemaConverter.getPrimitiveTypes(), inputPages);
    }

    /**
     * Writes the pages with an explicit Parquet schema, for types that {@link ParquetSchemaConverter} does not map, like VARIANT.
     * {@code primitiveTypes} maps the path of each primitive column to its Trino type, except for VARIANT leaves.
     */
    public static Slice writeParquetFile(ParquetWriterOptions writerOptions, MessageType messageType, Map<List<String>, Type> primitiveTypes, List<Page> inputPages)
            throws IOException
    {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        try (ParquetWriter writer = createParquetWriter(outputStream, writerOptions, messageType, primitiveTypes, CompressionCodec.SNAPPY)) {
            for (Page inputPage : inputPages) {
                checkArgument(messageType.getFieldCount() == inputPage.getChannelCount());
                writer.write(inputPage);
            }
        }
        return Slices.wrappedBuffer(outputStream.toByteArray());
    }

    /// Returns the type of a variant column that is not shredded.
    public static GroupType createVariantGroup(String name, Repetition repetition)
    {
        return Types.buildGroup(repetition).as(variantType(Header.VERSION))
                .required(BINARY).named("metadata")
                .required(BINARY).named("value")
                .named(name);
    }

    /// Returns the paths of the shredded variants.
    public static Set<String> getShreddedVariants(MessageType schema)
    {
        return schema.getPaths().stream()
                .map(path -> String.join(".", path))
                .filter(path -> path.contains(".typed_value"))
                .map(path -> path.substring(0, path.indexOf(".typed_value")))
                .collect(toImmutableSet());
    }

    public static ParquetWriter createParquetWriter(OutputStream outputStream, ParquetWriterOptions writerOptions, List<Type> types, List<String> columnNames, CompressionCodec compression)
    {
        checkArgument(types.size() == columnNames.size());
        ParquetSchemaConverter schemaConverter = new ParquetSchemaConverter(types, columnNames, false, false);
        return createParquetWriter(outputStream, writerOptions, schemaConverter.getMessageType(), schemaConverter.getPrimitiveTypes(), compression);
    }

    public static ParquetWriter createParquetWriter(OutputStream outputStream, ParquetWriterOptions writerOptions, MessageType messageType, Map<List<String>, Type> primitiveTypes, CompressionCodec compression)
    {
        return new ParquetWriter(
                outputStream,
                messageType,
                primitiveTypes,
                writerOptions,
                compression,
                "test-version",
                Optional.of(DateTimeZone.getDefault()),
                Optional.empty());
    }

    public static ParquetReader createParquetReader(
            ParquetDataSource input,
            ParquetMetadata parquetMetadata,
            List<Type> types,
            List<String> columnNames)
            throws IOException
    {
        return createParquetReader(input, parquetMetadata, ParquetReaderOptions.defaultOptions(), newSimpleAggregatedMemoryContext(), types, columnNames, TupleDomain.all());
    }

    public static ParquetReader createParquetReader(
            ParquetDataSource input,
            ParquetMetadata parquetMetadata,
            MessageType requestedSchema,
            ParquetReaderOptions options,
            List<Type> types,
            List<String> columnNames,
            List<GuardedDomain> guardedDomains)
            throws IOException
    {
        return createParquetReader(input, parquetMetadata, requestedSchema, options, newSimpleAggregatedMemoryContext(), types, columnNames, TupleDomain.all(), guardedDomains, false, UTC, RuntimeException::new);
    }

    public static ParquetReader createParquetReader(
            ParquetDataSource input,
            ParquetMetadata parquetMetadata,
            AggregatedMemoryContext memoryContext,
            List<Type> types,
            List<String> columnNames)
            throws IOException
    {
        return createParquetReader(input, parquetMetadata, ParquetReaderOptions.defaultOptions(), memoryContext, types, columnNames, TupleDomain.all());
    }

    public static ParquetReader createParquetReader(
            ParquetDataSource input,
            ParquetMetadata parquetMetadata,
            ParquetReaderOptions options,
            AggregatedMemoryContext memoryContext,
            List<Type> types,
            List<String> columnNames,
            TupleDomain<String> predicate)
            throws IOException
    {
        return createParquetReader(input, parquetMetadata, options, memoryContext, types, columnNames, predicate, false);
    }

    public static ParquetReader createParquetReader(
            ParquetDataSource input,
            ParquetMetadata parquetMetadata,
            ParquetReaderOptions options,
            AggregatedMemoryContext memoryContext,
            List<Type> types,
            List<String> columnNames,
            TupleDomain<String> predicate,
            boolean forceSelectedPositionsPushdown)
            throws IOException
    {
        return createParquetReader(input, parquetMetadata, options, memoryContext, types, columnNames, predicate, forceSelectedPositionsPushdown, UTC);
    }

    public static ParquetReader createParquetReader(
            ParquetDataSource input,
            ParquetMetadata parquetMetadata,
            ParquetReaderOptions options,
            AggregatedMemoryContext memoryContext,
            List<Type> types,
            List<String> columnNames,
            TupleDomain<String> predicate,
            boolean forceSelectedPositionsPushdown,
            DateTimeZone timeZone)
            throws IOException
    {
        return createParquetReader(input, parquetMetadata, options, memoryContext, types, columnNames, predicate, forceSelectedPositionsPushdown, timeZone, exception -> {
            throwIfUnchecked(exception);
            return new RuntimeException(exception);
        });
    }

    public static ParquetReader createParquetReader(
            ParquetDataSource input,
            ParquetMetadata parquetMetadata,
            ParquetReaderOptions options,
            AggregatedMemoryContext memoryContext,
            List<Type> types,
            List<String> columnNames,
            TupleDomain<String> predicate,
            boolean forceSelectedPositionsPushdown,
            DateTimeZone timeZone,
            Function<Exception, RuntimeException> exceptionTransform)
            throws IOException
    {
        return createParquetReader(input, parquetMetadata, parquetMetadata.getFileMetaData().getSchema(), options, memoryContext, types, columnNames, predicate, ImmutableList.of(), forceSelectedPositionsPushdown, timeZone, exceptionTransform);
    }

    public static ParquetReader createParquetReader(
            ParquetDataSource input,
            ParquetMetadata parquetMetadata,
            MessageType requestedSchema,
            ParquetReaderOptions options,
            AggregatedMemoryContext memoryContext,
            List<Type> types,
            List<String> columnNames,
            TupleDomain<String> predicate,
            List<GuardedDomain> guardedDomains,
            boolean forceSelectedPositionsPushdown,
            DateTimeZone timeZone,
            Function<Exception, RuntimeException> exceptionTransform)
            throws IOException
    {
        FileMetadata fileMetaData = parquetMetadata.getFileMetaData();
        MessageType fileSchema = fileMetaData.getSchema();
        MessageColumnIO messageColumnIO = getColumnIO(fileSchema, requestedSchema);
        ImmutableList.Builder<Column> columnFields = ImmutableList.builder();
        for (int i = 0; i < types.size(); i++) {
            columnFields.add(new Column(
                    messageColumnIO.getName(),
                    constructField(
                            input.getId(),
                            types.get(i),
                            lookupColumnByName(messageColumnIO, columnNames.get(i)))
                            .orElseThrow()));
        }
        Map<List<String>, ColumnDescriptor> descriptorsByPath = getDescriptors(fileSchema, requestedSchema);
        TupleDomain<ColumnDescriptor> parquetTupleDomain = predicate.transformKeys(
                columnName -> descriptorsByPath.get(ImmutableList.of(columnName.toLowerCase(ENGLISH))));
        TupleDomainParquetPredicate parquetPredicate = buildPredicate(requestedSchema, parquetTupleDomain, guardedDomains, descriptorsByPath, timeZone);
        List<RowGroupInfo> rowGroups = getFilteredRowGroups(
                0,
                input.getEstimatedSize(),
                input,
                parquetMetadata,
                ImmutableList.of(parquetTupleDomain),
                ImmutableList.of(parquetPredicate),
                descriptorsByPath,
                timeZone,
                1000,
                options,
                memoryContext);
        return new ParquetReader(
                Optional.ofNullable(fileMetaData.getCreatedBy()),
                columnFields.build(),
                false,
                rowGroups,
                input,
                timeZone,
                memoryContext,
                options,
                exceptionTransform,
                ImmutableList.of(parquetPredicate),
                Optional.empty(),
                Optional.empty(),
                forceSelectedPositionsPushdown);
    }

    public static List<Page> generateInputPages(List<Type> types, int positionsPerPage, int pageCount)
    {
        ImmutableList.Builder<Page> pagesBuilder = ImmutableList.builder();
        for (int i = 0; i < pageCount; i++) {
            List<Block> blocks = types.stream()
                    .map(type -> generateBlock(type, positionsPerPage))
                    .collect(toImmutableList());
            pagesBuilder.add(new Page(blocks.toArray(Block[]::new)));
        }
        return pagesBuilder.build();
    }

    public static List<Page> generateInputPages(List<Type> types, int positionsPerPage, List<?> data)
    {
        ImmutableList.Builder<Page> pagesBuilder = ImmutableList.builder();
        for (int i = 0; i < data.size(); i += positionsPerPage) {
            int index = i;
            List<Block> blocks = types.stream()
                    .map(type -> generateBlock(type, data.subList(index, index + positionsPerPage)))
                    .collect(toImmutableList());
            pagesBuilder.add(new Page(blocks.toArray(Block[]::new)));
        }
        return pagesBuilder.build();
    }

    public static List<Integer> generateGroupSizes(int positionsCount)
    {
        int maxGroupSize = 17;
        int offset = 0;
        ImmutableList.Builder<Integer> groupsBuilder = ImmutableList.builder();
        while (offset < positionsCount) {
            int remaining = positionsCount - offset;
            int groupSize = Math.min(RANDOM.nextInt(maxGroupSize) + 1, remaining);
            groupsBuilder.add(groupSize);
            offset += groupSize;
        }
        return groupsBuilder.build();
    }

    public static RowBlock createRowBlock(Optional<long[]> rowIsValid, int positionCount)
    {
        // TODO test with nested null fields and without nulls
        Block[] fieldBlocks = new Block[4];
        // no nulls block
        fieldBlocks[0] = new LongArrayBlock(positionCount, rowIsValid, new long[positionCount]);
        // no nulls with mayHaveNull block
        fieldBlocks[1] = new LongArrayBlock(positionCount, rowIsValid.or(() -> Optional.of(allValid(positionCount))), new long[positionCount]);
        // all nulls block
        fieldBlocks[2] = new LongArrayBlock(positionCount, Optional.of(new long[wordsForBits(positionCount)]), new long[positionCount]);
        // random nulls block
        long[] valueIsValid = rowIsValid.map(long[]::clone).orElseGet(() -> allValid(positionCount));
        for (int i = 0; i < positionCount; i++) {
            if (RANDOM.nextBoolean()) {
                clear(valueIsValid, 0, i);
            }
        }
        fieldBlocks[3] = new LongArrayBlock(positionCount, Optional.of(valueIsValid), new long[positionCount]);

        return RowBlock.fromNotNullSuppressedFieldBlocks(positionCount, rowIsValid, fieldBlocks);
    }

    public static Block createArrayBlock(Optional<long[]> valueIsValid, int positionCount)
    {
        int[] arrayOffset = generateOffsets(valueIsValid, positionCount);
        return fromElementBlock(positionCount, valueIsValid, arrayOffset, createLongsBlockWithRandomNulls(arrayOffset[positionCount]));
    }

    public static Block createMapBlock(Optional<long[]> mapIsValid, int positionCount)
    {
        int[] offsets = generateOffsets(mapIsValid, positionCount);
        int entriesCount = offsets[positionCount];
        Block keyBlock = new LongArrayBlock(entriesCount, Optional.empty(), new long[entriesCount]);
        Block valueBlock = createLongsBlockWithRandomNulls(entriesCount);
        return fromKeyValueBlock(mapIsValid, offsets, keyBlock, valueBlock, new MapType(BIGINT, BIGINT, TYPE_OPERATORS));
    }

    public static int[] generateOffsets(Optional<long[]> valueIsValid, int positionCount)
    {
        int maxCardinality = 7; // array length or map size at the current position
        int[] offsets = new int[positionCount + 1];
        for (int position = 0; position < positionCount; position++) {
            if (valueIsValid.isPresent() && !isSet(valueIsValid.get(), 0, position)) {
                offsets[position + 1] = offsets[position];
            }
            else {
                offsets[position + 1] = offsets[position] + RANDOM.nextInt(maxCardinality);
            }
        }
        return offsets;
    }

    private static Block createLongsBlockWithRandomNulls(int positionCount)
    {
        long[] valueIsValid = new long[wordsForBits(positionCount)];
        for (int i = 0; i < positionCount; i++) {
            if (!RANDOM.nextBoolean()) {
                set(valueIsValid, 0, i);
            }
        }
        return new LongArrayBlock(positionCount, Optional.of(valueIsValid), new long[positionCount]);
    }

    private static long[] allValid(int positionCount)
    {
        long[] valueIsValid = allocateWords(positionCount, true);
        return valueIsValid;
    }

    private static Block generateBlock(Type type, int positions)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, positions);
        for (int i = 0; i < positions; i++) {
            writeNativeValue(type, blockBuilder, (long) i);
        }
        return blockBuilder.build();
    }

    private static <T> Block generateBlock(Type type, List<T> data)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, data.size());
        for (T value : data) {
            writeNativeValue(type, blockBuilder, value);
        }
        return blockBuilder.build();
    }

    public static DictionaryPage toTrinoDictionaryPage(org.apache.parquet.column.page.DictionaryPage dictionary)
    {
        try {
            return new DictionaryPage(
                    Slices.wrappedBuffer(dictionary.getBytes().toByteArray()),
                    dictionary.getDictionarySize(),
                    getParquetEncoding(dictionary.getEncoding()));
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
