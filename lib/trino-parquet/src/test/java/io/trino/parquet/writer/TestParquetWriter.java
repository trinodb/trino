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
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.compress.v3.Compressor;
import io.airlift.compress.v3.lz4.Lz4Compressor;
import io.airlift.compress.v3.lz4.Lz4Decompressor;
import io.airlift.compress.v3.snappy.SnappyCompressor;
import io.airlift.compress.v3.zstd.ZstdCompressor;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.parquet.BloomFilterStore;
import io.trino.parquet.DataPage;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.ParquetWriteValidation.ParquetWriteValidationBuilder;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.FileMetadata;
import io.trino.parquet.metadata.IndexReference;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.predicate.PredicateUtils;
import io.trino.parquet.predicate.TupleDomainParquetPredicate;
import io.trino.parquet.reader.ChunkedInputStream;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.reader.PageReader;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.reader.RowGroupInfo;
import io.trino.parquet.reader.TestingParquetDataSource;
import io.trino.parquet.reader.TrinoColumnIndexStore;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariantBlockBuilder;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import org.apache.parquet.VersionParser;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.format.LogicalTypes;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.PageLocation;
import org.apache.parquet.format.PageType;
import org.apache.parquet.format.RowGroup;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.assertj.core.data.Percentage;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import java.util.zip.GZIPOutputStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.BloomFilterStore.hasBloomFilter;
import static io.trino.parquet.ParquetCompressionUtils.decompress;
import static io.trino.parquet.ParquetTestUtils.createArrayBlock;
import static io.trino.parquet.ParquetTestUtils.createMapBlock;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.ParquetTestUtils.createParquetWriter;
import static io.trino.parquet.ParquetTestUtils.createRowBlock;
import static io.trino.parquet.ParquetTestUtils.createVariantGroup;
import static io.trino.parquet.ParquetTestUtils.generateInputPages;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.parquet.ParquetTypeUtils.getDescriptors;
import static io.trino.parquet.metadata.HiddenColumnChunkMetadata.isHiddenColumn;
import static io.trino.parquet.writer.ShreddedVariantSchemaConverter.findShreddingSchema;
import static io.trino.parquet.writer.ShreddedVariantSchemaConverter.shredVariantType;
import static io.trino.parquet.writer.VariantSchemaInferrer.MAX_SAMPLE_ROWS;
import static io.trino.parquet.writer.VariantSchemaSelector.MAX_SAMPLE_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Header.metadataHeader;
import static io.trino.spi.variant.VariantEncoder.encodeObject;
import static io.trino.spi.variant.VariantEncoder.encodedObjectSize;
import static io.trino.type.JsonType.JSON;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.Math.toIntExact;
import static java.util.Collections.nCopies;
import static java.util.Collections.singletonList;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.toList;
import static org.apache.parquet.filter2.predicate.FilterApi.eq;
import static org.apache.parquet.filter2.predicate.FilterApi.longColumn;
import static org.apache.parquet.internal.filter2.columnindex.ColumnIndexFilter.calculateRowRanges;
import static org.apache.parquet.schema.LogicalTypeAnnotation.listType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.mapType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.stringType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.variantType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestParquetWriter
{
    private static final MessageType VARIANT_SCHEMA = Types.buildMessage()
            .optionalGroup().as(variantType(Header.VERSION))
            .required(BINARY).named("metadata")
            .required(BINARY).named("value")
            .named("v")
            .named("trino_schema");
    private static final RowType VARIANT_ROW_TYPE = rowType(field("v", VARIANT), field("i", INTEGER));

    @Test
    public void testPageIndexes()
            throws IOException
    {
        List<Type> types = ImmutableList.of(BIGINT);
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().setMaxPageValueCount(100).setBatchSize(50).build(),
                        types,
                        ImmutableList.of("id"),
                        generateInputPages(types, 100, LongStream.range(0, 300).boxed().toList())),
                ParquetReaderOptions.defaultOptions());
        BlockMetadata block = getOnlyElement(MetadataReader.readFooter(dataSource, Optional.empty()).getBlocks());
        ColumnChunkMetadata column = getOnlyElement(block.columns());
        Set<ColumnPath> paths = ImmutableSet.of(column.getPath());
        TrinoColumnIndexStore indexes = new TrinoColumnIndexStore(dataSource, block, paths, paths, Optional.empty(), Optional.empty());
        OffsetIndex offsets = indexes.getOffsetIndex(column.getPath());
        assertThat(offsets.getPageCount()).isEqualTo(3);
        long offset = column.getFirstDataPageOffset();
        for (int page = 0; page < offsets.getPageCount(); page++) {
            assertThat(offsets.getOffset(page)).isEqualTo(offset);
            assertThat(offsets.getFirstRowIndex(page)).isEqualTo(page * 100L);
            offset += offsets.getCompressedPageSize(page);
        }
        assertThat(offset).isEqualTo(column.getStartingPos() + column.getTotalSize());
        var range = getOnlyElement(calculateRowRanges(FilterCompat.get(eq(longColumn("id"), 125L)), indexes, paths, block.rowCount()).getRanges());
        assertThat(range.from).isEqualTo(100);
        assertThat(range.to).isEqualTo(199);
    }

    @Test
    public void testPageIndexesDisabled()
            throws IOException
    {
        List<Type> types = ImmutableList.of(BIGINT);
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().setPageIndexEnabled(false).build(),
                        types,
                        ImmutableList.of("id"),
                        generateInputPages(types, 100, 1)),
                ParquetReaderOptions.defaultOptions());
        BlockMetadata block = getOnlyElement(MetadataReader.readFooter(dataSource, Optional.empty()).getBlocks());
        ColumnChunkMetadata column = getOnlyElement(block.columns());
        assertThat(column.getColumnIndexReference()).isNull();
        assertThat(column.getOffsetIndexReference()).isNull();
    }

    @Test
    public void testRepeatedColumnOffsetIndex()
            throws IOException
    {
        ArrayType arrayType = new ArrayType(BIGINT);
        Page page = new Page(ArrayBlock.fromElementBlock(
                100,
                Optional.empty(),
                IntStream.rangeClosed(0, 100).map(row -> row * 2).toArray(),
                new LongArrayBlock(200, Optional.empty(), new long[200])));
        Page nulls = new Page(RunLengthEncodedBlock.create(arrayType, null, 100));
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().setMaxPageValueCount(100).setBatchSize(100).build(),
                        ImmutableList.of(arrayType),
                        ImmutableList.of("items"),
                        ImmutableList.of(page, nulls, page)),
                ParquetReaderOptions.defaultOptions());
        BlockMetadata block = getOnlyElement(MetadataReader.readFooter(dataSource, Optional.empty()).getBlocks());
        ColumnPath path = getOnlyElement(block.columns()).getPath();
        TrinoColumnIndexStore indexes = new TrinoColumnIndexStore(dataSource, block, ImmutableSet.of(path), ImmutableSet.of(path), Optional.empty(), Optional.empty());
        OffsetIndex offsets = indexes.getOffsetIndex(path);
        assertThat(offsets.getPageCount()).isEqualTo(3);
        assertThat(offsets.getFirstRowIndex(1)).isEqualTo(100);
        assertThat(offsets.getFirstRowIndex(2)).isEqualTo(200);
        assertThat(indexes.getColumnIndex(path).getNullPages()).containsExactly(false, true, false);
    }

    @Test
    public void testMapColumnOffsetIndex()
            throws IOException
    {
        MapType mapType = new MapType(BIGINT, BIGINT, new TypeOperators());
        Block entries = new LongArrayBlock(200, Optional.empty(), LongStream.range(0, 200).toArray());
        Page page = new Page(mapType.createBlockFromKeyValue(
                Optional.empty(),
                IntStream.rangeClosed(0, 100).map(row -> row * 2).toArray(),
                entries,
                entries));
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().setMaxPageValueCount(100).setBatchSize(100).build(),
                        ImmutableList.of(mapType),
                        ImmutableList.of("entries"),
                        ImmutableList.of(page, page, page)),
                ParquetReaderOptions.defaultOptions());
        BlockMetadata block = getOnlyElement(MetadataReader.readFooter(dataSource, Optional.empty()).getBlocks());
        Set<ColumnPath> paths = block.columns().stream()
                .map(ColumnChunkMetadata::getPath)
                .collect(toImmutableSet());
        TrinoColumnIndexStore indexes = new TrinoColumnIndexStore(dataSource, block, paths, paths, Optional.empty(), Optional.empty());
        assertThat(paths).hasSize(2);
        for (ColumnPath path : paths) {
            OffsetIndex offsets = indexes.getOffsetIndex(path);
            assertThat(offsets.getPageCount()).isEqualTo(3);
            assertThat(offsets.getFirstRowIndex(1)).isEqualTo(100);
            assertThat(offsets.getFirstRowIndex(2)).isEqualTo(200);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testValidateOffsetIndex(boolean repeated)
            throws IOException
    {
        Block values = new LongArrayBlock(200, Optional.empty(), LongStream.range(0, 200).toArray());
        List<Type> types = ImmutableList.of(repeated ? new ArrayType(BIGINT) : BIGINT);
        List<String> names = ImmutableList.of("items");
        if (repeated) {
            values = ArrayBlock.fromElementBlock(100, Optional.empty(), IntStream.rangeClosed(0, 100).map(row -> row * 2).toArray(), values);
        }
        ParquetSchemaConverter schema = new ParquetSchemaConverter(types, names, false, false);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ParquetWriter writer = new ParquetWriter(
                output,
                schema.getMessageType(),
                schema.getPrimitiveTypes(),
                ParquetWriterOptions.builder().setMaxPageValueCount(100).setBatchSize(100).build(),
                CompressionCodec.SNAPPY,
                "test-version",
                Optional.of(DateTimeZone.UTC),
                Optional.of(new ParquetWriteValidationBuilder(types, names)));
        try (writer) {
            writer.write(new Page(values));
            writer.write(new Page(values));
        }
        Slice file = Slices.wrappedBuffer(output.toByteArray());
        TestingParquetDataSource source = new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions());
        writer.validate(source);
        BlockMetadata block = getOnlyElement(MetadataReader.readFooter(source, Optional.empty()).getBlocks());
        IndexReference reference = getOnlyElement(block.columns()).getOffsetIndexReference();
        Slice indexBytes = file.slice(toIntExact(reference.getOffset()), reference.getLength());
        org.apache.parquet.format.OffsetIndex index = Util.readOffsetIndex(indexBytes.getInput());
        PageLocation page = index.getPage_locations().get(1);
        for (PageLocation invalid : ImmutableList.of(
                page.deepCopy().setOffset(page.getOffset() + 1),
                page.deepCopy().setCompressed_page_size(page.getCompressed_page_size() + 1),
                page.deepCopy().setFirst_row_index(page.getFirst_row_index() + 1))) {
            index.getPage_locations().set(1, invalid);
            Util.writeOffsetIndex(index, indexBytes.getOutput());
            assertThatThrownBy(() -> writer.validate(source))
                    .isInstanceOf(ParquetCorruptionException.class)
                    .hasMessageContaining("Invalid offset index for column")
                    .hasMessageContaining("at page 1");
        }
    }

    /// The reader keeps the case of names in a struct that looks like a shredded variant
    @Test
    public void testValidateStructLikeVariant()
            throws IOException
    {
        List<Type> types = ImmutableList.of(rowType(field("metadata", VARBINARY), field("typed_value", rowType(field("ItemId", BIGINT)))));
        List<String> names = ImmutableList.of("Item");
        ParquetSchemaConverter schema = new ParquetSchemaConverter(types, names, false, false);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ParquetWriter writer = new ParquetWriter(
                output,
                schema.getMessageType(),
                schema.getPrimitiveTypes(),
                ParquetWriterOptions.builder().build(),
                CompressionCodec.SNAPPY,
                "test-version",
                Optional.of(DateTimeZone.UTC),
                Optional.of(new ParquetWriteValidationBuilder(types, names)));
        try (writer) {
            writer.write(new Page(types.getFirst().createNullBlock()));
        }
        writer.validate(new TestingParquetDataSource(Slices.wrappedBuffer(output.toByteArray()), ParquetReaderOptions.defaultOptions()));
    }

    @Test
    public void testValidateOffsetIndexBatchesReads()
            throws IOException
    {
        int columnCount = 20;
        List<Type> types = Collections.nCopies(columnCount, BIGINT);
        List<String> names = IntStream.range(0, columnCount)
                .mapToObj(i -> "col_" + i)
                .toList();
        ParquetSchemaConverter schema = new ParquetSchemaConverter(types, names, false, false);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ParquetWriter writer = new ParquetWriter(
                output,
                schema.getMessageType(),
                schema.getPrimitiveTypes(),
                ParquetWriterOptions.builder()
                        .setMaxPageValueCount(100)
                        .setBatchSize(50)
                        .setMaxRowGroupRowCount(200)
                        .build(),
                CompressionCodec.SNAPPY,
                "test-version",
                Optional.of(DateTimeZone.UTC),
                Optional.of(new ParquetWriteValidationBuilder(types, names)));
        try (writer) {
            Block column = new LongArrayBlock(200, Optional.empty(), LongStream.range(0, 200).toArray());
            Page page = new Page(Collections.nCopies(columnCount, column).toArray(Block[]::new));
            for (int rowGroup = 0; rowGroup < 3; rowGroup++) {
                writer.write(page);
            }
        }
        Slice file = Slices.wrappedBuffer(output.toByteArray());
        AtomicInteger readCount = new AtomicInteger();
        TestingParquetDataSource source = new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions())
        {
            @Override
            protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
                    throws IOException
            {
                readCount.incrementAndGet();
                super.readInternal(position, buffer, bufferOffset, bufferLength);
            }
        };
        writer.validate(source);
        // 1 footer read + 1 data read + 1 batched offset-index read per row group (3), instead of 60+ per-column reads.
        assertThat(readCount.get()).isLessThanOrEqualTo(5);
    }

    @Test
    public void testDuplicateCaseInsensitiveColumnPathPageIndex()
            throws IOException
    {
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        List<String> names = ImmutableList.of("A", "a");
        Block firstColumn = new LongArrayBlock(300, Optional.empty(), LongStream.range(0, 300).toArray());
        Block secondColumn = new LongArrayBlock(300, Optional.empty(), LongStream.range(1000, 1300).toArray());
        Slice file = writeParquetFile(
                ParquetWriterOptions.builder().setMaxPageValueCount(100).setBatchSize(50).build(),
                types,
                names,
                ImmutableList.of(new Page(firstColumn, secondColumn)));
        ParquetDataSource dataSource = new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions());
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.empty());
        MessageType schema = metadata.getFileMetaData().getSchema();
        Map<List<String>, ColumnDescriptor> descriptors = getDescriptors(schema, schema);
        ColumnDescriptor columnDescriptor = descriptors.get(ImmutableList.of("a"));
        TupleDomain<ColumnDescriptor> domain = TupleDomain.withColumnDomains(ImmutableMap.of(columnDescriptor, Domain.singleValue(BIGINT, 125L)));
        TupleDomainParquetPredicate predicate = PredicateUtils.buildPredicate(schema, domain, descriptors, DateTimeZone.UTC);

        List<RowGroupInfo> rowGroups = PredicateUtils.getFilteredRowGroups(
                0,
                dataSource.getEstimatedSize(),
                dataSource,
                metadata,
                ImmutableList.of(domain),
                ImmutableList.of(predicate),
                descriptors,
                DateTimeZone.UTC,
                100,
                ParquetReaderOptions.defaultOptions());
        assertThat(rowGroups).hasSize(1);
        ColumnPath path = ColumnPath.get("a");
        assertThat(rowGroups.getFirst().columnIndexStore()).isPresent();
        assertThat(rowGroups.getFirst().columnIndexStore().orElseThrow().getOffsetIndex(path).getPageCount()).isEqualTo(3);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testFloatingPointPageIndex(boolean hasNaN)
            throws IOException
    {
        List<Type> types = ImmutableList.of(DOUBLE);
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().setMaxPageValueCount(2).setBatchSize(2).build(),
                        types,
                        ImmutableList.of("value"),
                        generateInputPages(types, 2, ImmutableList.of(1.0, 2.0, 3.0, hasNaN ? Double.NaN : 4.0))),
                ParquetReaderOptions.defaultOptions());
        BlockMetadata block = getOnlyElement(MetadataReader.readFooter(dataSource, Optional.empty()).getBlocks());
        ColumnChunkMetadata column = getOnlyElement(block.columns());
        ColumnPath path = column.getPath();
        TrinoColumnIndexStore indexes = new TrinoColumnIndexStore(dataSource, block, ImmutableSet.of(path), ImmutableSet.of(path), Optional.empty(), Optional.empty());
        assertThat(indexes.getOffsetIndex(path).getPageCount()).isEqualTo(2);
        assertThat(indexes.getColumnIndex(path) == null).isEqualTo(hasNaN);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testOversizedPageBound(boolean canTruncate)
            throws IOException
    {
        byte[] value = new byte[6000];
        Arrays.fill(value, canTruncate ? (byte) 'a' : (byte) 0xFF);
        List<Type> types = ImmutableList.of(VARBINARY);
        Slice smallValue = Slices.utf8Slice("a");
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().setMaxPageValueCount(1).setBatchSize(1).build(),
                        types,
                        ImmutableList.of("value"),
                        generateInputPages(types, 1, ImmutableList.of(smallValue, Slices.wrappedBuffer(value), smallValue))),
                ParquetReaderOptions.defaultOptions());
        BlockMetadata block = getOnlyElement(MetadataReader.readFooter(dataSource, Optional.empty()).getBlocks());
        ColumnChunkMetadata column = getOnlyElement(block.columns());
        assertThat(column.getOffsetIndexReference()).isNotNull();
        assertThat(column.getColumnIndexReference() != null).isEqualTo(canTruncate);
    }

    @Test
    public void testCreatedByIsParsable()
            throws VersionParser.VersionParseException, IOException
    {
        String createdBy = ParquetWriter.formatCreatedBy("test-version");
        // createdBy must start with "parquet-mr" to make Apache Hive perform timezone conversion on INT96 timestamps correctly
        // when hive.parquet.timestamp.skip.conversion is set to true.
        // Apache Hive 3.2 and above enable hive.parquet.timestamp.skip.conversion by default
        assertThat(createdBy).startsWith("parquet-mr");
        VersionParser.ParsedVersion version = VersionParser.parse(createdBy);
        assertThat(version).isNotNull();
        assertThat(version.application).isEqualTo("parquet-mr-trino");
        assertThat(version.version).isEqualTo("test-version");
        assertThat(version.appBuildHash).isEqualTo("n/a");
    }

    @Test
    public void testWrittenPageSize()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("columnA", "columnB");
        List<Type> types = ImmutableList.of(INTEGER, BIGINT);

        // Write a file with many small input pages and parquet max page size of 20Kb
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxPageSize(DataSize.of(20, KILOBYTE))
                                .build(),
                        types,
                        columnNames,
                        generateInputPages(types, 100, 1000)),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        assertThat(parquetMetadata.getBlocks()).hasSize(1);
        assertThat(parquetMetadata.getBlocks().get(0).rowCount()).isEqualTo(100 * 1000);

        ColumnChunkMetadata chunkMetaData = parquetMetadata.getBlocks().get(0).columns().get(0);
        DiskRange range = new DiskRange(chunkMetaData.getStartingPos(), chunkMetaData.getTotalSize());
        Map<Integer, ChunkedInputStream> chunkReader = dataSource.planRead(ImmutableListMultimap.of(0, range), newSimpleAggregatedMemoryContext());

        PageReader pageReader = PageReader.createPageReader(
                new ParquetDataSourceId("test"),
                chunkReader.get(0),
                chunkMetaData,
                new ColumnDescriptor(new String[] {"columna"}, new PrimitiveType(REQUIRED, INT32, "columna"), 0, 0),
                null,
                null,
                0,
                Optional.empty(),
                Optional.empty(),
                Long.MAX_VALUE);

        pageReader.readDictionaryPage();
        assertThat(pageReader.hasNext()).isTrue();
        int pagesRead = 0;
        DataPage dataPage;
        while (pageReader.hasNext()) {
            dataPage = pageReader.readPage();
            pagesRead++;
            if (!pageReader.hasNext()) {
                break; // skip last page size validation
            }
            assertThat(dataPage.getValueCount()).isBetween(4500, 5500);
        }
        assertThat(pagesRead).isGreaterThan(10);
    }

    @Test
    public void testWrittenPageValueCount()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("columnA", "columnB");
        List<Type> types = ImmutableList.of(INTEGER, BIGINT);

        // Write a file with many small input pages and parquet max page value count of 1000
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxPageValueCount(1000)
                                .setBatchSize(100)
                                .build(),
                        types,
                        columnNames,
                        generateInputPages(types, 100, 1000)),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        assertThat(parquetMetadata.getBlocks()).hasSize(1);
        assertThat(parquetMetadata.getBlocks().get(0).rowCount()).isEqualTo(100 * 1000);

        ColumnChunkMetadata columnAMetaData = parquetMetadata.getBlocks().get(0).columns().get(0);
        ColumnChunkMetadata columnBMetaData = parquetMetadata.getBlocks().get(0).columns().get(1);
        Map<Integer, ChunkedInputStream> chunkReader = dataSource.planRead(
                ImmutableListMultimap.of(
                        0, new DiskRange(columnAMetaData.getStartingPos(), columnAMetaData.getTotalSize()),
                        1, new DiskRange(columnBMetaData.getStartingPos(), columnBMetaData.getTotalSize())),
                newSimpleAggregatedMemoryContext());

        PageReader pageReader = PageReader.createPageReader(
                new ParquetDataSourceId("test"),
                chunkReader.get(0),
                columnAMetaData,
                new ColumnDescriptor(new String[] {"columna"}, new PrimitiveType(REQUIRED, INT32, "columna"), 0, 0),
                null,
                null,
                0,
                Optional.empty(),
                Optional.empty(),
                Long.MAX_VALUE);

        pageReader.readDictionaryPage();
        assertThat(pageReader.hasNext()).isTrue();
        int pagesRead = 0;
        DataPage dataPage;
        while (pageReader.hasNext()) {
            dataPage = pageReader.readPage();
            pagesRead++;
            assertThat(dataPage.getValueCount()).isEqualTo(1000);
        }
        assertThat(pagesRead).isEqualTo(100);

        pageReader = PageReader.createPageReader(
                new ParquetDataSourceId("test"),
                chunkReader.get(1),
                columnAMetaData,
                new ColumnDescriptor(new String[] {"columnb"}, new PrimitiveType(REQUIRED, INT64, "columnb"), 0, 0),
                null,
                null,
                0,
                Optional.empty(),
                Optional.empty(),
                Long.MAX_VALUE);

        pageReader.readDictionaryPage();
        assertThat(pageReader.hasNext()).isTrue();
        pagesRead = 0;
        while (pageReader.hasNext()) {
            dataPage = pageReader.readPage();
            pagesRead++;
            assertThat(dataPage.getValueCount()).isEqualTo(1000);
        }
        assertThat(pagesRead).isEqualTo(100);
    }

    @Test
    public void testDefaultMaxRowGroupRowCountDoesNotFlush()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("column");
        List<Type> types = ImmutableList.of(INTEGER);

        List<BlockMetadata> rowGroups = writeParquetAndReadRowGroups(
                ParquetWriterOptions.builder()
                        .setMaxBlockSize(DataSize.of(64, MEGABYTE))
                        .build(),
                types,
                columnNames,
                generateInputPages(types, 1000, 3));

        assertThat(rowGroups)
                .hasSize(1)
                .allSatisfy(rowGroup -> assertThat(rowGroup.rowCount()).isEqualTo(3000));
    }

    @Test
    public void testMaxRowGroupRowCountFlushesRowGroups()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("column");
        List<Type> types = ImmutableList.of(INTEGER);

        List<BlockMetadata> rowGroups = writeParquetAndReadRowGroups(
                ParquetWriterOptions.builder()
                        .setMaxBlockSize(DataSize.of(64, MEGABYTE))
                        .setMaxRowGroupRowCount(300)
                        .build(),
                types,
                columnNames,
                generateInputPages(types, 1000, 2));

        assertThat(rowGroups)
                .hasSize(7)
                .extracting(BlockMetadata::rowCount)
                .containsExactly(300L, 300L, 300L, 300L, 300L, 300L, 200L);
    }

    @Test
    public void testMaxRowGroupSizeFlushesRowGroups()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("columnA", "columnB");
        List<Type> types = ImmutableList.of(INTEGER, BIGINT);

        List<BlockMetadata> rowGroups = writeParquetAndReadRowGroups(
                ParquetWriterOptions.builder()
                        .setMaxBlockSize(DataSize.ofBytes(1000))
                        .build(),
                types,
                columnNames,
                generateInputPages(types, 10, 100));

        assertThat(rowGroups.size()).isGreaterThan(1);
    }

    @Test
    public void testEarlierRowGroupLimitWins()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("columnA", "columnB");
        List<Type> types = ImmutableList.of(INTEGER, BIGINT);

        List<BlockMetadata> rowGroups = writeParquetAndReadRowGroups(
                ParquetWriterOptions.builder()
                        .setMaxBlockSize(DataSize.ofBytes(500))
                        .setMaxRowGroupRowCount(500)
                        .build(),
                types,
                columnNames,
                generateInputPages(types, 10, 100));

        assertThat(rowGroups.size()).isGreaterThan(1);
        assertThat(rowGroups)
                .allSatisfy(rowGroup -> assertThat(rowGroup.rowCount()).isLessThan(500));

        rowGroups = writeParquetAndReadRowGroups(
                ParquetWriterOptions.builder()
                        .setMaxBlockSize(DataSize.of(64, MEGABYTE))
                        .setMaxRowGroupRowCount(300)
                        .build(),
                types,
                columnNames,
                generateInputPages(types, 1000, 1));

        assertThat(rowGroups)
                .extracting(BlockMetadata::rowCount)
                .containsExactly(300L, 300L, 300L, 100L);
    }

    @Test
    public void testLargeStringTruncation()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("columnA", "columnB");
        List<Type> types = ImmutableList.of(VARCHAR, VARCHAR);

        Slice minA = Slices.utf8Slice("abc".repeat(300)); // within truncation threshold
        Block blockA = VARCHAR.createBlockBuilder(null, 2)
                .writeEntry(minA)
                .writeEntry(Slices.utf8Slice("y".repeat(3200))) // bigger than truncation threshold
                .build();

        String threeByteCodePoint = new String(Character.toChars(0x20AC));
        String maxCodePoint = new String(Character.toChars(Character.MAX_CODE_POINT));
        Slice minB = Slices.utf8Slice(threeByteCodePoint.repeat(400)); // truncation in middle of unicode bytes
        Block blockB = VARCHAR.createBlockBuilder(null, 2)
                .writeEntry(minB)
                // start with maxCodePoint to make it max value in stats
                // last character for truncation is maxCodePoint
                .writeEntry(Slices.utf8Slice(maxCodePoint + "d".repeat(1017) + maxCodePoint))
                .build();

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().build(),
                        types,
                        columnNames,
                        ImmutableList.of(new Page(2, blockA, blockB))),
                ParquetReaderOptions.defaultOptions());

        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        BlockMetadata blockMetaData = getOnlyElement(parquetMetadata.getBlocks());

        ColumnChunkMetadata chunkMetaData = blockMetaData.columns().get(0);
        assertThat(chunkMetaData.getStatistics().getMinBytes()).isEqualTo(minA.getBytes());
        Slice truncatedMax = Slices.utf8Slice("y".repeat(1023) + "z");
        assertThat(chunkMetaData.getStatistics().getMaxBytes()).isEqualTo(truncatedMax.getBytes());

        chunkMetaData = blockMetaData.columns().get(1);
        Slice truncatedMin = Slices.utf8Slice(threeByteCodePoint.repeat(341));
        assertThat(chunkMetaData.getStatistics().getMinBytes()).isEqualTo(truncatedMin.getBytes());
        truncatedMax = Slices.utf8Slice(maxCodePoint + "d".repeat(1016) + "e");
        assertThat(chunkMetaData.getStatistics().getMaxBytes()).isEqualTo(truncatedMax.getBytes());
    }

    @Test
    public void testColumnOrdersAreWritten()
            throws IOException
    {
        // the row column has four leaf columns, so the number of leaf columns differs from the number of columns
        int positionCount = 100;
        List<String> columnNames = ImmutableList.of("columnA", "columnB");
        List<Type> types = ImmutableList.of(BIGINT, rowType(field("a", BIGINT), field("b", BIGINT), field("c", BIGINT), field("d", BIGINT)));
        Page page = new Page(
                new LongArrayBlock(positionCount, Optional.empty(), new long[positionCount]),
                createRowBlock(Optional.empty(), positionCount));

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(ParquetWriterOptions.builder().build(), types, columnNames, ImmutableList.of(page)),
                ParquetReaderOptions.defaultOptions());

        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        int leafColumns = parquetMetadata.getFileMetaData().getSchema().getColumns().size();
        assertThat(leafColumns).isEqualTo(5);
        assertThat(parquetMetadata.getParquetMetadata().getColumn_orders())
                .hasSize(leafColumns)
                .allSatisfy(columnOrder -> assertThat(columnOrder.isSetTYPE_ORDER()).isTrue());
    }

    @Test
    public void testColumnReordering()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("columnA", "columnB", "columnC", "columnD");
        List<Type> types = ImmutableList.of(BIGINT, TINYINT, INTEGER, DecimalType.createDecimalType(12));

        // Write a file with many row groups
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxBlockSize(DataSize.of(4, KILOBYTE))
                                .build(),
                        types,
                        columnNames,
                        generateInputPages(types, 100, 100)),
                ParquetReaderOptions.defaultOptions());

        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        assertThat(parquetMetadata.getBlocks().size()).isGreaterThanOrEqualTo(10);
        for (BlockMetadata blockMetaData : parquetMetadata.getBlocks()) {
            // Verify that the columns are stored in the same order as the metadata
            List<Long> offsets = blockMetaData.columns().stream()
                    .map(ColumnChunkMetadata::getFirstDataPageOffset)
                    .collect(toImmutableList());
            assertThat(offsets).isSorted();
        }
    }

    @Test
    public void testWriterMemoryAccounting()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("columnA", "columnB");
        List<Type> types = ImmutableList.of(INTEGER, INTEGER);

        ParquetWriter writer = createParquetWriter(
                new ByteArrayOutputStream(),
                ParquetWriterOptions.builder()
                        .setMaxPageSize(DataSize.of(1, KILOBYTE))
                        .build(),
                types,
                columnNames,
                CompressionCodec.SNAPPY);
        List<Page> inputPages = generateInputPages(types, 1000, 100);

        assertThat(writer.getRetainedBytes()).isPositive();
        long previousRetainedBytes = 0;
        for (Page inputPage : inputPages) {
            checkArgument(types.size() == inputPage.getChannelCount());
            writer.write(inputPage);
            long currentRetainedBytes = writer.getRetainedBytes();
            assertThat(currentRetainedBytes).isGreaterThanOrEqualTo(previousRetainedBytes);
            previousRetainedBytes = currentRetainedBytes;
        }
        assertThat(previousRetainedBytes).isGreaterThanOrEqualTo(2 * Integer.BYTES * 1000 * 100);
        writer.close();
        assertThat(previousRetainedBytes - writer.getRetainedBytes()).isGreaterThanOrEqualTo(2 * Integer.BYTES * 1000 * 100);
    }

    @Test
    public void testEstimatedWrittenBytesUsesEncodedCompressedSize()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("column");
        List<Type> types = ImmutableList.of(VARCHAR);
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        ParquetWriter writer = createParquetWriter(
                outputStream,
                ParquetWriterOptions.builder()
                        .setMaxPageSize(DataSize.of(2, MEGABYTE))
                        .setMaxBlockSize(DataSize.of(64, MEGABYTE))
                        .build(),
                types,
                columnNames,
                CompressionCodec.SNAPPY);

        writer.write(repeatedVarcharPage(4096, 1024));
        writer.write(repeatedVarcharPage(1024, 1024));

        long compressedBufferedEstimate = writer.getEstimatedWrittenBytes();

        writer.close();
        long actualWrittenBytes = outputStream.size();

        assertThat(Math.abs(compressedBufferedEstimate - actualWrittenBytes)).isLessThan(DataSize.of(64, KILOBYTE).toBytes());
    }

    @Test
    public void testEstimatedWrittenBytesUsesAggregateCompressionRatioForSmallColumnSamples()
            throws IOException
    {
        int columnCount = 24;
        List<String> columnNames = IntStream.range(0, columnCount)
                .mapToObj("column_%s"::formatted)
                .collect(toImmutableList());
        List<Type> types = Collections.nCopies(columnCount, VARCHAR);
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        ParquetWriter writer = createParquetWriter(
                outputStream,
                ParquetWriterOptions.builder()
                        .setMaxPageSize(DataSize.of(1, MEGABYTE))
                        .setMaxBlockSize(DataSize.of(128, MEGABYTE))
                        .build(),
                types,
                columnNames,
                CompressionCodec.SNAPPY);

        Page page = mixedVarcharPage(4096, columnCount);
        long targetEstimatedWrittenBytes = DataSize.of(16, MEGABYTE).toBytes();
        long estimatedWrittenBytes = 0;
        for (int writes = 0; estimatedWrittenBytes < targetEstimatedWrittenBytes && writes < 512; writes++) {
            writer.write(page);
            estimatedWrittenBytes = writer.getEstimatedWrittenBytes();
        }
        assertThat(estimatedWrittenBytes).isGreaterThanOrEqualTo(targetEstimatedWrittenBytes);

        writer.close();
        long actualWrittenBytes = outputStream.size();

        assertThat(estimatedWrittenBytes).isCloseTo(actualWrittenBytes, Percentage.withPercentage(10));
    }

    @Test
    public void testEstimatedWrittenBytesForOpenDictionaryPages()
            throws IOException
    {
        int rowCount = 42_000;
        int dictionaryColumnCount = 125;
        int plainColumnCount = 43;
        int columnCount = dictionaryColumnCount + plainColumnCount;
        List<String> columnNames = IntStream.range(0, columnCount)
                .mapToObj("column_%s"::formatted)
                .collect(toImmutableList());
        List<Type> types = Collections.nCopies(columnCount, VARCHAR);

        BlockBuilder dictionaryBlockBuilder = VARCHAR.createBlockBuilder(null, rowCount);
        BlockBuilder plainBlockBuilder = VARCHAR.createBlockBuilder(null, rowCount);
        for (int position = 0; position < rowCount; position++) {
            if (position % 8 == 0) {
                dictionaryBlockBuilder.appendNull();
            }
            else {
                VARCHAR.writeString(dictionaryBlockBuilder, "dimension-%02d".formatted(position % 16));
            }
            VARCHAR.writeString(plainBlockBuilder, "payload-%05d-payload-%05d".formatted(position, position));
        }
        Block dictionaryBlock = dictionaryBlockBuilder.build();
        Block plainBlock = plainBlockBuilder.build();
        Block[] blocks = new Block[columnCount];
        for (int column = 0; column < dictionaryColumnCount; column++) {
            blocks[column] = dictionaryBlock;
        }
        for (int column = dictionaryColumnCount; column < columnCount; column++) {
            blocks[column] = plainBlock;
        }

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        ParquetWriter writer = createParquetWriter(
                outputStream,
                ParquetWriterOptions.builder()
                        .setMaxPageSize(DataSize.of(8, MEGABYTE))
                        .setMaxPageValueCount(50_000)
                        .setMaxBlockSize(DataSize.of(150, MEGABYTE))
                        .build(),
                types,
                columnNames,
                CompressionCodec.ZSTD);
        writer.write(new Page(blocks));

        long estimatedWrittenBytes = writer.getEstimatedWrittenBytes();
        writer.close();
        long actualWrittenBytes = outputStream.size();

        assertThat(actualWrittenBytes).isLessThan(DataSize.of(64, MEGABYTE).toBytes());
        assertThat(estimatedWrittenBytes).isLessThan(DataSize.of(64, MEGABYTE).toBytes());
        assertThat(estimatedWrittenBytes).isBetween(actualWrittenBytes, actualWrittenBytes + DataSize.of(56, MEGABYTE).toBytes());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDictionaryEstimateDoesNotUseDataPageCompression(boolean writeOpenPage)
            throws IOException
    {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        ParquetWriter writer = createParquetWriter(
                outputStream,
                ParquetWriterOptions.builder()
                        .setMaxPageSize(DataSize.of(64, MEGABYTE))
                        .setMaxPageValueCount(20_000)
                        .setMaxBlockSize(DataSize.of(128, MEGABYTE))
                        .build(),
                ImmutableList.of(VARBINARY),
                ImmutableList.of("column"),
                CompressionCodec.ZSTD);

        writer.write(dictionaryVarbinaryPage(20_000, 900, 1024, false));
        if (writeOpenPage) {
            writer.write(dictionaryVarbinaryPage(10_000, 900, 1024, false));
        }
        long estimatedWrittenBytes = writer.getEstimatedWrittenBytes();

        writer.close();
        long actualWrittenBytes = outputStream.size();

        assertThat(Math.abs(estimatedWrittenBytes - actualWrittenBytes)).isLessThan(DataSize.of(64, KILOBYTE).toBytes());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testEstimatedWrittenBytesUsesDictionaryCompressionHistory(boolean compressibleDictionary)
            throws IOException
    {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        ParquetWriter writer = createParquetWriter(
                outputStream,
                ParquetWriterOptions.builder()
                        .setMaxPageSize(DataSize.of(64, MEGABYTE))
                        .setMaxPageValueCount(20_000)
                        .setMaxBlockSize(DataSize.of(128, MEGABYTE))
                        .setMaxRowGroupRowCount(20_000)
                        .build(),
                ImmutableList.of(VARBINARY),
                ImmutableList.of("column"),
                CompressionCodec.ZSTD);

        writer.write(dictionaryVarbinaryPage(20_000, 900, 1024, compressibleDictionary));
        long firstRowGroupWrittenBytes = writer.getEstimatedWrittenBytes();
        writer.write(dictionaryVarbinaryPage(10_000, 900, 1024, compressibleDictionary));
        long estimatedWrittenBytes = writer.getEstimatedWrittenBytes();

        writer.close();
        long actualWrittenBytes = outputStream.size();

        assertThat(Math.abs(estimatedWrittenBytes - actualWrittenBytes)).isLessThan(DataSize.of(64, KILOBYTE).toBytes());
        if (compressibleDictionary) {
            assertThat(estimatedWrittenBytes - firstRowGroupWrittenBytes).isLessThan(DataSize.of(64, KILOBYTE).toBytes());
        }
        else {
            assertThat(estimatedWrittenBytes - firstRowGroupWrittenBytes).isGreaterThan(DataSize.of(800, KILOBYTE).toBytes());
        }
    }

    @Test
    public void testDictionaryCompressionHistoryIsIndependentFromDataPageHistory()
            throws IOException
    {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        ParquetWriter writer = createParquetWriter(
                outputStream,
                ParquetWriterOptions.builder()
                        .setMaxPageSize(DataSize.of(64, MEGABYTE))
                        .setMaxPageValueCount(20_000)
                        .setMaxBlockSize(DataSize.of(128, MEGABYTE))
                        .setMaxRowGroupRowCount(20_000)
                        .build(),
                ImmutableList.of(VARBINARY, VARBINARY),
                ImmutableList.of("dictionary", "data"),
                CompressionCodec.ZSTD);

        writer.write(new Page(
                dictionaryVarbinaryBlock(20_000, 900, 1024, false),
                compressibleUniqueVarbinaryBlock(20_000, 256)));
        long firstRowGroupWrittenBytes = writer.getEstimatedWrittenBytes();
        writer.write(new Page(
                dictionaryVarbinaryBlock(10_000, 900, 1024, false),
                compressibleUniqueVarbinaryBlock(10_000, 256)));
        long estimatedWrittenBytes = writer.getEstimatedWrittenBytes();

        writer.close();
        long actualWrittenBytes = outputStream.size();

        assertThat(estimatedWrittenBytes - firstRowGroupWrittenBytes).isGreaterThan(DataSize.of(800, KILOBYTE).toBytes());
        assertThat(Math.abs(estimatedWrittenBytes - actualWrittenBytes)).isLessThan(DataSize.of(64, KILOBYTE).toBytes());
    }

    @Test
    public void testCompressedSizeEstimateCapsExpansionRatio()
    {
        assertThat(PrimitiveColumnWriter.estimateCompressedSize(1024, 40, 10)).isEqualTo(1536);
        assertThat(PrimitiveColumnWriter.estimateCompressedSize(1024, 5, 10)).isEqualTo(512);
        assertThat(PrimitiveColumnWriter.estimateCompressedSize(0, 40, 10)).isEqualTo(0);
        assertThat(PrimitiveColumnWriter.estimateCompressedSize(1024, 0, 0)).isEqualTo(1024);
    }

    @Test
    public void testDictionaryPageOffset()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("column");
        List<Type> types = ImmutableList.of(INTEGER);

        // Write a file with dictionary encoded data
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().build(),
                        types,
                        columnNames,
                        generateInputPages(types, 100, 100)),
                ParquetReaderOptions.defaultOptions());

        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        assertThat(parquetMetadata.getBlocks().size()).isGreaterThanOrEqualTo(1);
        for (BlockMetadata blockMetaData : parquetMetadata.getBlocks()) {
            ColumnChunkMetadata chunkMetaData = getOnlyElement(blockMetaData.columns());
            assertThat(chunkMetaData.getDictionaryPageOffset()).isGreaterThan(0);
            int dictionaryPageSize = toIntExact(chunkMetaData.getFirstDataPageOffset() - chunkMetaData.getDictionaryPageOffset());
            assertThat(dictionaryPageSize).isGreaterThan(0);
            assertThat(chunkMetaData.getEncodingStats().hasDictionaryPages()).isTrue();
            assertThat(chunkMetaData.getEncodingStats().hasDictionaryEncodedPages()).isTrue();
            assertThat(chunkMetaData.getEncodingStats().hasNonDictionaryEncodedPages()).isFalse();
            assertThat(hasBloomFilter(chunkMetaData)).isFalse();

            // verify reading dictionary page
            SliceInput inputStream = dataSource.readFully(chunkMetaData.getStartingPos(), dictionaryPageSize).getInput();
            PageHeader pageHeader = Util.readPageHeader(inputStream);
            assertThat(pageHeader.getType()).isEqualTo(PageType.DICTIONARY_PAGE);
            assertThat(pageHeader.getDictionary_page_header().getNum_values()).isEqualTo(100);
            Slice compressedData = inputStream.readSlice(pageHeader.getCompressed_page_size());
            Slice uncompressedData = decompress(
                    new ParquetDataSourceId("test"),
                    chunkMetaData.getCodec().getParquetCompressionCodec(),
                    compressedData,
                    pageHeader.getUncompressed_page_size());
            int[] ids = new int[100];
            uncompressedData.getInts(0, ids, 0, 100);
            for (int i = 0; i < 100; i++) {
                assertThat(ids[i]).isEqualTo(i);
            }
        }
    }

    @Test
    public void testDictionaryDisabledColumns()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("dictionary", "plain");
        List<Type> types = ImmutableList.of(INTEGER, INTEGER);

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setDictionaryDisabledColumns(ImmutableSet.of("plain"))
                                .build(),
                        types,
                        columnNames,
                        generateInputPages(types, 100, 100)),
                ParquetReaderOptions.defaultOptions());

        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        assertThat(parquetMetadata.getBlocks().size()).isGreaterThanOrEqualTo(1);
        for (BlockMetadata blockMetaData : parquetMetadata.getBlocks()) {
            ColumnChunkMetadata dictionaryChunk = blockMetaData.columns().get(0);
            assertThat(dictionaryChunk.getEncodingStats().hasDictionaryPages()).isTrue();
            assertThat(dictionaryChunk.getEncodingStats().hasNonDictionaryEncodedPages()).isFalse();

            ColumnChunkMetadata plainChunk = blockMetaData.columns().get(1);
            assertThat(plainChunk.getDictionaryPageOffset()).isEqualTo(0);
            assertThat(plainChunk.getEncodingStats().hasDictionaryPages()).isFalse();
            assertThat(plainChunk.getEncodingStats().hasDictionaryEncodedPages()).isFalse();
            assertThat(plainChunk.getEncodingStats().hasNonDictionaryEncodedPages()).isTrue();
        }
    }

    @Test
    public void testDictionaryDisabledVariant()
            throws IOException
    {
        // The path of a variant stands for all of its columns, but not for other columns with the same prefix
        PrimitiveSchema shreddingSchema = new PrimitiveSchema(INTEGER, true);
        MessageType schema = new MessageType("schema", shredVariantType(createVariantGroup("v", OPTIONAL), shreddingSchema), shredVariantType(createVariantGroup("v2", OPTIONAL), shreddingSchema));
        Block variants = variantBlock(nCopies(100, Variant.ofInt(42)));
        Slice file = writeParquetFile(
                ParquetWriterOptions.builder().setDictionaryDisabledColumns(ImmutableSet.of("v")).build(),
                schema,
                ImmutableMap.of(),
                ImmutableList.of(new Page(variants, variants)));
        BlockMetadata block = getOnlyElement(MetadataReader.readFooter(new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions()), Optional.empty()).getBlocks());
        assertThat(block.columns().stream()
                .filter(column -> column.getEncodingStats().hasDictionaryPages())
                .map(column -> column.getPath().toDotString()))
                .contains("v2.metadata", "v2.typed_value")
                .allMatch(column -> column.startsWith("v2."));
    }

    @Test
    public void testBloomFilterKeptForLargeDictionary()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("small_dict", "large_dict");
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        // Both columns fit in dictionary encoding under the 1 MB default cap, but large_dict has more
        // distinct entries than PredicateUtils.MAX_DICTIONARY_SIZE (8096) so the reader won't prune with its dictionary.
        int rowCount = 20_000;
        long[] smallDictValues = new long[rowCount];
        long[] largeDictValues = new long[rowCount];
        for (int i = 0; i < rowCount; i++) {
            smallDictValues[i] = i % 2_000;
            largeDictValues[i] = i % 10_000;
        }
        List<Page> inputPages = ImmutableList.of(new Page(
                new LongArrayBlock(rowCount, Optional.empty(), smallDictValues),
                new LongArrayBlock(rowCount, Optional.empty(), largeDictValues)));

        List<BlockMetadata> rowGroups = writeParquetAndReadRowGroups(
                ParquetWriterOptions.builder()
                        .setBloomFilterColumns(ImmutableSet.copyOf(columnNames))
                        .build(),
                types,
                columnNames,
                inputPages);
        assertThat(rowGroups).hasSize(1);

        ColumnChunkMetadata smallDictChunk = rowGroups.getFirst().columns().get(0);
        assertThat(smallDictChunk.getEncodingStats().hasDictionaryPages()).isTrue();
        assertThat(smallDictChunk.getEncodingStats().hasNonDictionaryEncodedPages()).isFalse();
        assertThat(hasBloomFilter(smallDictChunk)).isFalse();

        ColumnChunkMetadata largeDictChunk = rowGroups.getFirst().columns().get(1);
        assertThat(largeDictChunk.getEncodingStats().hasDictionaryPages()).isTrue();
        assertThat(largeDictChunk.getEncodingStats().hasNonDictionaryEncodedPages()).isFalse();
        assertThat(hasBloomFilter(largeDictChunk)).isTrue();
    }

    @Test
    public void testMaxDictionaryPageSize()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("payload");
        List<Type> types = ImmutableList.of(VARBINARY);
        // 2,000 distinct 1,000-byte values repeated across batches exceed the 1 MB default dictionary cap (~2 MB)
        // while staying well within an 8 MB dictionary page cap
        List<Page> inputPages = ImmutableList.of(dictionaryVarbinaryPage(32_000, 2_000, 1_000, false));

        List<BlockMetadata> defaultRowGroups = writeParquetAndReadRowGroups(ParquetWriterOptions.builder().build(), types, columnNames, inputPages);
        assertThat(defaultRowGroups).hasSize(1);
        ColumnChunkMetadata defaultChunk = defaultRowGroups.getFirst().columns().getFirst();
        assertThat(defaultChunk.getEncodingStats().hasDictionaryPages()).isFalse();
        assertThat(defaultChunk.getEncodingStats().hasDictionaryEncodedPages()).isFalse();
        assertThat(defaultChunk.getEncodingStats().hasNonDictionaryEncodedPages()).isTrue();

        List<BlockMetadata> expandedRowGroups = writeParquetAndReadRowGroups(
                ParquetWriterOptions.builder()
                        .setMaxDictionaryPageSize(DataSize.of(8, MEGABYTE))
                        .build(),
                types,
                columnNames,
                inputPages);
        assertThat(expandedRowGroups).hasSize(1);
        ColumnChunkMetadata expandedChunk = expandedRowGroups.getFirst().columns().getFirst();
        assertThat(expandedChunk.getEncodingStats().hasDictionaryPages()).isTrue();
        assertThat(expandedChunk.getEncodingStats().hasDictionaryEncodedPages()).isTrue();
        assertThat(expandedChunk.getEncodingStats().hasNonDictionaryEncodedPages()).isFalse();
    }

    @Test
    public void testInvalidMaxDictionaryPageSize()
    {
        assertThatThrownBy(() -> ParquetWriterOptions.builder()
                .setMaxDictionaryPageSize(DataSize.ofBytes(0))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("maxDictionaryPageSize must be at least 1");
    }

    @Test
    void testRowGroupOffset()
            throws IOException
    {
        // Write a file with 100 rows per row-group
        List<String> columnNames = ImmutableList.of("columnA", "columnB");
        List<Type> types = ImmutableList.of(INTEGER, BIGINT);

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxBlockSize(DataSize.ofBytes(1000))
                                .build(),
                        types,
                        columnNames,
                        generateInputPages(types, 100, 10)),
                ParquetReaderOptions.defaultOptions());

        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        List<BlockMetadata> blocks = parquetMetadata.getBlocks();
        assertThat(blocks.size()).isGreaterThan(1);

        long fileRowCountOffset = 0;
        List<RowGroup> rowGroups = parquetMetadata.getParquetMetadata().getRow_groups();
        assertThat(rowGroups.size()).isEqualTo(blocks.size());
        for (int rowGroupIndex = 0; rowGroupIndex < rowGroups.size(); rowGroupIndex++) {
            RowGroup rowGroup = rowGroups.get(rowGroupIndex);
            assertThat(rowGroup.isSetFile_offset()).isTrue();
            BlockMetadata blockMetadata = blocks.get(rowGroupIndex);
            assertThat(blockMetadata.columns().stream()
                    .filter(column -> !isHiddenColumn(column))
                    .findFirst()
                    .map(ColumnChunkMetadata::getStartingPos)
                    .orElseThrow())
                    .isEqualTo(rowGroup.getFile_offset());
            assertThat(blockMetadata.fileRowCountOffset()).isEqualTo(fileRowCountOffset);
            fileRowCountOffset += rowGroup.getNum_rows();
        }
    }

    @ParameterizedTest
    @MethodSource("testWriteBloomFiltersParams")
    public void testWriteBloomFilters(Type type, List<?> data)
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("columnA", "columnB");
        List<Type> types = ImmutableList.of(type, type);
        Slice file = writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxBlockSize(DataSize.of(4, KILOBYTE))
                        .setBloomFilterColumns(ImmutableSet.copyOf(columnNames))
                        .build(),
                types,
                columnNames,
                generateInputPages(types, 100, data));
        ParquetDataSource dataSource = new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions());

        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        List<BlockMetadata> blocks = parquetMetadata.getBlocks();
        assertThat(blocks.size()).isGreaterThan(1);

        ColumnChunkMetadata lastRowGroupLastColumn = blocks.getLast().columns().getLast();
        long expectedOffset = lastRowGroupLastColumn.getStartingPos() + lastRowGroupLastColumn.getTotalSize();
        for (BlockMetadata block : blocks) {
            for (int i = 0; i < block.columns().size(); i++) {
                ColumnChunkMetadata chunkMetaData = block.columns().get(i);
                assertThat(hasBloomFilter(chunkMetaData)).isTrue();
                assertThat(chunkMetaData.getEncodingStats().hasDictionaryPages()).isFalse();
                assertThat(chunkMetaData.getEncodingStats().hasDictionaryEncodedPages()).isFalse();
                assertThat(chunkMetaData.getEncodingStats().hasNonDictionaryEncodedPages()).isTrue();

                assertThat(chunkMetaData.getBloomFilterOffset()).isEqualTo(expectedOffset);
                // The recorded length covers the Bloom filter header and the bitset
                assertThat(chunkMetaData.getBloomFilterLength()).isBetween(33, 4096 + 17);
                expectedOffset += chunkMetaData.getBloomFilterLength();
            }
        }
        for (BlockMetadata block : blocks) {
            for (ColumnChunkMetadata column : block.columns()) {
                IndexReference index = column.getColumnIndexReference();
                if (index != null) {
                    assertThat(index.getOffset()).isEqualTo(expectedOffset);
                    expectedOffset += index.getLength();
                }
            }
            for (ColumnChunkMetadata column : block.columns()) {
                IndexReference index = column.getOffsetIndexReference();
                assertThat(index.getOffset()).isEqualTo(expectedOffset);
                expectedOffset += index.getLength();
            }
        }
        int footerLength = file.getInt(file.length() - 8);
        assertThat(expectedOffset).isEqualTo(file.length() - 8 - footerLength);

        int rowGroupCount = blocks.size();
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(
                ImmutableMap.of(
                        "columnA", Domain.singleValue(type, data.get(data.size() / 2))));
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, ParquetReaderOptions.builder().withBloomFilter(true).build(), newSimpleAggregatedMemoryContext(), types, columnNames, predicate)) {
            SourcePage page = reader.nextPage();
            int rowsRead = 0;
            while (page != null) {
                rowsRead += page.getPositionCount();
                page = reader.nextPage();
            }
            assertThat(rowsRead).isCloseTo(data.size() / rowGroupCount, Percentage.withPercentage(20));
        }

        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, ParquetReaderOptions.builder().withBloomFilter(false).build(), newSimpleAggregatedMemoryContext(), types, columnNames, predicate)) {
            SourcePage page = reader.nextPage();
            int rowsRead = 0;
            while (page != null) {
                rowsRead += page.getPositionCount();
                page = reader.nextPage();
            }
            assertThat(rowsRead).isEqualTo(data.size());
        }
    }

    @Test
    void testReadBloomFilterWithRecordedLength()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("column");
        List<Type> types = ImmutableList.of(BIGINT);
        AtomicInteger reads = new AtomicInteger();
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setBloomFilterColumns(ImmutableSet.copyOf(columnNames))
                                .build(),
                        types,
                        columnNames,
                        generateInputPages(types, 100, shuffle(new Random(42), 2000))),
                ParquetReaderOptions.defaultOptions())
        {
            @Override
            protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
                    throws IOException
            {
                reads.incrementAndGet();
                super.readInternal(position, buffer, bufferOffset, bufferLength);
            }
        };

        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        BlockMetadata block = getOnlyElement(parquetMetadata.getBlocks());
        ColumnChunkMetadata chunkMetadata = getOnlyElement(block.columns());
        assertThat(hasBloomFilter(chunkMetadata)).isTrue();
        int recordedLength = chunkMetadata.getBloomFilterLength();
        assertThat(recordedLength).isGreaterThan(0);

        // The header and the bitset are fetched together when the length is recorded
        reads.set(0);
        byte[] bitset = readBloomFilterBitset(dataSource, block);
        assertThat(reads.get()).isEqualTo(1);

        // Files without the length need a read for the header and a read for the bitset
        chunkMetadata.setBloomFilterLength(-1);
        reads.set(0);
        assertThat(readBloomFilterBitset(dataSource, block)).isEqualTo(bitset);
        assertThat(reads.get()).isEqualTo(2);

        // A length that does not cover the bitset is not trusted
        chunkMetadata.setBloomFilterLength(recordedLength - 1);
        reads.set(0);
        assertThat(readBloomFilterBitset(dataSource, block)).isEqualTo(bitset);
        assertThat(reads.get()).isEqualTo(2);

        // A length shorter than the header is ignored
        chunkMetadata.setBloomFilterLength(1);
        reads.set(0);
        assertThat(readBloomFilterBitset(dataSource, block)).isEqualTo(bitset);
        assertThat(reads.get()).isEqualTo(2);

        // Neither is a length beyond the maximum size of a Bloom filter
        chunkMetadata.setBloomFilterLength(Integer.MAX_VALUE);
        reads.set(0);
        assertThat(readBloomFilterBitset(dataSource, block)).isEqualTo(bitset);
        assertThat(reads.get()).isEqualTo(2);
    }

    private static byte[] readBloomFilterBitset(ParquetDataSource dataSource, BlockMetadata block)
            throws IOException
    {
        ColumnPath path = getOnlyElement(block.columns()).getPath();
        BloomFilter bloomFilter = new BloomFilterStore(dataSource, block, ImmutableSet.of(path), Optional.empty())
                .getBloomFilter(path)
                .orElseThrow();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        bloomFilter.writeTo(out);
        return out.toByteArray();
    }

    @Test
    void testBloomFilterWithDictionaryFallback()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("column");
        List<Type> types = ImmutableList.of(BIGINT);
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxPageValueCount(200)
                                .setBloomFilterColumns(ImmutableSet.copyOf(columnNames))
                                .build(),
                        types,
                        columnNames,
                        ImmutableList.<Page>builder()
                                .addAll(generateInputPages(types, 10, 10))
                                // Max size of dictionary page is 1024 * 1024
                                .addAll(generateInputPages(types, 200, shuffle(new Random(42), (1024 * 1025) / Long.BYTES)))
                                .build()),
                ParquetReaderOptions.defaultOptions());

        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        BlockMetadata blockMetaData = getOnlyElement(parquetMetadata.getBlocks());
        ColumnChunkMetadata chunkMetaData = getOnlyElement(blockMetaData.columns());
        assertThat(chunkMetaData.getEncodingStats().hasDictionaryPages()).isTrue();
        assertThat(chunkMetaData.getEncodingStats().hasDictionaryEncodedPages()).isTrue();
        assertThat(chunkMetaData.getEncodingStats().hasNonDictionaryEncodedPages()).isTrue();
        assertThat(hasBloomFilter(chunkMetaData)).isTrue();
    }

    @Test
    public void testDeltaLengthByteArrayFallbackIsWritten()
            throws Exception
    {
        // High-cardinality VARCHAR values force the dictionary writer to fall back: the
        // compression check fires after the first page because random UUIDs offer no
        // dictionary compression, so the writer switches to DELTA_LENGTH_BYTE_ARRAY.
        // 5000 values is comfortably above the empirical fallback threshold (~2000).
        List<Slice> sliceValues = IntStream.range(0, 5_000)
                .mapToObj(_ -> Slices.utf8Slice("row-" + UUID.randomUUID()))
                .collect(toImmutableList());

        List<String> columnNames = ImmutableList.of("column");
        List<Type> types = ImmutableList.of(VARCHAR);

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setUseDeltaLengthByteArrayEncoding(true)
                                .build(),
                        types,
                        columnNames,
                        generateInputPages(types, 1000, sliceValues)),
                ParquetReaderOptions.defaultOptions());

        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());

        // Assert that DELTA_LENGTH_BYTE_ARRAY encoding appears in at least one column chunk
        Set<Encoding> allEncodings = parquetMetadata.getBlocks().stream()
                .flatMap(block -> block.columns().stream())
                .flatMap(column -> column.getEncodings().stream())
                .collect(toImmutableSet());
        assertThat(allEncodings).contains(Encoding.DELTA_LENGTH_BYTE_ARRAY);

        // Round-trip: read back values and verify they equal the written values
        ImmutableList.Builder<Slice> readBackBuilder = ImmutableList.builder();
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, types, columnNames)) {
            SourcePage page;
            while ((page = reader.nextPage()) != null) {
                Block block = page.getBlock(0);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    readBackBuilder.add(VARCHAR.getSlice(block, i));
                }
            }
        }
        assertThat(readBackBuilder.build()).isEqualTo(sliceValues);
    }

    @ParameterizedTest
    @EnumSource(value = CompressionCodec.class, names = {"UNCOMPRESSED", "GZIP", "SNAPPY", "ZSTD", "LZ4", "LZ4_RAW"})
    public void testWidePagesCompressedThroughSharedBuffers(CompressionCodec codec)
            throws IOException
    {
        // pages above 4 MB and a dictionary page in each of three row groups
        int rowCount = 100_000;
        Random random = new Random(42);
        List<Slice> wideValues = new ArrayList<>(rowCount);
        List<Slice> narrowValues = new ArrayList<>(rowCount);
        for (int i = 0; i < rowCount; i++) {
            byte[] value = new byte[300];
            random.nextBytes(value);
            wideValues.add(Slices.wrappedBuffer(value));
            narrowValues.add(Slices.utf8Slice("value-" + (i % 100)));
        }
        List<String> columnNames = ImmutableList.of("narrow", "wide");
        List<Type> types = ImmutableList.of(VARCHAR, VARBINARY);
        ParquetWriterOptions writerOptions = ParquetWriterOptions.builder()
                .setMaxPageSize(DataSize.of(4, MEGABYTE))
                .setBatchSize(10_000)
                .setMaxRowGroupRowCount(40_000)
                .setUseDeltaLengthByteArrayEncoding(true)
                .build();
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        try (ParquetWriter writer = createParquetWriter(outputStream, writerOptions, types, columnNames, codec)) {
            int inputPageSize = 25_000;
            for (int offset = 0; offset < rowCount; offset += inputPageSize) {
                BlockBuilder wide = VARBINARY.createBlockBuilder(null, inputPageSize);
                BlockBuilder narrow = VARCHAR.createBlockBuilder(null, inputPageSize);
                for (int i = offset; i < offset + inputPageSize; i++) {
                    VARBINARY.writeSlice(wide, wideValues.get(i));
                    VARCHAR.writeSlice(narrow, narrowValues.get(i));
                }
                writer.write(new Page(narrow.build(), wide.build()));
            }
        }
        Slice file = Slices.wrappedBuffer(outputStream.toByteArray());
        ParquetDataSource dataSource = new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        assertThat(parquetMetadata.getBlocks()).hasSize(3);

        int widePagesAbove4MB = 0;
        int dictionaryPages = 0;
        for (BlockMetadata block : parquetMetadata.getBlocks()) {
            for (ColumnChunkMetadata column : block.columns()) {
                SliceInput input = file.slice(toIntExact(column.getStartingPos()), toIntExact(column.getTotalSize())).getInput();
                while (input.isReadable()) {
                    PageHeader header = Util.readPageHeader(input);
                    Slice compressed = input.readSlice(header.getCompressed_page_size());
                    Slice uncompressed = decompressPage(codec, compressed, header.getUncompressed_page_size());
                    assertThat(uncompressed.length()).isEqualTo(header.getUncompressed_page_size());
                    assertThat(compressed).isEqualTo(compress(codec, uncompressed));
                    if (header.getType() == PageType.DICTIONARY_PAGE) {
                        dictionaryPages++;
                    }
                    else if (column.getPath().toDotString().equals("wide") && header.getUncompressed_page_size() >= 4 * 1024 * 1024) {
                        widePagesAbove4MB++;
                    }
                }
                if (column.getPath().toDotString().equals("wide")) {
                    assertThat(column.getEncodings()).contains(Encoding.DELTA_LENGTH_BYTE_ARRAY);
                }
                else {
                    assertThat(column.hasDictionaryPage()).isTrue();
                }
            }
        }
        assertThat(widePagesAbove4MB).isEqualTo(5);
        assertThat(dictionaryPages).isEqualTo(3);

        if (codec == CompressionCodec.LZ4) {
            // the reader expects Hadoop-framed LZ4 while the writer emits raw LZ4 blocks
            return;
        }
        List<Slice> readWideValues = new ArrayList<>(rowCount);
        List<Slice> readNarrowValues = new ArrayList<>(rowCount);
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, types, columnNames)) {
            SourcePage page;
            while ((page = reader.nextPage()) != null) {
                Block narrow = page.getBlock(0);
                Block wide = page.getBlock(1);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    readWideValues.add(VARBINARY.getSlice(wide, i));
                    readNarrowValues.add(VARCHAR.getSlice(narrow, i));
                }
            }
        }
        assertThat(readWideValues).isEqualTo(wideValues);
        assertThat(readNarrowValues).isEqualTo(narrowValues);
    }

    private static Slice decompressPage(CompressionCodec codec, Slice compressed, int uncompressedSize)
            throws IOException
    {
        if (codec == CompressionCodec.LZ4) {
            byte[] output = new byte[uncompressedSize];
            int size = Lz4Decompressor.create().decompress(compressed.byteArray(), compressed.byteArrayOffset(), compressed.length(), output, 0, output.length);
            return Slices.wrappedBuffer(output, 0, size);
        }
        return decompress(new ParquetDataSourceId("test"), codec, compressed, uncompressedSize);
    }

    private static Slice compress(CompressionCodec codec, Slice uncompressed)
    {
        if (codec == CompressionCodec.UNCOMPRESSED) {
            return uncompressed;
        }
        if (codec == CompressionCodec.GZIP) {
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            try (GZIPOutputStream gzip = new GZIPOutputStream(output)) {
                gzip.write(uncompressed.getBytes());
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return Slices.wrappedBuffer(output.toByteArray());
        }
        Compressor compressor = switch (codec) {
            case SNAPPY -> SnappyCompressor.create();
            case ZSTD -> ZstdCompressor.create();
            case LZ4, LZ4_RAW -> Lz4Compressor.create();
            default -> throw new IllegalArgumentException("Unexpected codec: " + codec);
        };
        byte[] output = new byte[compressor.maxCompressedLength(uncompressed.length())];
        int compressedSize = compressor.compress(uncompressed.byteArray(), uncompressed.byteArrayOffset(), uncompressed.length(), output, 0, output.length);
        return Slices.wrappedBuffer(output, 0, compressedSize);
    }

    @Test
    public void testLongDecimalRoundTrip()
            throws Exception
    {
        // long decimals are stored as FIXED_LEN_BYTE_ARRAY of ceil(precision) bytes, from 9 bytes at precision 19 up to 16 bytes at precision 38
        for (int precision = 19; precision <= Decimals.MAX_PRECISION; precision++) {
            DecimalType decimalType = DecimalType.createDecimalType(precision, 0);
            List<Int128> values = longDecimalBoundaryValues(precision);

            List<Type> types = ImmutableList.of(decimalType);
            List<String> columnNames = ImmutableList.of("column");
            BlockBuilder blockBuilder = decimalType.createBlockBuilder(null, values.size());
            for (Int128 value : values) {
                decimalType.writeObject(blockBuilder, value);
            }

            ParquetDataSource dataSource = new TestingParquetDataSource(
                    writeParquetFile(
                            ParquetWriterOptions.builder().build(),
                            types,
                            columnNames,
                            ImmutableList.of(new Page(blockBuilder.build()))),
                    ParquetReaderOptions.defaultOptions());
            ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());

            ImmutableList.Builder<Int128> readBackBuilder = ImmutableList.builder();
            try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, types, columnNames)) {
                SourcePage page;
                while ((page = reader.nextPage()) != null) {
                    Block block = page.getBlock(0);
                    for (int position = 0; position < page.getPositionCount(); position++) {
                        readBackBuilder.add((Int128) decimalType.getObject(block, position));
                    }
                }
            }
            assertThat(readBackBuilder.build()).describedAs("precision %s", precision).isEqualTo(values);
        }
    }

    @Test
    public void testRunLengthEncodedNullNestedColumnsRoundTrip()
            throws Exception
    {
        int nullPositions = 1000;
        int otherPositions = 100;
        RowType rowType = rowType(field("a", BIGINT), field("b", BIGINT), field("c", BIGINT), field("d", BIGINT));
        ArrayType arrayType = new ArrayType(BIGINT);
        MapType mapType = new MapType(BIGINT, BIGINT, new TypeOperators());
        List<Type> types = ImmutableList.of(rowType, arrayType, mapType);
        List<String> columnNames = ImmutableList.of("row", "array", "map");

        // The first page has only nulls, which the writer sees as run length encoded blocks
        Page nullsPage = new Page(
                RunLengthEncodedBlock.create(rowType, null, nullPositions),
                RunLengthEncodedBlock.create(arrayType, null, nullPositions),
                RunLengthEncodedBlock.create(mapType, null, nullPositions));
        Page otherPage = new Page(
                createRowBlock(Optional.empty(), otherPositions),
                createArrayBlock(Optional.empty(), otherPositions),
                createMapBlock(Optional.empty(), otherPositions));

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(ParquetWriterOptions.builder().build(), types, columnNames, ImmutableList.of(nullsPage, otherPage)),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());

        int position = 0;
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, types, columnNames)) {
            SourcePage page;
            while ((page = reader.nextPage()) != null) {
                for (int column = 0; column < types.size(); column++) {
                    Block block = page.getBlock(column);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        if (position + i < nullPositions) {
                            assertThat(block.isNull(i)).describedAs("column %s position %s", column, position + i).isTrue();
                        }
                        else {
                            Block expected = otherPage.getBlock(column);
                            assertThat(types.get(column).getObjectValue(block, i))
                                    .describedAs("column %s position %s", column, position + i)
                                    .isEqualTo(types.get(column).getObjectValue(expected, position + i - nullPositions));
                        }
                    }
                }
                position += page.getPositionCount();
            }
        }
        assertThat(position).isEqualTo(nullPositions + otherPositions);
    }

    @Test
    public void testRunLengthEncodedNullVariantRoundTrip()
            throws IOException
    {
        assertThat(writeAndReadColumn(VARIANT_SCHEMA, ImmutableMap.of(), VARIANT, RunLengthEncodedBlock.create(VARIANT, null, 1000)))
                .hasSize(1000)
                .containsOnlyNulls();
    }

    @Test
    public void testVariantMetadataFirstRoundTrip()
            throws IOException
    {
        // The spec identifies the fields by name. This file lists metadata before value, as in the spec's example schema.
        List<Variant> values = ImmutableList.of(
                Variant.ofObject(ImmutableMap.of(Slices.utf8Slice("key"), Variant.ofString("value"))),
                Variant.ofInt(42),
                Variant.ofString("hello"));

        assertThat(writeAndReadColumn(VARIANT_SCHEMA, ImmutableMap.of(), VARIANT, variantBlock(values)))
                .containsExactlyElementsOf(values);
    }

    @Test
    public void testUnusualVariantsRoundTrip()
            throws IOException
    {
        // A row can have two fields with the same name, and the cast to a variant keeps both
        Slice object = Slices.allocate(encodedObjectSize(1, 4, 8));
        encodeObject(4, field -> field / 2, field -> Variant.ofByte((byte) field).data(), object, 0);
        List<Slice> names = ImmutableList.of(Slices.utf8Slice("a"), Slices.utf8Slice("b"));
        Variant value = Variant.from(Metadata.of(names), object);
        List<Slice> manyNames = ImmutableList.<Slice>builder()
                .addAll(names)
                .addAll(IntStream.range(0, 5000).mapToObj(name -> Slices.utf8Slice("name" + name)).iterator())
                .build();
        Variant valueWithManyNames = Variant.from(Metadata.of(manyNames), object);

        // Metadata from other writers can have a name twice, so a repeated field can have two ids
        Slice repeatedField = Slices.allocate(encodedObjectSize(1, 2, 4));
        encodeObject(2, field -> field, field -> Variant.ofByte((byte) field).data(), repeatedField, 0);
        Variant repeatedName = Variant.from(Metadata.from(Slices.wrappedBuffer(metadataHeader(false, 1), (byte) 2, (byte) 0, (byte) 1, (byte) 2, (byte) 'b', (byte) 'b')), repeatedField);

        // The first value is written, both for a field with its own column and for the other fields. The same ids can have other
        // names in the next rows.
        ObjectSchema schema = new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(Slices.utf8Slice("a"), new PrimitiveSchema(TINYINT, true))), true);
        MessageType shredded = new MessageType("schema", shredVariantType(createVariantGroup("v", OPTIONAL), schema));
        Variant expectedValue = Variant.ofObject(ImmutableMap.of(Slices.utf8Slice("a"), Variant.ofByte((byte) 0), Slices.utf8Slice("b"), Variant.ofByte((byte) 2)));
        Variant expectedRepeatedName = Variant.ofObject(ImmutableMap.of(Slices.utf8Slice("b"), Variant.ofByte((byte) 0)));
        List<Variant> values = ImmutableList.<Variant>builder()
                // The columns of the names are remembered from the second row on, and used in the third
                .addAll(nCopies(3, value))
                .addAll(nCopies(3, repeatedName))
                // There are too many names to remember
                .addAll(nCopies(2, valueWithManyNames))
                .build();
        assertThat(writeAndReadColumn(shredded, ImmutableMap.of(), VARIANT, variantBlock(values)))
                .containsExactlyElementsOf(ImmutableList.<Variant>builder()
                        .addAll(nCopies(3, expectedValue))
                        .addAll(nCopies(3, expectedRepeatedName))
                        .addAll(nCopies(2, expectedValue))
                        .build());

        // A field name can be empty
        ObjectSchema emptyName = new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(Slices.EMPTY_SLICE, new PrimitiveSchema(TINYINT, true))), true);
        Variant emptyKey = Variant.ofObject(ImmutableMap.of(Slices.EMPTY_SLICE, Variant.ofByte((byte) 1), Slices.utf8Slice("a"), Variant.ofByte((byte) 2)));
        assertThat(writeAndReadColumn(new MessageType("schema", shredVariantType(createVariantGroup("v", OPTIONAL), emptyName)), ImmutableMap.of(), VARIANT, variantBlock(ImmutableList.of(emptyKey))))
                .containsExactly(emptyKey);

        // A value that is out of range for the type of the column stays in binary form
        assertStaysInBinaryForm(createDecimalType(9, 2), Variant.ofDecimal(new BigDecimal("12345678.90")));
        assertStaysInBinaryForm(createDecimalType(20, 2), Variant.ofDecimal(new BigDecimal("1234567890123456789.01")));
        assertStaysInBinaryForm(TIME_MICROS, Variant.ofTimeMicrosNtz(MICROSECONDS_PER_DAY));

        // The columns below an array have a place for every element, which is too much for an array where most elements are not objects
        List<Slice> fields = IntStream.range(0, 250).mapToObj(field -> Slices.utf8Slice("field" + field)).toList();
        Variant sparse = Variant.ofArray(ImmutableList.<Variant>builder()
                .addAll(nCopies(2_500_000, Variant.NULL_VALUE))
                .add(Variant.ofObject(fields.stream().collect(toImmutableMap(identity(), _ -> Variant.ofLong(42)))))
                .build());
        ArraySchema arraySchema = new ArraySchema(
                new ObjectSchema(fields.stream().sorted().map(field -> new ObjectSchema.Field(field, new PrimitiveSchema(BIGINT, true))).toList(), true),
                true);
        shredded = new MessageType("schema", shredVariantType(createVariantGroup("v", OPTIONAL), arraySchema));
        assertThat(writeAndReadColumn(shredded, ImmutableMap.of(), VARIANT, variantBlock(ImmutableList.of(sparse))))
                .containsExactly(sparse);
    }

    @Test
    public void testVariantDictionaryIsNotRetained()
            throws IOException
    {
        // A page that is split over many files has a few rows for each writer, in a dictionary with the whole page
        PrimitiveSchema shreddingSchema = new PrimitiveSchema(VARCHAR, true);
        Block variants = shred(IntStream.range(0, 1000).mapToObj(row -> Variant.ofString("x".repeat(10_000) + row)).toList(), shreddingSchema, true);
        MessageType schema = new MessageType("schema", shredVariantType(createVariantGroup("v", OPTIONAL), shreddingSchema));
        try (ParquetWriter writer = new ParquetWriter(
                new ByteArrayOutputStream(),
                schema,
                ImmutableMap.of(),
                ParquetWriterOptions.builder().build(),
                CompressionCodec.SNAPPY,
                "test-version",
                Optional.of(DateTimeZone.UTC),
                Optional.empty())) {
            for (int row = 0; row < 10; row++) {
                writer.write(new Page(DictionaryBlock.create(2, variants, new int[] {row, 999 - row})));
            }
            assertThat(writer.getRetainedBytes()).isLessThan(variants.getRetainedSizeInBytes());
        }
    }

    private static void assertStaysInBinaryForm(Type type, Variant value)
            throws IOException
    {
        MessageType schema = new MessageType("schema", shredVariantType(createVariantGroup("v", OPTIONAL), new PrimitiveSchema(type, true)));
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(ParquetWriterOptions.builder().build(), schema, ImmutableMap.of(), ImmutableList.of(new Page(variantBlock(ImmutableList.of(value))))),
                ParquetReaderOptions.defaultOptions());
        ColumnChunkMetadata typedValue = getOnlyElement(MetadataReader.readFooter(dataSource, Optional.empty()).getBlocks()).columns().stream()
                .filter(column -> column.getPath().toDotString().equals("v.typed_value"))
                .collect(onlyElement());
        assertThat(typedValue.getStatistics().getNumNulls()).isEqualTo(1);
        assertThat(writeAndReadColumn(schema, ImmutableMap.of(), VARIANT, variantBlock(ImmutableList.of(value))))
                .containsExactly(value);
    }

    @Test
    public void testVariantSchemaChosenFromFirstRows()
            throws IOException
    {
        // The rows after the sample do not have the type of the column
        List<Block> blocks = ImmutableList.of(
                variantBlock(nCopies(MAX_SAMPLE_ROWS - 1, Variant.ofInt(42))),
                variantBlock(ImmutableList.of(Variant.ofLong(43))),
                variantBlock(nCopies(MAX_SAMPLE_ROWS, Variant.ofString("hello"))));

        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ParquetWriter writer = new ParquetWriter(
                output,
                VARIANT_SCHEMA,
                ImmutableMap.of(),
                ParquetWriterOptions.builder().setVariantShreddingMode(VariantShreddingMode.AUTO).build(),
                CompressionCodec.SNAPPY,
                "test-version",
                Optional.of(DateTimeZone.UTC),
                Optional.empty());
        try (writer) {
            // The sample counts as written, which limits the size of files and the memory
            Page firstPage = new Page(blocks.getFirst());
            writer.write(firstPage);
            assertThat(writer.getEstimatedWrittenBytes()).isGreaterThanOrEqualTo(firstPage.getSizeInBytes());
            assertThat(writer.getRetainedBytes()).isGreaterThanOrEqualTo(firstPage.getRetainedSizeInBytes());
            for (Block block : blocks.subList(1, blocks.size())) {
                writer.write(new Page(block));
            }
            assertThat(writer.getEstimatedWrittenBytes()).isLessThan(firstPage.getSizeInBytes());
        }

        assertThat(readShreddingSchemas(Slices.wrappedBuffer(output.toByteArray()))).containsExactly(Optional.of(new PrimitiveSchema(BIGINT, true)));

        // The size of the sample is limited too
        Slice file = writeVariants(VariantShreddingMode.AUTO, VARIANT_SCHEMA, ImmutableList.of(
                new Page(variantBlock(ImmutableList.of(Variant.ofString("x".repeat(toIntExact(MAX_SAMPLE_BYTES)))))),
                new Page(variantBlock(nCopies(100, Variant.ofInt(42))))));
        assertThat(readShreddingSchemas(file)).containsExactly(Optional.of(new PrimitiveSchema(VARCHAR, true)));

        // The sample can be empty
        for (VariantShreddingMode mode : VariantShreddingMode.values()) {
            assertThat(readShreddingSchemas(writeVariants(mode, VARIANT_SCHEMA, ImmutableList.of()))).containsExactly(Optional.empty());
        }

        // Null rows do not have a variant, so they do not use up the sample
        MessageType rowSchema = new MessageType("schema", Types.buildGroup(OPTIONAL).addField(createVariantGroup("v", OPTIONAL)).named("r"));
        Block nullVariant = shred(singletonList(null), new PrimitiveSchema(VARCHAR, true), true);
        Block nullRow = RowBlock.fromNotNullSuppressedFieldBlocks(1, Optional.of(new long[1]), new Block[] {nullVariant});
        Block variants = variantBlock(ImmutableList.<Variant>builder().add(Variant.ofString("hello")).addAll(nCopies(100, Variant.ofInt(42))).build());
        file = writeVariants(VariantShreddingMode.AUTO, rowSchema, ImmutableList.of(
                new Page(RunLengthEncodedBlock.create(nullRow, MAX_SAMPLE_ROWS - 1)),
                new Page(RowBlock.fromFieldBlocks(variants.getPositionCount(), new Block[] {variants}))));
        MessageType rowFileSchema = MetadataReader.readFooter(new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions()), Optional.empty()).getFileMetaData().getSchema();
        assertThat(findShreddingSchema(rowFileSchema.getType("r", "v").asGroupType())).contains(new PrimitiveSchema(INTEGER, true));

        // All rows of the file can be null
        for (VariantShreddingMode mode : VariantShreddingMode.values()) {
            writeVariants(mode, rowSchema, ImmutableList.of(new Page(nullRow), new Page(RunLengthEncodedBlock.create(nullRow, 3))));
        }

        // A file cannot be finished without the rows of the sample
        MessageType timestampSchema = new ParquetSchemaConverter(ImmutableList.of(TIMESTAMP_NANOS), ImmutableList.of("t"), false, false).getMessageType();
        MessageType schema = new MessageType("schema", createVariantGroup("v", OPTIONAL), timestampSchema.getType(0));
        ParquetWriter failedWriter = new ParquetWriter(
                new ByteArrayOutputStream(),
                schema,
                ImmutableMap.of(ImmutableList.of("t"), TIMESTAMP_NANOS),
                ParquetWriterOptions.builder().setVariantShreddingMode(VariantShreddingMode.AUTO).build(),
                CompressionCodec.SNAPPY,
                "test-version",
                Optional.of(DateTimeZone.UTC),
                Optional.empty());
        Page invalidPage = new Page(
                variantBlock(nCopies(MAX_SAMPLE_ROWS, Variant.ofInt(42))),
                RunLengthEncodedBlock.create(writeNativeValue(TIMESTAMP_NANOS, new LongTimestamp(Long.MAX_VALUE, 0)), MAX_SAMPLE_ROWS));
        assertThatThrownBy(() -> failedWriter.write(invalidPage))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(failedWriter::close)
                .hasMessageContaining("an earlier write failed");
    }

    @Test
    public void testVariantSchemaPreservedFromFirstShreddedPage()
            throws IOException
    {
        // Operators can rebuild small pages without shredding, and the columns of a table can come from different inputs
        List<Variant> values = ImmutableList.of(Variant.ofInt(42));
        Block unshredded = variantBlock(values);
        Block integers = shred(values, new PrimitiveSchema(INTEGER, true), true);
        Block strings = shred(values, new PrimitiveSchema(VARCHAR, true), true);
        assertThat(writePreservedSchemas(ImmutableList.of(
                new Page(unshredded, unshredded),
                new Page(integers, unshredded),
                new Page(strings, strings))))
                .containsExactly(Optional.of(new PrimitiveSchema(INTEGER, true)), Optional.of(new PrimitiveSchema(VARCHAR, true)));

        // A variant without a shredded page in the first pages is not shredded
        assertThat(writePreservedSchemas(ImmutableList.of(
                new Page(integers, unshredded),
                new Page(RunLengthEncodedBlock.create(integers, MAX_SAMPLE_ROWS), variantBlock(nCopies(MAX_SAMPLE_ROWS, Variant.ofInt(42)))),
                new Page(integers, strings))))
                .containsExactly(Optional.of(new PrimitiveSchema(INTEGER, true)), Optional.empty());
    }

    private static List<Optional<VariantShreddingSchema>> writePreservedSchemas(List<Page> pages)
            throws IOException
    {
        MessageType schema = new MessageType("trino_schema", createVariantGroup("v1", OPTIONAL), createVariantGroup("v2", OPTIONAL));
        return readShreddingSchemas(writeVariants(VariantShreddingMode.PRESERVE, schema, pages));
    }

    private static Slice writeVariants(VariantShreddingMode mode, MessageType schema, List<Page> pages)
            throws IOException
    {
        Slice file = writeParquetFile(ParquetWriterOptions.builder().setVariantShreddingMode(mode).build(), schema, ImmutableMap.of(), pages);
        ParquetMetadata metadata = MetadataReader.readFooter(new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions()), Optional.empty());
        assertThat(metadata.getBlocks().stream().mapToLong(BlockMetadata::rowCount).sum())
                .isEqualTo(pages.stream().mapToLong(Page::getPositionCount).sum());
        return file;
    }

    private static List<Optional<VariantShreddingSchema>> readShreddingSchemas(Slice file)
            throws IOException
    {
        FileMetadata metadata = MetadataReader.readFooter(new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions()), Optional.empty()).getFileMetaData();
        return metadata.getSchema().getFields().stream()
                .map(field -> findShreddingSchema(field.asGroupType()))
                .toList();
    }

    @Test
    public void testVariantMetadataFirstShortStringReadAsJson()
            throws IOException
    {
        // A short string whose length is a multiple of 4 has a value header that also passes the metadata version check,
        // so reading the fields swapped returns an empty string instead of failing
        List<Variant> values = ImmutableList.of(Variant.ofString("abcd"), Variant.ofString("abcdefgh"));

        assertThat(writeAndReadColumn(VARIANT_SCHEMA, ImmutableMap.of(), JSON, variantBlock(values)))
                .containsExactly("\"abcd\"", "\"abcdefgh\"");
    }

    @Test
    public void testVariantMetadataFirstReadAsJson()
            throws IOException
    {
        // The reader grows its batches from a single row, so the null is followed by a value in the same batch
        List<Variant> values = Arrays.asList(
                Variant.ofObject(ImmutableMap.of(Slices.utf8Slice("key"), Variant.ofString("value"))),
                null,
                Variant.ofInt(42),
                Variant.ofString("hello"));

        assertThat(writeAndReadColumn(VARIANT_SCHEMA, ImmutableMap.of(), JSON, variantBlock(values)))
                .containsExactly("{\"key\":\"value\"}", null, "42", "\"hello\"");
    }

    @Test
    public void testMalformedVariantReadAsJson()
    {
        // an array whose two elements share one value
        VariantBlockBuilder blockBuilder = (VariantBlockBuilder) VARIANT.createBlockBuilder(null, 1);
        blockBuilder.writeEntry(Slices.wrappedBuffer(new byte[] {1, 0, 0}), Slices.wrappedBuffer(new byte[] {3, 2, 0, 0, 1, 0}));

        assertThatThrownBy(() -> writeAndReadColumn(VARIANT_SCHEMA, ImmutableMap.of(), JSON, blockBuilder.build()))
                .hasCauseInstanceOf(ParquetCorruptionException.class)
                .hasRootCauseMessage("Malformed variant: array element 0 has offsets 0 to 0, values size 1");
    }

    @Test
    public void testVariantNullRoundTrip()
            throws IOException
    {
        List<Variant> values = Arrays.asList(
                Variant.ofObject(ImmutableMap.of(Slices.utf8Slice("key"), Variant.ofString("value"))),
                null,
                Variant.ofInt(42),
                Variant.ofString("hello"),
                null);

        assertThat(writeAndReadColumn(VARIANT_SCHEMA, ImmutableMap.of(), VARIANT, variantBlock(values)))
                .containsExactlyElementsOf(values);
    }

    @Test
    public void testVariantArrayNullElementRoundTrip()
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .optionalGroup().as(listType())
                .repeatedGroup()
                .optionalGroup().as(variantType(Header.VERSION))
                .required(BINARY).named("metadata")
                .required(BINARY).named("value")
                .named("element")
                .named("list")
                .named("a")
                .named("trino_schema");
        List<List<Variant>> values = Arrays.asList(
                Arrays.asList(Variant.ofInt(1), null, Variant.ofString("hello")),
                null,
                ImmutableList.of(),
                Arrays.asList(null, Variant.ofInt(2)));

        assertThat(writeAndReadColumn(schema, ImmutableMap.of(), new ArrayType(VARIANT), variantArrayBlock(values)))
                .containsExactlyElementsOf(values);
    }

    @Test
    public void testVariantArrayRequiredElementRoundTrip()
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .optionalGroup().as(listType())
                .repeatedGroup()
                .requiredGroup().as(variantType(Header.VERSION))
                .required(BINARY).named("metadata")
                .required(BINARY).named("value")
                .named("element")
                .named("list")
                .named("a")
                .named("trino_schema");
        // The reader grows its batches from a single row, so the empty and null arrays are each followed by values in the same batch
        List<List<Variant>> values = Arrays.asList(
                ImmutableList.of(Variant.ofInt(1)),
                ImmutableList.of(),
                ImmutableList.of(Variant.ofInt(2), Variant.ofString("hello")),
                null,
                ImmutableList.of(Variant.ofInt(3)));

        assertThat(writeAndReadColumn(schema, ImmutableMap.of(), new ArrayType(VARIANT), variantArrayBlock(values)))
                .containsExactlyElementsOf(values);
    }

    @Test
    public void testVariantRowFieldNullRoundTrip()
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .optionalGroup()
                .optionalGroup().as(variantType(Header.VERSION))
                .required(BINARY).named("metadata")
                .required(BINARY).named("value")
                .named("v")
                .optional(INT32).named("i")
                .named("r")
                .named("trino_schema");
        // The reader grows its batches from a single row, so the null variant and the null row are each followed by a value in the same batch
        List<List<Object>> values = Arrays.asList(
                Arrays.asList(Variant.ofInt(1), 1),
                Arrays.asList(null, 2),
                Arrays.asList(Variant.ofString("hello"), 3),
                null,
                Arrays.asList(Variant.ofInt(4), 4));

        assertThat(writeAndReadColumn(schema, ImmutableMap.of(ImmutableList.of("r", "i"), INTEGER), VARIANT_ROW_TYPE, variantRowBlock(values)))
                .containsExactlyElementsOf(values);
    }

    @Test
    public void testVariantRowRequiredFieldRoundTrip()
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .optionalGroup()
                .requiredGroup().as(variantType(Header.VERSION))
                .required(BINARY).named("metadata")
                .required(BINARY).named("value")
                .named("v")
                .optional(INT32).named("i")
                .named("r")
                .named("trino_schema");
        // The reader grows its batches from a single row, so each null row is followed by a value in the same batch
        List<List<Object>> values = Arrays.asList(
                Arrays.asList(Variant.ofInt(1), 1),
                null,
                Arrays.asList(Variant.ofString("hello"), 3),
                null,
                Arrays.asList(Variant.ofInt(4), 4));

        assertThat(writeAndReadColumn(schema, ImmutableMap.of(ImmutableList.of("r", "i"), INTEGER), VARIANT_ROW_TYPE, variantRowBlock(values)))
                .containsExactlyElementsOf(values);
    }

    @Test
    public void testVariantMapNullValueRoundTrip()
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .optionalGroup().as(mapType())
                .repeatedGroup()
                .required(BINARY).as(stringType()).named("key")
                .optionalGroup().as(variantType(Header.VERSION))
                .required(BINARY).named("metadata")
                .required(BINARY).named("value")
                .named("value")
                .named("key_value")
                .named("m")
                .named("trino_schema");
        MapType mapType = new MapType(VARCHAR, VARIANT, new TypeOperators());
        Map<String, Variant> nullValueFirst = new LinkedHashMap<>();
        nullValueFirst.put("a", null);
        nullValueFirst.put("b", Variant.ofInt(2));
        List<Map<String, Variant>> values = Arrays.asList(
                nullValueFirst,
                null,
                ImmutableMap.of(),
                ImmutableMap.of("c", Variant.ofString("hello")));
        MapBlockBuilder blockBuilder = mapType.createBlockBuilder(null, values.size());
        for (Map<String, Variant> map : values) {
            if (map == null) {
                blockBuilder.appendNull();
            }
            else {
                blockBuilder.buildEntry((keyBuilder, valueBuilder) -> map.forEach((key, value) -> {
                    VARCHAR.writeSlice(keyBuilder, Slices.utf8Slice(key));
                    writeVariant(valueBuilder, value);
                }));
            }
        }

        assertThat(writeAndReadColumn(schema, ImmutableMap.of(ImmutableList.of("m", "key_value", "key"), VARCHAR), mapType, blockBuilder.build()))
                .containsExactlyElementsOf(values);
    }

    @Test
    public void testWriteVariantLogicalType()
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .optionalGroup().as(variantType(Header.VERSION))
                .required(BINARY).named("metadata")
                .required(BINARY).named("value")
                .named("v")
                .optionalGroup()
                .optionalGroup().as(variantType(Header.VERSION))
                .required(BINARY).named("metadata")
                .required(BINARY).named("value")
                .named("v")
                .named("r")
                .named("trino_schema");
        RowBlockBuilder rowBuilder = rowType(field("v", VARIANT)).createBlockBuilder(null, 1);
        rowBuilder.buildEntry(fieldBuilders -> writeVariant(fieldBuilders.getFirst(), Variant.ofInt(42)));
        Page page = new Page(variantBlock(ImmutableList.of(Variant.ofInt(42))), rowBuilder.build());

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(ParquetWriterOptions.builder().build(), schema, ImmutableMap.of(), ImmutableList.of(page)),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());

        // Readers that infer the schema from the footer need the annotation to recognize the group as a variant
        assertThat(parquetMetadata.getParquetMetadata().getSchema())
                .filteredOn(element -> element.getName().equals("v"))
                .hasSize(2)
                .allSatisfy(element -> assertThat(element.getLogicalType()).isEqualTo(LogicalTypes.VARIANT(Header.VERSION)));
        MessageType fileSchema = parquetMetadata.getFileMetaData().getSchema();
        assertThat(fileSchema.getType("v").getLogicalTypeAnnotation()).isEqualTo(variantType(Header.VERSION));
        assertThat(fileSchema.getType("r").asGroupType().getType("v").getLogicalTypeAnnotation()).isEqualTo(variantType(Header.VERSION));
    }

    private static Block variantBlock(List<Variant> values)
    {
        BlockBuilder blockBuilder = VARIANT.createBlockBuilder(null, values.size());
        values.forEach(value -> writeVariant(blockBuilder, value));
        return blockBuilder.build();
    }

    private static Block variantArrayBlock(List<List<Variant>> values)
    {
        ArrayBlockBuilder blockBuilder = new ArrayType(VARIANT).createBlockBuilder(null, values.size());
        for (List<Variant> array : values) {
            if (array == null) {
                blockBuilder.appendNull();
            }
            else {
                blockBuilder.buildEntry(elementBuilder -> array.forEach(element -> writeVariant(elementBuilder, element)));
            }
        }
        return blockBuilder.build();
    }

    private static Block variantRowBlock(List<List<Object>> values)
    {
        RowBlockBuilder blockBuilder = VARIANT_ROW_TYPE.createBlockBuilder(null, values.size());
        for (List<Object> row : values) {
            if (row == null) {
                blockBuilder.appendNull();
            }
            else {
                blockBuilder.buildEntry(fieldBuilders -> {
                    writeVariant(fieldBuilders.get(0), (Variant) row.get(0));
                    INTEGER.writeLong(fieldBuilders.get(1), (Integer) row.get(1));
                });
            }
        }
        return blockBuilder.build();
    }

    private static void writeVariant(BlockBuilder blockBuilder, Variant value)
    {
        if (value == null) {
            blockBuilder.appendNull();
        }
        else {
            VARIANT.writeObject(blockBuilder, value);
        }
    }

    private static List<Object> writeAndReadColumn(MessageType schema, Map<List<String>, Type> primitiveTypes, Type type, Block block)
            throws IOException
    {
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(ParquetWriterOptions.builder().build(), schema, primitiveTypes, ImmutableList.of(new Page(block))),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        String columnName = getOnlyElement(schema.getFields()).getName();
        List<Object> values = new ArrayList<>();
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, ImmutableList.of(type), ImmutableList.of(columnName))) {
            SourcePage page;
            while ((page = reader.nextPage()) != null) {
                Block readBlock = page.getBlock(0);
                for (int position = 0; position < page.getPositionCount(); position++) {
                    values.add(type.getObjectValue(readBlock, position));
                }
            }
        }
        return values;
    }

    private static List<Int128> longDecimalBoundaryValues(int precision)
    {
        BigInteger max = BigInteger.TEN.pow(precision).subtract(BigInteger.ONE);
        return Stream.of(
                        BigInteger.ZERO,
                        BigInteger.ONE,
                        BigInteger.ONE.negate(),
                        max,
                        max.negate(),
                        max.shiftRight(1),
                        max.shiftRight(1).negate(),
                        BigInteger.valueOf(Long.MAX_VALUE).min(max),
                        BigInteger.valueOf(Long.MIN_VALUE).max(max.negate()),
                        BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE).min(max))
                .map(Int128::valueOf)
                .collect(toImmutableList());
    }

    @Test
    public void testTimestampNanosRange()
            throws IOException
    {
        // The smallest value is not a multiple of a microsecond or a millisecond
        BlockBuilder timestamps = TIMESTAMP_NANOS.createFixedSizeBlockBuilder(2);
        BlockBuilder timestampsWithTimeZone = TIMESTAMP_TZ_NANOS.createFixedSizeBlockBuilder(2);
        for (long epochNanos : new long[] {Long.MIN_VALUE, Long.MAX_VALUE}) {
            TIMESTAMP_NANOS.writeObject(timestamps, new LongTimestamp(
                    floorDiv(epochNanos, NANOSECONDS_PER_MICROSECOND),
                    floorMod(epochNanos, NANOSECONDS_PER_MICROSECOND) * PICOSECONDS_PER_NANOSECOND));
            TIMESTAMP_TZ_NANOS.writeObject(timestampsWithTimeZone, LongTimestampWithTimeZone.fromEpochMillisAndFraction(
                    floorDiv(epochNanos, NANOSECONDS_PER_MILLISECOND),
                    floorMod(epochNanos, NANOSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_NANOSECOND,
                    UTC_KEY));
        }

        Page input = new Page(timestamps.build(), timestampsWithTimeZone.build());
        List<Type> types = ImmutableList.of(TIMESTAMP_NANOS, TIMESTAMP_TZ_NANOS);
        List<String> columnNames = ImmutableList.of("timestamp", "timestamp_tz");
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(ParquetWriterOptions.builder().build(), types, columnNames, ImmutableList.of(input)),
                ParquetReaderOptions.defaultOptions());
        int row = 0;
        try (ParquetReader reader = createParquetReader(dataSource, MetadataReader.readFooter(dataSource, Optional.empty()), types, columnNames)) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                for (int position = 0; position < page.getPositionCount(); position++) {
                    for (int channel = 0; channel < types.size(); channel++) {
                        assertThat(types.get(channel).getObjectValue(page.getBlock(channel), position))
                                .isEqualTo(types.get(channel).getObjectValue(input.getBlock(channel), row));
                    }
                    row++;
                }
            }
        }
        assertThat(row).isEqualTo(2);

        // One nanosecond below the smallest value, and one above the largest
        assertTimestampOutOfRange(TIMESTAMP_NANOS, new LongTimestamp(floorDiv(Long.MIN_VALUE, NANOSECONDS_PER_MICROSECOND), 191 * PICOSECONDS_PER_NANOSECOND));
        assertTimestampOutOfRange(TIMESTAMP_NANOS, new LongTimestamp(floorDiv(Long.MAX_VALUE, NANOSECONDS_PER_MICROSECOND), 808 * PICOSECONDS_PER_NANOSECOND));
        assertTimestampOutOfRange(TIMESTAMP_TZ_NANOS, LongTimestampWithTimeZone.fromEpochMillisAndFraction(floorDiv(Long.MIN_VALUE, NANOSECONDS_PER_MILLISECOND), 224_191 * PICOSECONDS_PER_NANOSECOND, UTC_KEY));
        assertTimestampOutOfRange(TIMESTAMP_TZ_NANOS, LongTimestampWithTimeZone.fromEpochMillisAndFraction(floorDiv(Long.MAX_VALUE, NANOSECONDS_PER_MILLISECOND), 775_808 * PICOSECONDS_PER_NANOSECOND, UTC_KEY));
    }

    private static void assertTimestampOutOfRange(Type type, Object value)
    {
        Page page = new Page(writeNativeValue(type, value));
        assertThatThrownBy(() -> writeParquetFile(ParquetWriterOptions.builder().build(), ImmutableList.of(type), ImmutableList.of("timestamp"), ImmutableList.of(page)))
                .isInstanceOf(ArithmeticException.class);
    }

    @ParameterizedTest
    @MethodSource("timestampTzRoundTripParams")
    public void testTimestampTzRoundTrip(TimestampWithTimeZoneType type, LogicalTypeAnnotation.TimeUnit expectedTimeUnit)
            throws IOException
    {
        List<Object> values = generateTimestampTzValues(type, 1_000);
        List<String> columnNames = ImmutableList.of("timestamp_tz");
        List<Type> types = ImmutableList.of(type);

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().build(),
                        types,
                        columnNames,
                        generateInputPages(types, 100, values)),
                ParquetReaderOptions.defaultOptions());

        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());

        PrimitiveType parquetType = parquetMetadata.getFileMetaData().getSchema().getType(0).asPrimitiveType();
        assertThat(parquetType.getLogicalTypeAnnotation())
                .isEqualTo(LogicalTypeAnnotation.timestampType(true, expectedTimeUnit));

        ImmutableList.Builder<Object> readBackBuilder = ImmutableList.builder();
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, types, columnNames)) {
            SourcePage page;
            while ((page = reader.nextPage()) != null) {
                Block block = page.getBlock(0);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    readBackBuilder.add(readTimestampTzValue(type, block, i));
                }
            }
        }
        assertThat(readBackBuilder.build()).isEqualTo(values);
    }

    public static Stream<Arguments> timestampTzRoundTripParams()
    {
        return Stream.of(
                Arguments.of(TIMESTAMP_TZ_MILLIS, LogicalTypeAnnotation.TimeUnit.MILLIS),
                Arguments.of(TIMESTAMP_TZ_MICROS, LogicalTypeAnnotation.TimeUnit.MICROS),
                Arguments.of(TIMESTAMP_TZ_NANOS, LogicalTypeAnnotation.TimeUnit.NANOS));
    }

    private static List<Object> generateTimestampTzValues(TimestampWithTimeZoneType type, int count)
    {
        return LongStream.range(0, count)
                .mapToObj(i -> {
                    if (type.isShort()) {
                        return packDateTimeWithZone(i, UTC_KEY);
                    }
                    int picosOfMilli;
                    if (type.getPrecision() <= 6) {
                        picosOfMilli = (int) ((i % MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND);
                    }
                    else {
                        picosOfMilli = (int) ((i % NANOSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_NANOSECOND);
                    }
                    return LongTimestampWithTimeZone.fromEpochMillisAndFraction(i, picosOfMilli, UTC_KEY);
                })
                .collect(toImmutableList());
    }

    private static Object readTimestampTzValue(TimestampWithTimeZoneType type, Block block, int position)
    {
        if (type.isShort()) {
            return type.getLong(block, position);
        }
        return type.getObject(block, position);
    }

    public static Stream<Arguments> testWriteBloomFiltersParams()
    {
        int size = 2000;
        Random random = new Random(42);
        return Stream.of(
                Arguments.of(INTEGER, shuffle(random, size)),
                Arguments.of(BIGINT, shuffle(random, size)),
                Arguments.of(REAL, shuffle(random, size).stream().map(x -> (long) floatToRawIntBits((float) x)).toList()),
                Arguments.of(DOUBLE, shuffle(random, size).stream().map(Long::doubleValue).toList()),
                Arguments.of(VARBINARY, shuffle(random, size).stream().map(i -> Slices.utf8Slice(i.toString())).toList()),
                Arguments.of(VARCHAR, shuffle(random, size).stream().map(i -> Slices.utf8Slice(i.toString())).toList()),
                // This should be UUID, but we can only read, not write UUID natively
                Arguments.of(VARBINARY, shuffle(random, size).stream().map(i -> javaUuidToTrinoUuid(new UUID(i, i))).toList()));
    }

    private static List<Long> shuffle(Random random, int size)
    {
        List<Long> shuffledData = LongStream.range(0, size).boxed().collect(toList());
        Collections.shuffle(shuffledData, random);
        return shuffledData;
    }

    private static Page repeatedVarcharPage(int positionCount, int valueSize)
    {
        Slice value = Slices.utf8Slice("x".repeat(valueSize));
        BlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, positionCount);
        for (int position = 0; position < positionCount; position++) {
            VARCHAR.writeSlice(blockBuilder, value);
        }
        return new Page(blockBuilder.build());
    }

    private static Page mixedVarcharPage(int positionCount, int columnCount)
    {
        Block[] blocks = new Block[columnCount];
        String payload = "x".repeat(256);
        for (int column = 0; column < columnCount; column++) {
            BlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, positionCount);
            for (int position = 0; position < positionCount; position++) {
                String value = column == 0
                        ? "payload-%s-%s".formatted(position % 4096, payload)
                        : "dimension-%s-%s".formatted(column, position % 32);
                VARCHAR.writeSlice(blockBuilder, Slices.utf8Slice(value));
            }
            blocks[column] = blockBuilder.build();
        }
        return new Page(blocks);
    }

    private static Page dictionaryVarbinaryPage(int positionCount, int dictionarySize, int valueSize, boolean compressible)
    {
        return new Page(dictionaryVarbinaryBlock(positionCount, dictionarySize, valueSize, compressible));
    }

    private static Block dictionaryVarbinaryBlock(int positionCount, int dictionarySize, int valueSize, boolean compressible)
    {
        Random random = new Random(42);
        Slice[] dictionary = new Slice[dictionarySize];
        for (int index = 0; index < dictionarySize; index++) {
            byte[] bytes = new byte[valueSize];
            if (compressible) {
                Arrays.fill(bytes, (byte) 'x');
            }
            else {
                random.nextBytes(bytes);
            }
            bytes[0] = (byte) (index >>> 24);
            bytes[1] = (byte) (index >>> 16);
            bytes[2] = (byte) (index >>> 8);
            bytes[3] = (byte) index;
            dictionary[index] = Slices.wrappedBuffer(bytes);
        }

        BlockBuilder blockBuilder = VARBINARY.createBlockBuilder(null, positionCount);
        for (int position = 0; position < positionCount; position++) {
            VARBINARY.writeSlice(blockBuilder, dictionary[position % dictionarySize]);
        }
        return blockBuilder.build();
    }

    private static Block compressibleUniqueVarbinaryBlock(int positionCount, int valueSize)
    {
        byte[] bytes = new byte[valueSize];
        Arrays.fill(bytes, (byte) 'x');
        BlockBuilder blockBuilder = VARBINARY.createBlockBuilder(null, positionCount);
        for (int position = 0; position < positionCount; position++) {
            bytes[0] = (byte) (position >>> 24);
            bytes[1] = (byte) (position >>> 16);
            bytes[2] = (byte) (position >>> 8);
            bytes[3] = (byte) position;
            VARBINARY.writeSlice(blockBuilder, Slices.wrappedBuffer(bytes));
        }
        return blockBuilder.build();
    }

    private static List<BlockMetadata> writeParquetAndReadRowGroups(ParquetWriterOptions writerOptions, List<Type> types, List<String> columnNames, List<Page> inputPages)
            throws IOException
    {
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        writerOptions,
                        types,
                        columnNames,
                        inputPages),
                ParquetReaderOptions.defaultOptions());
        return MetadataReader.readFooter(dataSource, Optional.empty()).getBlocks();
    }
}
