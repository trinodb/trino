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
package io.trino.parquet.crypto;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.ParquetWriteValidation.ParquetWriteValidationBuilder;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.reader.TestingParquetDataSource;
import io.trino.parquet.writer.ParquetSchemaConverter;
import io.trino.parquet.writer.ParquetWriter;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.HadoopReadOptions;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.EncodingStats;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.LongStream;

import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRandomBlockForType;
import static io.trino.block.BlockAssertions.createRandomLongsBlock;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.ParquetTestUtils.createParquetWriter;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.parquet.writer.ParquetWriter.ENCRYPTED_MAGIC;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.RowType.field;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.parquet.format.CompressionCodec.SNAPPY;
import static org.apache.parquet.format.CompressionCodec.UNCOMPRESSED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public final class TestParquetWriterEncryption
{
    private static final int ROW_COUNT = 20_000;

    private static final List<String> COLUMN_NAMES = ImmutableList.of("id", "bucket", "value");
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, BIGINT, BIGINT);
    // id is unique and even, bucket is dictionary encoded, value has nulls
    private static final Page INPUT_PAGE = new Page(
            createLongsBlock(LongStream.range(0, ROW_COUNT).map(id -> 2 * id).boxed().toList()),
            createRandomLongsBlock(ROW_COUNT, 10),
            createRandomLongsBlock(ROW_COUNT, 0.1f));
    private static final List<List<Object>> INPUT_ROWS = toObjectValues(TYPES, INPUT_PAGE);

    private static final List<String> NESTED_COLUMN_NAMES = ImmutableList.of("row", "array", "map");
    private static final List<Type> NESTED_TYPES = ImmutableList.of(
            RowType.rowType(field("a", BIGINT), field("b", BIGINT)),
            new ArrayType(BIGINT),
            new MapType(BIGINT, BIGINT, new TypeOperators()));
    private static final Page NESTED_INPUT_PAGE = new Page(NESTED_TYPES.stream()
            .map(type -> createRandomBlockForType(type, ROW_COUNT, 0.1f))
            .toArray(Block[]::new));

    private static final byte[] FOOTER_KEY = "footKeyIs16Byte?".getBytes(UTF_8);
    private static final byte[] AAD_PREFIX = "table/data/file.parquet".getBytes(UTF_8);
    private static final FileDecryptionProperties DECRYPTION_PROPERTIES = FileDecryptionProperties.builder()
            .withFooterKey(FOOTER_KEY)
            .withAadPrefix(AAD_PREFIX)
            .build();
    private static final org.apache.parquet.crypto.FileDecryptionProperties PARQUET_MR_DECRYPTION_PROPERTIES = org.apache.parquet.crypto.FileDecryptionProperties.builder()
            .withFooterKey(FOOTER_KEY)
            .withAADPrefix(AAD_PREFIX)
            .build();

    @Test
    void testEncryptedMagic()
            throws IOException
    {
        Slice file = writeFile(writerOptions().build());

        assertThat(file.slice(0, ENCRYPTED_MAGIC.length())).isEqualTo(ENCRYPTED_MAGIC);
        assertThat(file.slice(file.length() - ENCRYPTED_MAGIC.length(), ENCRYPTED_MAGIC.length())).isEqualTo(ENCRYPTED_MAGIC);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testValidate(boolean withAadPrefix)
            throws IOException
    {
        FileEncryptionProperties encryptionProperties = withAadPrefix
                ? new FileEncryptionProperties(FOOTER_KEY, AAD_PREFIX)
                : new FileEncryptionProperties(FOOTER_KEY);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ParquetSchemaConverter schemaConverter = new ParquetSchemaConverter(TYPES, COLUMN_NAMES, false, false);
        ParquetWriter writer = new ParquetWriter(
                output,
                schemaConverter.getMessageType(),
                schemaConverter.getPrimitiveTypes(),
                writerOptions()
                        .setFileEncryptionProperties(encryptionProperties)
                        .build(),
                SNAPPY,
                "test-version",
                Optional.of(DateTimeZone.getDefault()),
                Optional.of(new ParquetWriteValidationBuilder(TYPES, COLUMN_NAMES)));
        try (writer) {
            writer.write(INPUT_PAGE);
        }

        writer.validate(new TestingParquetDataSource(wrappedBuffer(output.toByteArray()), ParquetReaderOptions.defaultOptions()));
    }

    @Test
    void testWrongKeyFails()
            throws IOException
    {
        Slice file = writeFile(writerOptions().build());
        ParquetDataSource dataSource = new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions());
        FileDecryptionProperties wrongKey = FileDecryptionProperties.builder()
                .withFooterKey("wrongKeyIs16Byte".getBytes(UTF_8))
                .withAadPrefix(AAD_PREFIX)
                .build();

        assertThatThrownBy(() -> MetadataReader.readFooter(dataSource, Optional.of(wrongKey)))
                .hasMessageContaining("GCM tag check failed");
    }

    @Test
    void testRowGroupOrdinalLimit()
    {
        assertThatThrownBy(() -> writeParquetFile(
                writerOptions()
                        .setMaxRowGroupRowCount(1)
                        .build(),
                TYPES,
                COLUMN_NAMES,
                ImmutableList.of(INPUT_PAGE, INPUT_PAGE)))
                .isInstanceOf(ParquetCryptoException.class)
                .hasMessage("Parquet cryptographic error. Encrypted parquet files can't have more than 32767 row groups: 32768");
    }

    @Test
    void testPageOrdinalLimit()
    {
        // One row per page, all in one row group
        assertThatThrownBy(() -> writeParquetFile(
                writerOptions()
                        .setMaxBlockSize(DataSize.of(1, GIGABYTE))
                        .setBatchSize(1)
                        .setMaxPageValueCount(1)
                        .build(),
                TYPES,
                COLUMN_NAMES,
                ImmutableList.of(INPUT_PAGE, INPUT_PAGE)))
                .isInstanceOf(ParquetCryptoException.class)
                .hasMessage("Parquet cryptographic error. Encrypted parquet files can't have more than 32767 pages per chunk: 32768");
    }

    @Test
    void testInputSpansRowGroupsAndDictionaryPages()
            throws IOException
    {
        Slice file = writeFile(writerOptions().build());
        ParquetDataSource dataSource = new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions());
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.of(DECRYPTION_PROPERTIES));

        assertThat(metadata.getBlocks()).hasSizeGreaterThan(1);
        assertThat(metadata.getBlocks().getFirst().columns().get(1).getEncodingStats().hasDictionaryPages()).isTrue();
        EncodingStats encodingStats = metadata.getBlocks().getFirst().columns().getFirst().getEncodingStats();
        assertThat(encodingStats.getDataEncodings().stream().mapToInt(encodingStats::getNumDataPagesEncodedAs).sum()).isGreaterThan(1);
    }

    @Test
    void testRoundTrip(@TempDir Path directory)
            throws IOException
    {
        Slice file = writeFile(writerOptions().build());

        assertThat(readRows(file, DECRYPTION_PROPERTIES, TupleDomain.all())).isEqualTo(INPUT_ROWS);
        assertThat(readRowsWithParquetMr(file, directory, PARQUET_MR_DECRYPTION_PROPERTIES)).isEqualTo(INPUT_ROWS);
    }

    @Test
    void testUncompressed(@TempDir Path directory)
            throws IOException
    {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try (ParquetWriter writer = createParquetWriter(output, writerOptions().build(), TYPES, COLUMN_NAMES, UNCOMPRESSED)) {
            writer.write(INPUT_PAGE);
        }

        Slice file = wrappedBuffer(output.toByteArray());

        assertThat(readRows(file, DECRYPTION_PROPERTIES, TupleDomain.all())).isEqualTo(INPUT_ROWS);
        assertThat(readRowsWithParquetMr(file, directory, PARQUET_MR_DECRYPTION_PROPERTIES)).isEqualTo(INPUT_ROWS);
    }

    @Test
    void testEmptyFile(@TempDir Path directory)
            throws IOException
    {
        Slice file = writeParquetFile(writerOptions().build(), TYPES, COLUMN_NAMES, ImmutableList.of());

        assertThat(readRows(file, DECRYPTION_PROPERTIES, TupleDomain.all())).isEmpty();
        assertThat(readRowsWithParquetMr(file, directory, PARQUET_MR_DECRYPTION_PROPERTIES)).isEmpty();
    }

    @Test
    void testWithoutAadPrefix(@TempDir Path directory)
            throws IOException
    {
        Slice file = writeFile(writerOptions()
                .setFileEncryptionProperties(new FileEncryptionProperties(FOOTER_KEY))
                .build());

        FileDecryptionProperties decryptionProperties = FileDecryptionProperties.builder()
                .withFooterKey(FOOTER_KEY)
                .build();
        org.apache.parquet.crypto.FileDecryptionProperties parquetMrDecryptionProperties = org.apache.parquet.crypto.FileDecryptionProperties.builder()
                .withFooterKey(FOOTER_KEY)
                .build();

        assertThat(readRows(file, decryptionProperties, TupleDomain.all())).isEqualTo(INPUT_ROWS);
        assertThat(readRowsWithParquetMr(file, directory, parquetMrDecryptionProperties)).isEqualTo(INPUT_ROWS);
    }

    @ParameterizedTest
    @ValueSource(ints = {24, 32})
    void testKeyLength(int keyLength, @TempDir Path directory)
            throws IOException
    {
        byte[] footerKey = Arrays.copyOf("footKeyIs32BytesfootKeyIs32Bytes".getBytes(UTF_8), keyLength);
        Slice file = writeFile(writerOptions()
                .setFileEncryptionProperties(new FileEncryptionProperties(footerKey, AAD_PREFIX))
                .build());

        FileDecryptionProperties decryptionProperties = FileDecryptionProperties.builder()
                .withFooterKey(footerKey)
                .withAadPrefix(AAD_PREFIX)
                .build();
        org.apache.parquet.crypto.FileDecryptionProperties parquetMrDecryptionProperties = org.apache.parquet.crypto.FileDecryptionProperties.builder()
                .withFooterKey(footerKey)
                .withAADPrefix(AAD_PREFIX)
                .build();

        assertThat(readRows(file, decryptionProperties, TupleDomain.all())).isEqualTo(INPUT_ROWS);
        assertThat(readRowsWithParquetMr(file, directory, parquetMrDecryptionProperties)).isEqualTo(INPUT_ROWS);
    }

    @Test
    void testFooterKeyMetadata(@TempDir Path directory)
            throws IOException
    {
        byte[] footerKeyMetadata = "footer-key-id".getBytes(UTF_8);
        Slice file = writeFile(writerOptions()
                .setFileEncryptionProperties(new FileEncryptionProperties(FOOTER_KEY, Optional.of(AAD_PREFIX), Optional.of(footerKeyMetadata)))
                .build());

        org.apache.parquet.crypto.FileDecryptionProperties decryptionProperties = org.apache.parquet.crypto.FileDecryptionProperties.builder()
                .withKeyRetriever(keyMetadata -> {
                    assertThat(keyMetadata).isEqualTo(footerKeyMetadata);
                    return FOOTER_KEY;
                })
                .withAADPrefix(AAD_PREFIX)
                .build();
        assertThat(readRowsWithParquetMr(file, directory, decryptionProperties)).isEqualTo(INPUT_ROWS);
    }

    @Test
    void testBloomFilter(@TempDir Path directory)
            throws IOException
    {
        Slice file = writeFile(writerOptions()
                .setBloomFilterColumns(ImmutableSet.of("id"))
                .build());

        // Odd ids are never written, so only the Bloom filters can exclude them
        assertThat(readRows(file, DECRYPTION_PROPERTIES, TupleDomain.withColumnDomains(ImmutableMap.of("id", singleValue(BIGINT, 101L))))).isEmpty();
        assertThat(readRows(file, DECRYPTION_PROPERTIES, TupleDomain.withColumnDomains(ImmutableMap.of("id", singleValue(BIGINT, 100L)))))
                .contains(INPUT_ROWS.get(50));

        Path path = Files.write(directory.resolve("encrypted.parquet"), file.getBytes());
        ParquetReadOptions readOptions = HadoopReadOptions.builder(new Configuration())
                .withDecryption(PARQUET_MR_DECRYPTION_PROPERTIES)
                .build();
        try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(path.toUri()), new Configuration()), readOptions)) {
            List<BloomFilter> bloomFilters = new ArrayList<>();
            for (BlockMetaData block : reader.getRowGroups()) {
                bloomFilters.add(reader.readBloomFilter(block.getColumns().getFirst()));
            }
            assertThat(bloomFilters).noneMatch(bloomFilter -> bloomFilter.findHash(bloomFilter.hash(101L)));
            assertThat(bloomFilters).anyMatch(bloomFilter -> bloomFilter.findHash(bloomFilter.hash(100L)));
        }
    }

    @Test
    void testNestedColumns(@TempDir Path directory)
            throws IOException
    {
        Slice file = writeParquetFile(writerOptions().build(), NESTED_TYPES, NESTED_COLUMN_NAMES, ImmutableList.of(NESTED_INPUT_PAGE));

        assertThat(readRows(file, DECRYPTION_PROPERTIES, NESTED_TYPES, NESTED_COLUMN_NAMES, TupleDomain.all()))
                .isEqualTo(toObjectValues(NESTED_TYPES, NESTED_INPUT_PAGE));

        // parquet-mr fails on any page with a wrong key or AAD, so reading every row verifies them all
        Path path = Files.write(directory.resolve("encrypted.parquet"), file.getBytes());
        long rowCount = 0;
        try (org.apache.parquet.hadoop.ParquetReader<Group> reader = org.apache.parquet.hadoop.ParquetReader.builder(new GroupReadSupport(), new org.apache.hadoop.fs.Path(path.toUri()))
                .withDecryption(PARQUET_MR_DECRYPTION_PROPERTIES)
                .build()) {
            while (reader.read() != null) {
                rowCount++;
            }
        }
        assertThat(rowCount).isEqualTo(ROW_COUNT);
    }

    private static ParquetWriterOptions.Builder writerOptions()
    {
        return ParquetWriterOptions.builder()
                // Small row groups and pages so the file has several of each
                .setMaxBlockSize(DataSize.of(32, KILOBYTE))
                .setMaxPageSize(DataSize.of(4, KILOBYTE))
                .setFileEncryptionProperties(new FileEncryptionProperties(FOOTER_KEY, AAD_PREFIX));
    }

    private static Slice writeFile(ParquetWriterOptions writerOptions)
            throws IOException
    {
        return writeParquetFile(writerOptions, TYPES, COLUMN_NAMES, ImmutableList.of(INPUT_PAGE));
    }

    private static List<List<Object>> toObjectValues(List<Type> types, Page page)
    {
        List<List<Object>> rows = new ArrayList<>();
        for (int position = 0; position < page.getPositionCount(); position++) {
            List<Object> row = new ArrayList<>();
            for (int channel = 0; channel < types.size(); channel++) {
                row.add(types.get(channel).getObjectValue(page.getBlock(channel), position));
            }
            rows.add(row);
        }
        return rows;
    }

    private static List<List<Object>> readRows(Slice file, FileDecryptionProperties decryptionProperties, TupleDomain<String> predicate)
            throws IOException
    {
        return readRows(file, decryptionProperties, TYPES, COLUMN_NAMES, predicate);
    }

    private static List<List<Object>> readRows(Slice file, FileDecryptionProperties decryptionProperties, List<Type> types, List<String> columnNames, TupleDomain<String> predicate)
            throws IOException
    {
        ParquetDataSource dataSource = new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions());
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.of(decryptionProperties));
        List<List<Object>> rows = new ArrayList<>();
        try (ParquetReader reader = createParquetReader(dataSource, metadata, ParquetReaderOptions.defaultOptions(), newSimpleAggregatedMemoryContext(), types, columnNames, predicate)) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                rows.addAll(toObjectValues(types, page.getPage()));
            }
        }
        return rows;
    }

    private static List<List<Object>> readRowsWithParquetMr(Slice file, Path directory, org.apache.parquet.crypto.FileDecryptionProperties decryptionProperties)
            throws IOException
    {
        Path path = Files.write(directory.resolve("encrypted.parquet"), file.getBytes());
        List<List<Object>> rows = new ArrayList<>();
        try (org.apache.parquet.hadoop.ParquetReader<Group> reader = org.apache.parquet.hadoop.ParquetReader.builder(new GroupReadSupport(), new org.apache.hadoop.fs.Path(path.toUri()))
                .withDecryption(decryptionProperties)
                .build()) {
            for (Group group = reader.read(); group != null; group = reader.read()) {
                List<Object> row = new ArrayList<>();
                for (String columnName : COLUMN_NAMES) {
                    row.add(group.getFieldRepetitionCount(columnName) == 0 ? null : group.getLong(columnName, 0));
                }
                rows.add(row);
            }
        }
        return rows;
    }
}
