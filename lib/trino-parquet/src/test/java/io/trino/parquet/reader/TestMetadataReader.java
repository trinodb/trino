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

import com.google.common.io.BaseEncoding;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.ParquetMetadata;
import org.apache.parquet.column.statistics.BinaryStatistics;
import org.apache.parquet.column.statistics.DoubleStatistics;
import org.apache.parquet.column.statistics.FloatStatistics;
import org.apache.parquet.column.statistics.IntStatistics;
import org.apache.parquet.column.statistics.LongStatistics;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.format.ConvertedType;
import org.apache.parquet.format.FieldRepetitionType;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.LogicalType;
import org.apache.parquet.format.SchemaElement;
import org.apache.parquet.format.Statistics;
import org.apache.parquet.format.Type;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.ColumnOrder;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.Slices.wrappedBuffer;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.parquet.format.Util.writeFileMetaData;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.DOUBLE;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestMetadataReader
{
    private static final Optional<String> NO_CREATED_BY = Optional.empty();

    // com.twitter:parquet-hadoop:jar:1.6.0, parquet.Version.FULL_VERSION
    // The value of this field depends on packaging, so this is the actual value as written by Presto [0.168, 0.214)
    private static final Optional<String> PARQUET_MR = Optional.of("parquet-mr");

    // org.apache.parquet:parquet-common:jar:1.8.1, org.apache.parquet.Version.FULL_VERSION
    // Used by Presto [0.215, 303)
    private static final Optional<String> PARQUET_MR_1_8 = Optional.of("parquet-mr version 1.8.1 (build 4aba4dae7bb0d4edbcf7923ae1339f28fd3f7fcf)");

    // org.apache.parquet:parquet-common:jar:1.10.1, org.apache.parquet.Version.FULL_VERSION
    // Used by Presto [305, ?)
    private static final Optional<String> PARQUET_MR_1_10 = Optional.of("parquet-mr version 1.10.1 (build a89df8f9932b6ef6633d06069e50c9b7970bebd1)");

    @Test
    public void testUnrecognizedLogicalType()
            throws IOException
    {
        // Thrift leaves the union unset when the writer uses a newer logical type.
        List<SchemaElement> schema = List.of(
                new SchemaElement("root").setNum_children(2),
                new SchemaElement("future")
                        .setType(Type.INT32)
                        .setRepetition_type(FieldRepetitionType.OPTIONAL)
                        .setConverted_type(ConvertedType.DATE)
                        .setLogicalType(new LogicalType()),
                new SchemaElement("legacy_date")
                        .setType(Type.INT32)
                        .setRepetition_type(FieldRepetitionType.OPTIONAL)
                        .setConverted_type(ConvertedType.DATE));
        ParquetMetadata metadata = new ParquetMetadata(new FileMetaData(1, schema, 0, List.of()), new ParquetDataSourceId("test"), Optional.empty(), Optional.empty());

        PrimitiveType column = metadata.getFileMetaData().getSchema().getType("future").asPrimitiveType();
        assertThat(column.getPrimitiveTypeName()).isEqualTo(INT32);
        assertThat(column.getLogicalTypeAnnotation()).isNull();
        assertThat(column.columnOrder()).isEqualTo(ColumnOrder.undefined());
        assertThat(metadata.getFileMetaData().getSchema().getType("legacy_date").getLogicalTypeAnnotation()).isEqualTo(LogicalTypeAnnotation.dateType());
    }

    @Test
    public void testTruncatedFooter()
            throws IOException
    {
        FileMetaData fileMetaData = new FileMetaData(1, List.of(new SchemaElement("root")), 0, List.of()).setCreated_by("x".repeat(100));
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        writeFileMetaData(fileMetaData, output);
        byte[] metadata = output.toByteArray();

        for (int metadataLength = 1; metadataLength < metadata.length; metadataLength++) {
            Slice footer = Slices.allocate(metadataLength + Integer.BYTES + 4);
            footer.setBytes(0, metadata, 0, metadataLength);
            footer.setInt(metadataLength, metadataLength);
            footer.setBytes(metadataLength + Integer.BYTES, Slices.utf8Slice("PAR1"));

            assertThatThrownBy(() -> MetadataReader.parseFooter(new ParquetDataSourceId("test"), 4 + footer.length(), footer, Optional.empty(), Optional.empty()))
                    .isInstanceOf(IOException.class)
                    .hasMessage("Cannot read Parquet file metadata: Truncated Parquet footer");
        }
    }

    /// Column names are not case-sensitive in Trino, but the keys of the objects in a shredded variant are.
    @Test
    public void testCaseOfColumnNames(@TempDir Path directory)
            throws IOException
    {
        MessageType schema = MessageTypeParser.parseMessageType(
                """
                message schema {
                  optional group Annotated (VARIANT(1)) { optional binary metadata; optional group typed_value { optional group UserId { optional int32 typed_value; } } }
                  optional group NotAnnotated { optional group typed_value { optional group UserId { optional int32 typed_value; } } optional binary metadata; optional binary value; }
                  optional group OtherType { optional binary metadata (STRING); optional group typed_value { optional int32 UserId; } }
                  optional group OtherName { optional binary metadata; optional binary Value; optional group typed_value { optional int32 UserId; } }
                }
                """);
        MessageType expectedSchema = MessageTypeParser.parseMessageType(
                """
                message schema {
                  optional group annotated (VARIANT(1)) { optional binary metadata; optional group typed_value { optional group UserId { optional int32 typed_value; } } }
                  optional group notannotated { optional group typed_value { optional group UserId { optional int32 typed_value; } } optional binary metadata; optional binary value; }
                  optional group othertype { optional binary metadata (STRING); optional group typed_value { optional int32 userid; } }
                  optional group othername { optional binary metadata; optional binary value; optional group typed_value { optional int32 userid; } }
                }
                """);
        Path file = directory.resolve("file.parquet");
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file)).withType(schema).build()) {
            writer.write(new SimpleGroup(schema));
        }

        ParquetMetadata metadata = MetadataReader.readFooter(new TestingParquetDataSource(wrappedBuffer(Files.readAllBytes(file)), ParquetReaderOptions.defaultOptions()), Optional.empty());
        assertThat(metadata.getFileMetaData().getSchema()).isEqualTo(expectedSchema);
        assertThat(getOnlyElement(metadata.getBlocks()).columns().stream().map(column -> column.getPath().toArray()))
                .containsExactlyElementsOf(expectedSchema.getPaths());
    }

    @Test
    public void testBenchmarkParquetFooterParsing()
            throws IOException
    {
        BenchmarkParquetFooterParsing benchmark = new BenchmarkParquetFooterParsing();
        benchmark.rowGroups = 2;
        benchmark.setup();
        assertThat(benchmark.parseFooter().getBlocks()).hasSize(2);
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadStatsInt32(Optional<String> fileCreatedBy)
    {
        Statistics statistics = new Statistics();
        statistics.setNull_count(13);
        statistics.setMin(fromHex("F6FFFFFF"));
        statistics.setMax(fromHex("3AA40000"));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), new PrimitiveType(OPTIONAL, INT32, "Test column")))
                .isInstanceOfSatisfying(IntStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isTrue();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);

                    assertThat(columnStatistics.getMin()).isEqualTo(-10);
                    assertThat(columnStatistics.getMax()).isEqualTo(42042);
                    assertThat(columnStatistics.genericGetMin()).isEqualTo((Integer) (int) -10);
                    assertThat(columnStatistics.genericGetMax()).isEqualTo((Integer) 42042);
                });
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadStatsInt64(Optional<String> fileCreatedBy)
    {
        Statistics statistics = new Statistics();
        statistics.setNull_count(13);
        statistics.setMin(fromHex("F6FFFFFFFFFFFFFF"));
        statistics.setMax(fromHex("3AA4000000000000"));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), new PrimitiveType(OPTIONAL, INT64, "Test column")))
                .isInstanceOfSatisfying(LongStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isTrue();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);

                    assertThat(columnStatistics.getMin()).isEqualTo(-10);
                    assertThat(columnStatistics.getMax()).isEqualTo(42042);
                    assertThat(columnStatistics.genericGetMin()).isEqualTo((Long) (long) -10L);
                    assertThat(columnStatistics.genericGetMax()).isEqualTo((Long) 42042L);
                });
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadStatsFloat(Optional<String> fileCreatedBy)
    {
        Statistics statistics = new Statistics();
        statistics.setNull_count(13);
        statistics.setMin(fromHex("1234ABCD"));
        statistics.setMax(fromHex("12340000"));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), new PrimitiveType(OPTIONAL, FLOAT, "Test column")))
                .isInstanceOfSatisfying(FloatStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isTrue();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);

                    assertThat(columnStatistics.getMin()).isEqualTo(-3.59039552e8f);
                    assertThat(columnStatistics.getMax()).isEqualTo(1.868e-41f);
                    assertThat(columnStatistics.genericGetMin()).isEqualTo(-3.59039552e8f);
                    assertThat(columnStatistics.genericGetMax()).isEqualTo(1.868e-41f);
                });
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadStatsDouble(Optional<String> fileCreatedBy)
    {
        Statistics statistics = new Statistics();
        statistics.setNull_count(13);
        statistics.setMin(fromHex("001234ABCD000000"));
        statistics.setMax(fromHex("000000000000E043"));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), new PrimitiveType(OPTIONAL, DOUBLE, "Test column")))
                .isInstanceOfSatisfying(DoubleStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isTrue();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);

                    assertThat(columnStatistics.getMin()).isEqualTo(4.36428250013e-312);
                    assertThat(columnStatistics.getMax()).isEqualTo(9.223372036854776e18);
                    assertThat(columnStatistics.genericGetMin()).isEqualTo(4.36428250013e-312);
                    assertThat(columnStatistics.genericGetMax()).isEqualTo(9.223372036854776e18);
                });
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadStatsInt64WithoutNullCount(Optional<String> fileCreatedBy)
    {
        Statistics statistics = new Statistics();
        statistics.setMin(fromHex("F6FFFFFFFFFFFFFF"));
        statistics.setMax(fromHex("3AA4000000000000"));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), new PrimitiveType(OPTIONAL, INT64, "Test column")))
                .isInstanceOfSatisfying(LongStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isFalse();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(-1);

                    assertThat(columnStatistics.getMin()).isEqualTo(-10);
                    assertThat(columnStatistics.getMax()).isEqualTo(42042);
                    assertThat(columnStatistics.genericGetMin()).isEqualTo((Long) (long) -10L);
                    assertThat(columnStatistics.genericGetMax()).isEqualTo((Long) 42042L);
                });
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadStatsInt64WithoutMin(Optional<String> fileCreatedBy)
    {
        Statistics statistics = new Statistics();
        statistics.setNull_count(13);
        statistics.setMax(fromHex("3AA4000000000000"));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), new PrimitiveType(OPTIONAL, INT64, "Test column")))
                .isInstanceOfSatisfying(LongStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isTrue();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);

                    assertThat(columnStatistics.getMin()).isEqualTo(0);
                    assertThat(columnStatistics.getMax()).isEqualTo(0); // file statistics indicate 42042
                    assertThat(columnStatistics.genericGetMin()).isEqualTo((Long) 0L);
                    assertThat(columnStatistics.genericGetMax()).isEqualTo((Long) 0L); // file statistics indicate 42042
                });
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadStatsInt64WithoutMax(Optional<String> fileCreatedBy)
    {
        Statistics statistics = new Statistics();
        statistics.setNull_count(13);
        statistics.setMin(fromHex("F6FFFFFFFFFFFFFF"));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), new PrimitiveType(OPTIONAL, INT64, "Test column")))
                .isInstanceOfSatisfying(LongStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isTrue();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);

                    assertThat(columnStatistics.getMin()).isEqualTo(0); // file statistics indicate -10
                    assertThat(columnStatistics.getMax()).isEqualTo(0);
                    assertThat(columnStatistics.genericGetMin()).isEqualTo((Long) 0L); // file statistics indicate -10
                    assertThat(columnStatistics.genericGetMax()).isEqualTo((Long) 0L);
                });
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadStatsFloatWithoutMin(Optional<String> fileCreatedBy)
    {
        Statistics statistics = new Statistics();
        statistics.setNull_count(13);
        statistics.setMax(fromHex("12340000"));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), new PrimitiveType(OPTIONAL, FLOAT, "Test column")))
                .isInstanceOfSatisfying(FloatStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isTrue();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);

                    assertThat(columnStatistics.getMin()).isEqualTo(0f);
                    assertThat(columnStatistics.getMax()).isEqualTo(0f);
                    assertThat(columnStatistics.genericGetMin()).isEqualTo(0f);
                    assertThat(columnStatistics.genericGetMax()).isEqualTo(0f);
                });
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadStatsFloatWithoutMax(Optional<String> fileCreatedBy)
    {
        Statistics statistics = new Statistics();
        statistics.setNull_count(13);
        statistics.setMin(fromHex("1234ABCD"));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), new PrimitiveType(OPTIONAL, FLOAT, "Test column")))
                .isInstanceOfSatisfying(FloatStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isTrue();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);

                    assertThat(columnStatistics.getMin()).isEqualTo(0f);
                    assertThat(columnStatistics.getMax()).isEqualTo(0f);
                    assertThat(columnStatistics.genericGetMin()).isEqualTo(0f);
                    assertThat(columnStatistics.genericGetMax()).isEqualTo(0f);
                });
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadStatsDoubleWithoutMin(Optional<String> fileCreatedBy)
    {
        Statistics statistics = new Statistics();
        statistics.setNull_count(13);
        statistics.setMax(fromHex("3AA4000000000000"));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), new PrimitiveType(OPTIONAL, DOUBLE, "Test column")))
                .isInstanceOfSatisfying(DoubleStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isTrue();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);

                    assertThat(columnStatistics.getMin()).isEqualTo(0d);
                    assertThat(columnStatistics.getMax()).isEqualTo(0d);
                    assertThat(columnStatistics.genericGetMin()).isEqualTo(0d);
                    assertThat(columnStatistics.genericGetMax()).isEqualTo(0d);
                });
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadStatsDoubleWithoutMax(Optional<String> fileCreatedBy)
    {
        Statistics statistics = new Statistics();
        statistics.setNull_count(13);
        statistics.setMin(fromHex("F6FFFFFFFFFFFFFF"));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), new PrimitiveType(OPTIONAL, DOUBLE, "Test column")))
                .isInstanceOfSatisfying(DoubleStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isTrue();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);

                    assertThat(columnStatistics.getMin()).isEqualTo(0d);
                    assertThat(columnStatistics.getMax()).isEqualTo(0d);
                    assertThat(columnStatistics.genericGetMin()).isEqualTo(0d);
                    assertThat(columnStatistics.genericGetMax()).isEqualTo(0d);
                });
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadStatsBinary(Optional<String> fileCreatedBy)
    {
        PrimitiveType varbinary = new PrimitiveType(OPTIONAL, BINARY, "Test column");

        Statistics statistics = new Statistics();
        statistics.setNull_count(13);
        statistics.setMin(fromHex("6162"));
        statistics.setMax(fromHex("DEAD5FC0DE"));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), varbinary))
                .isInstanceOfSatisfying(BinaryStatistics.class, columnStatistics -> {
                    // Stats ignored because we did not provide original type and provided min/max for BINARY
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);
                    assertThat(columnStatistics.getMin()).isNull();
                    assertThat(columnStatistics.getMax()).isNull();
                    assertThat(columnStatistics.getMinBytes()).isNull();
                    assertThat(columnStatistics.getMaxBytes()).isNull();
                    assertThat(columnStatistics.genericGetMin()).isNull();
                    assertThat(columnStatistics.genericGetMax()).isNull();
                });

        // Stats written by Parquet after https://issues.apache.org/jira/browse/PARQUET-1025
        statistics = new Statistics();
        statistics.setNull_count(13);
        statistics.setMin_value("a".getBytes(UTF_8));
        statistics.setMax_value("é".getBytes(UTF_8));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), varbinary))
                .isInstanceOfSatisfying(BinaryStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isTrue();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);

                    assertThat(columnStatistics.getMin().getBytes()).isEqualTo(new byte[] {'a'});
                    assertThat(columnStatistics.getMax().getBytes()).isEqualTo(new byte[] {(byte) 0xC3, (byte) 0xA9});
                    assertThat(columnStatistics.getMinBytes()).isEqualTo(new byte[] {'a'});
                    assertThat(columnStatistics.getMaxBytes()).isEqualTo(new byte[] {(byte) 0xC3, (byte) 0xA9});
                    assertThat(columnStatistics.genericGetMin().getBytes()).isEqualTo(new byte[] {'a'});
                    assertThat(columnStatistics.genericGetMax().getBytes()).isEqualTo(new byte[] {(byte) 0xC3, (byte) 0xA9});
                });
    }

    /**
     * Stats written potentially before https://issues.apache.org/jira/browse/PARQUET-251
     */
    @Test
    public void testReadStatsBinaryUtf8PotentiallyCorrupted()
    {
        testReadStatsBinaryUtf8OldWriter(NO_CREATED_BY, null, null, null, null);
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR, null, null, null, null);

        testReadStatsBinaryUtf8OldWriter(NO_CREATED_BY, "", "abc", null, null);
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR, "", "abc", null, null);

        testReadStatsBinaryUtf8OldWriter(NO_CREATED_BY, "abc", "def", null, null);
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR, "abc", "def", null, null);

        testReadStatsBinaryUtf8OldWriter(NO_CREATED_BY, "abc", "abc", null, null);
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR, "abc", "abc", null, null);

        testReadStatsBinaryUtf8OldWriter(NO_CREATED_BY, "abcéM", "abcé\u00f7", null, null);
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR, "abcéM", "abcé\u00f7", null, null);
    }

    /**
     * Stats written by Parquet before https://issues.apache.org/jira/browse/PARQUET-1025
     */
    @Test
    public void testReadStatsBinaryUtf8OldWriter()
    {
        // null
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, null, null, null, null);

        // [, bcé]: min is empty, max starts with ASCII
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, "", "bcé", null, null);

        // [, ébc]: min is empty, max starts with non-ASCII
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, "", "ébc", null, null);

        // [aa, bé]: no common prefix, first different are both ASCII, min is all ASCII
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, "aa", "bé", "aa", "c");

        // [abcd, abcdN]: common prefix, not only ASCII, one prefix of the other, last common ASCII
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, "abcd", "abcdN", "abcd", "abce");

        // [abcé, abcéN]: common prefix, not only ASCII, one prefix of the other, last common non ASCII
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, "abcé", "abcéN", "abcé", "abd");

        // [abcéM, abcéN]: common prefix, not only ASCII, first different are both ASCII
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, "abcéM", "abcéN", "abcéM", "abcéO");

        // [abcéMab, abcéNxy]: common prefix, not only ASCII, first different are both ASCII, more characters afterwards
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, "abcéMab", "abcéNxy", "abcéMab", "abcéO");

        // [abcéM, abcé\u00f7]: common prefix, not only ASCII, first different are both ASCII, but need to be chopped off (127)
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, "abcéM", "abcé\u00f7", "abcéM", "abd");

        // [abc\u007fé, bcd\u007fé]: no common prefix, first different are both ASCII
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, "abc\u007fé", "bcd\u007fé", "abc\u007f", "c");

        // [é, a]: no common prefix, first different are not both ASCII
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, "é", "a", null, null);

        // [é, ê]: no common prefix, first different are both not ASCII
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, "é", "ê", null, null);

        // [aé, aé]: min = max (common prefix, first different are both not ASCII)
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, "aé", "aé", "aé", "aé");

        // [aé, bé]: no common prefix, first different are both ASCII
        testReadStatsBinaryUtf8OldWriter(PARQUET_MR_1_8, "aé", "bé", "a", "c");
    }

    private void testReadStatsBinaryUtf8OldWriter(Optional<String> fileCreatedBy, String min, String max, String expectedMin, String expectedMax)
    {
        Statistics statistics = new Statistics();
        statistics.setNull_count(13);
        if (min != null) {
            statistics.setMin(min.getBytes(UTF_8));
        }
        if (max != null) {
            statistics.setMax(max.getBytes(UTF_8));
        }
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), Types.optional(BINARY).as(LogicalTypeAnnotation.stringType()).named("Test column")))
                .isInstanceOfSatisfying(BinaryStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isTrue();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);

                    byte[] expectedMinBytes = expectedMin != null ? expectedMin.getBytes(UTF_8) : null;
                    assertThat(columnStatistics.getMinBytes()).isEqualTo(expectedMinBytes);
                    if (expectedMinBytes != null) {
                        assertThat(columnStatistics.getMin().getBytes()).isEqualTo(expectedMinBytes);
                        assertThat(columnStatistics.genericGetMin().getBytes()).isEqualTo(expectedMinBytes);
                    }
                    else {
                        assertThat(columnStatistics.getMin()).isNull();
                        assertThat(columnStatistics.genericGetMin()).isNull();
                    }

                    byte[] expectedMaxBytes = expectedMax != null ? expectedMax.getBytes(UTF_8) : null;
                    assertThat(columnStatistics.getMaxBytes()).isEqualTo(expectedMaxBytes);
                    if (expectedMaxBytes != null) {
                        assertThat(columnStatistics.getMax().getBytes()).isEqualTo(expectedMaxBytes);
                        assertThat(columnStatistics.genericGetMax().getBytes()).isEqualTo(expectedMaxBytes);
                    }
                    else {
                        assertThat(columnStatistics.getMax()).isNull();
                        assertThat(columnStatistics.genericGetMax()).isNull();
                    }
                });
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadStatsBinaryUtf8(Optional<String> fileCreatedBy)
    {
        PrimitiveType varchar = Types.optional(BINARY).as(LogicalTypeAnnotation.stringType()).named("Test column");
        Statistics statistics;

        // Stats written by Parquet after https://issues.apache.org/jira/browse/PARQUET-1025
        statistics = new Statistics();
        statistics.setNull_count(13);
        statistics.setMin_value("a".getBytes(UTF_8));
        statistics.setMax_value("é".getBytes(UTF_8));
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.of(statistics), varchar))
                .isInstanceOfSatisfying(BinaryStatistics.class, columnStatistics -> {
                    assertThat(columnStatistics.isEmpty()).isFalse();

                    assertThat(columnStatistics.isNumNullsSet()).isTrue();
                    assertThat(columnStatistics.getNumNulls()).isEqualTo(13);

                    assertThat(columnStatistics.getMin().getBytes()).isEqualTo(new byte[] {'a'});
                    assertThat(columnStatistics.getMax().getBytes()).isEqualTo(new byte[] {(byte) 0xC3, (byte) 0xA9});
                    assertThat(columnStatistics.getMinBytes()).isEqualTo(new byte[] {'a'});
                    assertThat(columnStatistics.getMaxBytes()).isEqualTo(new byte[] {(byte) 0xC3, (byte) 0xA9});
                    assertThat(columnStatistics.genericGetMin().getBytes()).isEqualTo(new byte[] {'a'});
                    assertThat(columnStatistics.genericGetMax().getBytes()).isEqualTo(new byte[] {(byte) 0xC3, (byte) 0xA9});
                });
    }

    @ParameterizedTest
    @MethodSource("allCreatedBy")
    public void testReadNullStats(Optional<String> fileCreatedBy)
    {
        // integer
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.empty(), new PrimitiveType(OPTIONAL, INT32, "Test column")))
                .isInstanceOfSatisfying(
                        IntStatistics.class,
                        columnStatistics -> assertThat(columnStatistics.isEmpty()).isTrue());

        // bigint
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.empty(), new PrimitiveType(OPTIONAL, INT64, "Test column")))
                .isInstanceOfSatisfying(
                        LongStatistics.class,
                        columnStatistics -> assertThat(columnStatistics.isEmpty()).isTrue());

        // varchar
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.empty(), Types.optional(BINARY).as(LogicalTypeAnnotation.stringType()).named("Test column")))
                .isInstanceOfSatisfying(
                        BinaryStatistics.class,
                        columnStatistics -> assertThat(columnStatistics.isEmpty()).isTrue());

        // varbinary
        assertThat(MetadataReader.readStats(fileCreatedBy, Optional.empty(), new PrimitiveType(OPTIONAL, BINARY, "Test column")))
                .isInstanceOfSatisfying(
                        BinaryStatistics.class,
                        columnStatistics -> assertThat(columnStatistics.isEmpty()).isTrue());
    }

    public static Stream<Optional<String>> allCreatedBy()
    {
        return Stream.of(
                NO_CREATED_BY,
                PARQUET_MR,
                PARQUET_MR_1_8,
                PARQUET_MR_1_10);
    }

    private static byte[] fromHex(String hex)
    {
        return BaseEncoding.base16().decode(hex);
    }
}
