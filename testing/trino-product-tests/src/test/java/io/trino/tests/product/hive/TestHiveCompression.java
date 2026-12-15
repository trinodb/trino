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
package io.trino.tests.product.hive;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.SeekableByteArrayInput;
import org.apache.avro.generic.GenericDatumReader;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.stream.Stream;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_ISSUES;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_MATCH;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * Tests for Hive compression support.
 */
@ProductTest
@RequiresEnvironment(HiveStorageFormatsEnvironment.class)
@TestGroup.StorageFormats
class TestHiveCompression
{
    @ParameterizedTest
    @MethodSource("compressionCodecs")
    void testCompressionCodecRoundTrip(String format, String codec, boolean verifyHiveRead, HiveStorageFormatsEnvironment env)
            throws IOException
    {
        String hiveTableName = "test_codec_" + format.toLowerCase(ENGLISH) + "_" + codec.toLowerCase(ENGLISH) + "_" + randomNameSuffix();
        String trinoTableName = "hive.default." + hiveTableName;
        try {
            env.executeTrinoInSession(session -> {
                session.executeUpdate("SET SESSION hive.compression_codec = '%s'".formatted(codec));
                session.executeUpdate("CREATE TABLE %s WITH (format = '%s') AS SELECT nationkey, name FROM tpch.tiny.nation".formatted(trinoTableName, format));
            });
            assertThat(env.executeTrino("SELECT count(*), sum(nationkey) FROM " + trinoTableName))
                    .containsExactlyInOrder(row(25L, 300L));
            if (verifyHiveRead) {
                assertThat(env.executeHive("SELECT count(*), sum(nationkey) FROM " + hiveTableName))
                        .containsExactlyInOrder(row(25L, 300L));
            }
            verifyWrittenCodec(format, codec, trinoTableName, env);
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);
        }
    }

    private static void verifyWrittenCodec(String format, String codec, String trinoTableName, HiveStorageFormatsEnvironment env)
            throws IOException
    {
        String filePath = (String) env.executeTrino("SELECT \"$path\" FROM " + trinoTableName + " LIMIT 1").getOnlyValue();
        switch (format) {
            case "TEXTFILE" -> {
                String expectedExtension = switch (codec) {
                    case "LZ4" -> ".lz4";
                    case "SNAPPY" -> ".snappy";
                    case "ZSTD" -> ".zst";
                    case "GZIP" -> ".gz";
                    default -> throw new IllegalArgumentException("Unexpected TEXTFILE codec: " + codec);
                };
                assertThat(filePath).endsWith(expectedExtension);
            }
            case "AVRO" -> {
                String expectedAvroCodec = switch (codec) {
                    case "SNAPPY" -> "snappy";
                    case "ZSTD" -> "zstandard";
                    case "GZIP" -> "deflate";
                    default -> throw new IllegalArgumentException("Unexpected AVRO codec: " + codec);
                };
                byte[] bytes = env.createHdfsClient().readFile(URI.create(filePath).getPath());
                try (DataFileReader<?> reader = new DataFileReader<>(new SeekableByteArrayInput(bytes), new GenericDatumReader<>())) {
                    assertThat(reader.getMetaString("avro.codec")).isEqualTo(expectedAvroCodec);
                }
            }
            default -> {
                // Cross-engine round-trip coverage only (on-disk ORC/Parquet codec metadata is not inspected here)
            }
        }
    }

    private static Stream<Arguments> compressionCodecs()
    {
        // verifyHiveRead=false where the test Hive container lacks native codec support for that format
        return Stream.of(
                arguments("ORC", "NONE", true),
                arguments("ORC", "SNAPPY", true),
                arguments("ORC", "LZ4", false),
                arguments("ORC", "ZSTD", false),
                arguments("ORC", "GZIP", true),
                arguments("PARQUET", "SNAPPY", true),
                arguments("PARQUET", "ZSTD", false),
                arguments("PARQUET", "GZIP", true),
                arguments("AVRO", "SNAPPY", true),
                arguments("AVRO", "ZSTD", false),
                arguments("AVRO", "GZIP", true),
                arguments("TEXTFILE", "LZ4", false),
                arguments("TEXTFILE", "SNAPPY", false),
                arguments("TEXTFILE", "ZSTD", false),
                arguments("TEXTFILE", "GZIP", true));
    }

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testReadSnappyParquetCreatedInHiveRoundTrip(HiveStorageFormatsEnvironment env)
    {
        String sourceTable = "test_snappy_source_" + randomNameSuffix();
        String targetTable = "test_snappy_parquet_hive_" + randomNameSuffix();
        try {
            env.executeTrinoUpdate("CREATE TABLE hive.default.%s AS SELECT nationkey, name FROM tpch.tiny.nation".formatted(sourceTable));
            try (Connection conn = env.createHiveConnection();
                    Statement stmt = conn.createStatement()) {
                stmt.execute("SET parquet.compression=SNAPPY");
                stmt.execute("CREATE TABLE %s STORED AS PARQUET AS SELECT nationkey, name FROM %s".formatted(targetTable, sourceTable));
            }
            catch (SQLException e) {
                throw new RuntimeException("Failed to create Hive Snappy Parquet table", e);
            }
            assertThat(env.executeTrino("SELECT count(*), sum(nationkey) FROM hive.default." + targetTable))
                    .containsExactlyInOrder(row(25L, 300L));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + targetTable);
            env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + sourceTable);
        }
    }

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testReadTextfileWithLzop(HiveStorageFormatsEnvironment env)
    {
        testReadCompressedTextfileTable(
                env,
                "STORED AS TEXTFILE",
                "com.hadoop.compression.lzo.LzopCodec",
                ".*\\.lzo"); // LZOP compression uses .lzo file extension by default
    }

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testReadSequencefileWithLzo(HiveStorageFormatsEnvironment env)
    {
        testReadCompressedTextfileTable(
                env,
                "STORED AS SEQUENCEFILE",
                "com.hadoop.compression.lzo.LzoCodec",
                // sequencefile stores compression information in the file header, so no suffix expected
                "\\d+_0");
    }

    private void testReadCompressedTextfileTable(
            HiveStorageFormatsEnvironment env,
            String tableStorageDefinition,
            String compressionCodec,
            @Language("RegExp") String expectedFileNamePattern)
    {
        env.executeHiveUpdate("DROP TABLE IF EXISTS test_read_compressed");
        env.executeHiveUpdate("DROP TABLE IF EXISTS orders");

        try {
            env.executeTrinoUpdate(
                    """
                    CREATE TABLE hive.default.orders AS
                    SELECT orderkey AS o_orderkey,
                           custkey AS o_custkey,
                           orderstatus AS o_orderstatus,
                           totalprice AS o_totalprice,
                           orderdate AS o_orderdate,
                           orderpriority AS o_orderpriority,
                           clerk AS o_clerk,
                           shippriority AS o_shippriority,
                           comment AS o_comment
                    FROM tpch.tiny.orders
                    """);

            // Use a single Hive connection for all SET commands and the CTAS query
            // (SET commands only affect the current session)
            try (Connection conn = env.createHiveConnection();
                    Statement stmt = conn.createStatement()) {
                stmt.execute("SET hive.exec.compress.output=true");
                stmt.execute("SET mapreduce.output.fileoutputformat.compress=true");
                stmt.execute("SET mapreduce.output.fileoutputformat.compress.codec=" + compressionCodec);
                stmt.execute("SET mapreduce.map.output.compress=true");
                stmt.execute("SET mapreduce.map.output.compress.codec=" + compressionCodec);

                stmt.execute("CREATE TABLE test_read_compressed " + tableStorageDefinition + " AS SELECT * FROM orders");
            }
            catch (SQLException e) {
                throw new RuntimeException("Failed to create compressed table", e);
            }

            assertThat(env.executeTrino("SELECT count(*), sum(o_orderkey) FROM hive.default.test_read_compressed"))
                    .containsExactlyInOrder(row(15000L, 449872500L));

            String path = (String) env.executeTrino("SELECT regexp_replace(\"$path\", '.*/') FROM hive.default.test_read_compressed LIMIT 1").getOnlyValue();
            assertThat(path).matches(expectedFileNamePattern);
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS test_read_compressed");
            env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default.orders");
        }
    }
}
