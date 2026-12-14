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

package io.trino.plugin.deltalake.transactionlog;

import io.trino.filesystem.ForwardingTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.spi.type.LongTimestampWithTimeZone;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Optional;

import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_FACTORY;
import static io.trino.plugin.deltalake.DeltaTestingConnectorSession.SESSION;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.findLatestCommitVersion;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.getMandatoryCurrentVersion;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.readLastCheckpoint;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.readPartitionTimestampWithZone;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.readVersionChecksumFile;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestTransactionLogParser
{
    @Test
    public void testGetCurrentVersion()
            throws Exception
    {
        TrinoFileSystem fileSystem = HDFS_FILE_SYSTEM_FACTORY.create(SESSION);

        String basePath = getClass().getClassLoader().getResource("databricks73").toURI().toString();

        assertThat(getMandatoryCurrentVersion(fileSystem, basePath + "/simple_table_without_checkpoint", 8)).isEqualTo(9);
        assertThat(getMandatoryCurrentVersion(fileSystem, basePath + "/simple_table_without_checkpoint", 9)).isEqualTo(9);
        assertThat(getMandatoryCurrentVersion(fileSystem, basePath + "/simple_table_ending_on_checkpoint", 10)).isEqualTo(10);
        assertThat(getMandatoryCurrentVersion(fileSystem, basePath + "/simple_table_past_checkpoint", 10)).isEqualTo(11);
        assertThat(getMandatoryCurrentVersion(fileSystem, basePath + "/simple_table_past_checkpoint", 11)).isEqualTo(11);
    }

    @Test
    void testReadPartitionTimestampWithZone()
    {
        assertThat(readPartitionTimestampWithZone("1970-01-01 00:00:00")).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(0, 0, UTC_KEY));
        assertThat(readPartitionTimestampWithZone("1970-01-01 00:00:00.1")).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(100, 0, UTC_KEY));
        assertThat(readPartitionTimestampWithZone("1970-01-01 00:00:00.01")).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(10, 0, UTC_KEY));
        assertThat(readPartitionTimestampWithZone("1970-01-01 00:00:00.001")).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(1, 0, UTC_KEY));

        assertThat(readPartitionTimestampWithZone("1970-01-01 00:00:00.0001")).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(0, 100_000_000, UTC_KEY));
        assertThat(readPartitionTimestampWithZone("1970-01-01 00:00:00.00001")).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(0, 10_000_000, UTC_KEY));
        assertThat(readPartitionTimestampWithZone("1970-01-01 00:00:00.000001")).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(0, 1_000_000, UTC_KEY));
    }

    @Test
    void testReadPartitionTimestampWithZoneSubMicrosecond()
    {
        assertThat(readPartitionTimestampWithZone("1970-01-01 00:00:00.0000001")).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(0, 0, UTC_KEY));
        assertThat(readPartitionTimestampWithZone("1970-01-01 00:00:00.123456789")).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(123, 456_000_000, UTC_KEY));
        assertThat(readPartitionTimestampWithZone("1969-12-31 23:59:59.9999999")).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(-1, 999_000_000, UTC_KEY));
    }

    @Test
    void testReadPartitionTimestampWithZoneIso8601()
    {
        assertThat(readPartitionTimestampWithZone("1970-01-01T00:00:00.000000Z")).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(0, 0, UTC_KEY));
        assertThat(readPartitionTimestampWithZone("1970-01-01T01:00:00.000000+01:00")).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(0, 0, UTC_KEY));
        assertThat(readPartitionTimestampWithZone("1970-01-01T00:00:00.123456Z")).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(123, 456_000_000, UTC_KEY));
    }

    /**
     * @see deltalake.checksum
     */
    @Test
    public void testFindLatestCommitVersion()
            throws Exception
    {
        TrinoFileSystem fileSystem = HDFS_FILE_SYSTEM_FACTORY.create(SESSION);
        String tableLocation = getClass().getClassLoader().getResource("deltalake/checksum").toURI().toString();

        assertThat(findLatestCommitVersion(fileSystem, tableLocation)).hasValue(1L);
    }

    /**
     * @see deltalake.checksum
     */
    @Test
    public void testReadVersionChecksum()
            throws Exception
    {
        TrinoFileSystem fileSystem = HDFS_FILE_SYSTEM_FACTORY.create(SESSION);
        String tableLocation = getClass().getClassLoader().getResource("deltalake/checksum").toURI().toString();

        DeltaLakeVersionChecksum checksum = readVersionChecksumFile(fileSystem, tableLocation, 1).orElseThrow();
        assertThat(checksum.metadata().orElseThrow().getId()).isEqualTo("a953d1d0-a84e-4ca6-bb2a-ed181213a3f0");
        assertThat(checksum.metadata().orElseThrow().getLowercasePartitionColumns()).isEmpty();
        assertThat(checksum.metadata().orElseThrow().getConfiguration())
                .containsEntry("delta.checkpointInterval", "1")
                .hasSize(1);
        assertThat(checksum.protocol()).hasValue(new ProtocolEntry(1, 2, Optional.empty(), Optional.empty()));
        assertThat(checksum.tableSizeBytes()).hasValue(475);
        assertThat(checksum.numFiles()).hasValue(1);
        assertThat(checksum.numMetadata()).hasValue(1);
        assertThat(checksum.numProtocol()).hasValue(1);
    }

    /**
     * @see deltalake.checksum_missing_latest
     */
    @Test
    public void testReadVersionChecksumMissingFile()
            throws Exception
    {
        TrinoFileSystem fileSystem = HDFS_FILE_SYSTEM_FACTORY.create(SESSION);
        String tableLocation = getClass().getClassLoader().getResource("deltalake/checksum_missing_latest").toURI().toString();

        assertThat(readVersionChecksumFile(fileSystem, tableLocation, 1)).isEmpty();
    }

    /**
     * @see deltalake.checksum_invalid_json
     */
    @Test
    public void testReadVersionChecksumInvalidJson()
            throws Exception
    {
        TrinoFileSystem fileSystem = HDFS_FILE_SYSTEM_FACTORY.create(SESSION);
        String tableLocation = getClass().getClassLoader().getResource("deltalake/checksum_invalid_json").toURI().toString();

        assertThat(readVersionChecksumFile(fileSystem, tableLocation, 1)).isEmpty();
    }

    /**
     * @see deltalake.checksum_invalid_json_mapping
     */
    @Test
    public void testReadVersionChecksumInvalidJsonMapping()
            throws Exception
    {
        TrinoFileSystem fileSystem = HDFS_FILE_SYSTEM_FACTORY.create(SESSION);
        String tableLocation = getClass().getClassLoader().getResource("deltalake/checksum_invalid_json_mapping").toURI().toString();

        assertThat(readVersionChecksumFile(fileSystem, tableLocation, 1)).isEmpty();
    }

    /**
     * @see deltalake.checksum_trailing_json_content
     */
    @Test
    public void testReadVersionChecksumJsonWithTrailingContent()
            throws Exception
    {
        TrinoFileSystem fileSystem = HDFS_FILE_SYSTEM_FACTORY.create(SESSION);
        String tableLocation = getClass().getClassLoader().getResource("deltalake/checksum_trailing_json_content").toURI().toString();

        assertThat(readVersionChecksumFile(fileSystem, tableLocation, 1)).isEmpty();
    }

    @Test
    public void testReadMalformedLastCheckpoint(@TempDir Path tempDir)
            throws Exception
    {
        TrinoFileSystem fileSystem = HDFS_FILE_SYSTEM_FACTORY.create(SESSION);
        Path transactionLogDir = Files.createDirectories(tempDir.resolve("_delta_log"));
        Files.writeString(transactionLogDir.resolve("_last_checkpoint"), "{\"version\": 10, \"size\":");

        assertThat(readLastCheckpoint(fileSystem, tempDir.toUri().toString())).isEmpty();
    }

    @Test
    public void testReadVersionChecksumStreamFailure()
    {
        TrinoFileSystem fileSystem = new ForwardingTrinoFileSystem(HDFS_FILE_SYSTEM_FACTORY.create(SESSION))
        {
            @Override
            public TrinoInputFile newInputFile(Location location)
            {
                return new TrinoInputFile()
                {
                    @Override
                    public TrinoInput newInput()
                    {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public TrinoInputStream newStream()
                    {
                        return new FailingInputStream();
                    }

                    @Override
                    public long length()
                    {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public Instant lastModified()
                    {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public boolean exists()
                    {
                        return true;
                    }

                    @Override
                    public Location location()
                    {
                        return location;
                    }
                };
            }
        };

        assertThatThrownBy(() -> readVersionChecksumFile(fileSystem, "memory:///table", 1))
                .isInstanceOf(IOException.class)
                .hasMessage("Read failed");
    }

    private static class FailingInputStream
            extends TrinoInputStream
    {
        @Override
        public long getPosition()
        {
            return 0;
        }

        @Override
        public void seek(long position) {}

        @Override
        public int read()
                throws IOException
        {
            throw new IOException("Read failed");
        }
    }
}
