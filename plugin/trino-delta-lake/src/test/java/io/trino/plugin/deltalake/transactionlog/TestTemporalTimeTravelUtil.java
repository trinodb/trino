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

import com.google.common.collect.HashMultiset;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMultiset;
import com.google.common.collect.Multiset;
import io.airlift.slice.Slices;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.trino.filesystem.ForwardingTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.filesystem.memory.MemoryInputFile;
import io.trino.filesystem.tracing.TracingFileSystemFactory;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.TestingTelemetry;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static io.trino.filesystem.tracing.FileSystemAttributes.FILE_LOCATION;
import static io.trino.plugin.deltalake.transactionlog.TemporalTimeTravelUtil.findLatestVersionUsingTemporal;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.LAST_CHECKPOINT_FILENAME;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogDir;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogJsonEntryPath;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.testing.MultisetAssertions.assertMultisetsEqual;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toCollection;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestTemporalTimeTravelUtil
{
    private static final long BASE_TIMESTAMP = 1_700_000_000_000L;
    private static final long TIMESTAMP_STEP = 1_000L;
    private static final ConnectorIdentity IDENTITY = ConnectorIdentity.ofUser("test");

    @Test
    public void testThousandCommitTableWithLastCheckpoint()
            throws Exception
    {
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = memoryFactory.create(IDENTITY);
        String tableLocation = "memory:///thousand_commits";
        writeCommits(fileSystem, tableLocation, 0, 999);
        writeLastCheckpoint(fileSystem, tableLocation, 999);

        TestingTelemetry telemetry = TestingTelemetry.create("test-thousand-commits");
        TrinoFileSystem tracingFileSystem = new TracingFileSystemFactory(telemetry.getTracer(), memoryFactory).create(IDENTITY);

        // Near checkpoint (v995): exponential backward walk brackets quickly and binary searches
        assertFindVersion(
                telemetry,
                tracingFileSystem,
                tableLocation,
                commitTimestamp(995),
                995,
                ImmutableMultiset.<FileOperation>builder()
                        .add(new FileOperation("_last_checkpoint", "InputFile.newStream"))
                        .addAll(commitReadOperations(999, 998, 996, 992, 994, 995))
                        .build());

        // Middle of 1,000 commits (v500)
        assertFindVersion(
                telemetry,
                tracingFileSystem,
                tableLocation,
                commitTimestamp(500),
                500,
                ImmutableMultiset.<FileOperation>builder()
                        .add(new FileOperation("_last_checkpoint", "InputFile.newStream"))
                        .addAll(commitReadOperations(999, 998, 996, 992, 984, 968, 936, 872, 744, 488, 616, 552, 520, 504, 496, 500, 502, 501))
                        .build());

        // Near start of 1,000 commits (v50)
        assertFindVersion(
                telemetry,
                tracingFileSystem,
                tableLocation,
                commitTimestamp(50),
                50,
                ImmutableMultiset.<FileOperation>builder()
                        .add(new FileOperation("_last_checkpoint", "InputFile.newStream"))
                        .addAll(commitReadOperations(999, 998, 996, 992, 984, 968, 936, 872, 744, 488, 0, 244, 122, 61, 30, 45, 53, 49, 51, 50))
                        .build());

        // Exact checkpoint timestamp probes checkpoint + 1 in case a later commit shares the same timestamp
        assertFindVersion(
                telemetry,
                tracingFileSystem,
                tableLocation,
                commitTimestamp(999),
                999,
                ImmutableMultiset.<FileOperation>builder()
                        .add(new FileOperation("_last_checkpoint", "InputFile.newStream"))
                        .addAll(commitReadOperations(999))
                        .add(new FileOperation(commitFileName(1000), "InputFile.length"))
                        .build());

        // Timestamp between commits resolves to the earlier commit
        assertThat(findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(500) + 500)).isEqualTo(500);
        // Timestamp at v0
        assertThat(findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(0))).isEqualTo(0);
        // Timestamp after latest version
        assertThat(findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(999) + 10_000)).isEqualTo(999);
        // Timestamp before v0
        assertTrinoExceptionThrownBy(() -> findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(0) - 1))
                .hasErrorCode(INVALID_ARGUMENTS)
                .hasMessage("No temporal version history at or before %s".formatted(Instant.ofEpochMilli(commitTimestamp(0) - 1)));
    }

    @Test
    public void testUncheckpointedFiveHundredCommitTable()
            throws Exception
    {
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = memoryFactory.create(IDENTITY);
        String tableLocation = "memory:///uncheckpointed_500";
        writeCommits(fileSystem, tableLocation, 0, 499);

        TestingTelemetry telemetry = TestingTelemetry.create("test-uncheckpointed-500");
        TrinoFileSystem tracingFileSystem = new TracingFileSystemFactory(telemetry.getTracer(), memoryFactory).create(IDENTITY);

        // Query v450: exponential forward search then binary search, without InputFile.exists on v0
        assertFindVersion(
                telemetry,
                tracingFileSystem,
                tableLocation,
                commitTimestamp(450),
                450,
                ImmutableMultiset.<FileOperation>builder()
                        .add(new FileOperation("_last_checkpoint", "InputFile.newStream"))
                        .addAll(commitReadOperations(0, 1, 3, 7, 15, 31, 63, 127, 255, 383, 447, 479, 463, 455, 451, 449, 450))
                        .add(new FileOperation(commitFileName(511), "InputFile.length"))
                        .build());

        // Query early commit (v5): exponential forward search brackets quickly
        assertFindVersion(
                telemetry,
                tracingFileSystem,
                tableLocation,
                commitTimestamp(5),
                5,
                ImmutableMultiset.<FileOperation>builder()
                        .add(new FileOperation("_last_checkpoint", "InputFile.newStream"))
                        .addAll(commitReadOperations(0, 1, 3, 7, 5, 6))
                        .build());

        // Boundary queries
        assertThat(findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(0))).isEqualTo(0);
        assertThat(findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(499))).isEqualTo(499);
        assertThat(findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(499) + 5_000)).isEqualTo(499);
        assertTrinoExceptionThrownBy(() -> findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(0) - 1))
                .hasErrorCode(INVALID_ARGUMENTS);
    }

    @Test
    public void testExpiredLogPrefixWithLastCheckpoint()
            throws Exception
    {
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = memoryFactory.create(IDENTITY);
        String tableLocation = "memory:///expired_with_checkpoint";
        // Commits 0..499 expired; 500..999 retained
        writeCommits(fileSystem, tableLocation, 500, 999);
        writeLastCheckpoint(fileSystem, tableLocation, 999);

        TestingTelemetry telemetry = TestingTelemetry.create("test-expired-with-checkpoint");
        TrinoFileSystem tracingFileSystem = new TracingFileSystemFactory(telemetry.getTracer(), memoryFactory).create(IDENTITY);

        // Before earliest retained (v500) -> INVALID_ARGUMENTS
        assertTrinoExceptionThrownBy(() -> findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(500) - 1))
                .hasErrorCode(INVALID_ARGUMENTS)
                .hasMessage("No temporal version history at or before %s".formatted(Instant.ofEpochMilli(commitTimestamp(500) - 1)));

        // At earliest retained (v500): backward walk hits expired commits (length only) and binary searches back to v500
        assertFindVersion(
                telemetry,
                tracingFileSystem,
                tableLocation,
                commitTimestamp(500),
                500,
                ImmutableMultiset.<FileOperation>builder()
                        .add(new FileOperation("_last_checkpoint", "InputFile.newStream"))
                        .addAll(commitReadOperations(999, 998, 996, 992, 984, 968, 936, 872, 744, 616, 552, 520, 504, 500, 502, 501))
                        .add(new FileOperation(commitFileName(488), "InputFile.length"))
                        .add(new FileOperation(commitFileName(496), "InputFile.length"))
                        .build());

        // Between v500 and v999
        assertThat(findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(750))).isEqualTo(750);
        assertThat(findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(750) + 123)).isEqualTo(750);

        // At v999 and after v999
        assertThat(findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(999))).isEqualTo(999);
        assertThat(findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(999) + 10_000)).isEqualTo(999);
    }

    @Test
    public void testExpiredLogPrefixFallbackWholeTransactions()
            throws Exception
    {
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = memoryFactory.create(IDENTITY);
        String tableLocation = "memory:///expired_no_checkpoint";
        // Commits 0..499 expired and no _last_checkpoint -> triggers findLatestVersionFromWholeTransactions
        writeCommits(fileSystem, tableLocation, 500, 999);

        TestingTelemetry telemetry = TestingTelemetry.create("test-expired-fallback");
        TrinoFileSystem tracingFileSystem = new TracingFileSystemFactory(telemetry.getTracer(), memoryFactory).create(IDENTITY);

        // Before v500 -> INVALID_ARGUMENTS
        assertTrinoExceptionThrownBy(() -> findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(500) - 1))
                .hasErrorCode(INVALID_ARGUMENTS);

        // Query v750: lists _delta_log once and binary searches listed commits using predeclared lengths (newStream only, no length calls on listed commits)
        assertFindVersion(
                telemetry,
                tracingFileSystem,
                tableLocation,
                commitTimestamp(750),
                750,
                ImmutableMultiset.<FileOperation>builder()
                        .add(new FileOperation("_last_checkpoint", "InputFile.newStream"))
                        .add(new FileOperation(commitFileName(0), "InputFile.length"))
                        .add(new FileOperation("_delta_log", "FileSystem.listFiles"))
                        .add(new FileOperation(commitFileName(749), "InputFile.newStream"))
                        .add(new FileOperation(commitFileName(874), "InputFile.newStream"))
                        .add(new FileOperation(commitFileName(811), "InputFile.newStream"))
                        .add(new FileOperation(commitFileName(780), "InputFile.newStream"))
                        .add(new FileOperation(commitFileName(764), "InputFile.newStream"))
                        .add(new FileOperation(commitFileName(756), "InputFile.newStream"))
                        .add(new FileOperation(commitFileName(752), "InputFile.newStream"))
                        .add(new FileOperation(commitFileName(750), "InputFile.newStream"))
                        .add(new FileOperation(commitFileName(751), "InputFile.newStream"))
                        .build());

        // Boundary queries
        assertThat(findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(500))).isEqualTo(500);
        assertThat(findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(999))).isEqualTo(999);
        assertThat(findLatestVersionUsingTemporal(tracingFileSystem, tableLocation, commitTimestamp(999) + 10_000)).isEqualTo(999);
    }

    @Test
    public void testCommitsMissingCommitInfo()
            throws Exception
    {
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = memoryFactory.create(IDENTITY);

        // Case 1: Head search with single and consecutive commits missing commitInfo, including exponential probes (47, 19)
        String headTable = "memory:///missing_commit_info_head";
        Set<Long> missingInHead = Set.of(5L, 14L, 15L, 16L, 19L, 25L, 30L, 31L, 47L);
        writeCommitsWithMissingInfo(fileSystem, headTable, 0, 50, missingInHead);
        writeLastCheckpoint(fileSystem, headTable, 50);

        for (long target = 0; target <= 50; target++) {
            long expected = target;
            while (expected >= 0 && missingInHead.contains(expected)) {
                expected--;
            }
            assertThat(findLatestVersionUsingTemporal(fileSystem, headTable, commitTimestamp(target)))
                    .as("head search at version %d timestamp", target)
                    .isEqualTo(expected);
        }

        // Case 2: Tail search with missing commitInfo at start, midpoints, and trailing commits
        String tailTable = "memory:///missing_commit_info_tail";
        Set<Long> missingInTail = Set.of(0L, 3L, 4L, 15L, 16L, 17L, 32L, 48L, 49L, 50L);
        writeCommitsWithMissingInfo(fileSystem, tailTable, 0, 50, missingInTail);

        assertTrinoExceptionThrownBy(() -> findLatestVersionUsingTemporal(fileSystem, tailTable, commitTimestamp(0)))
                .hasErrorCode(INVALID_ARGUMENTS);
        for (long target = 1; target <= 50; target++) {
            long expected = target;
            while (expected >= 0 && missingInTail.contains(expected)) {
                expected--;
            }
            assertThat(findLatestVersionUsingTemporal(fileSystem, tailTable, commitTimestamp(target)))
                    .as("tail search at version %d timestamp", target)
                    .isEqualTo(expected);
        }

        // Case 3: Whole-transactions fallback with missing commitInfo at midpoints and at end
        String fallbackTable = "memory:///missing_commit_info_fallback";
        Set<Long> missingInFallback = Set.of(20L, 24L, 25L, 26L, 35L, 39L, 40L);
        writeCommitsWithMissingInfo(fileSystem, fallbackTable, 20, 40, missingInFallback);

        assertTrinoExceptionThrownBy(() -> findLatestVersionUsingTemporal(fileSystem, fallbackTable, commitTimestamp(20)))
                .hasErrorCode(INVALID_ARGUMENTS);
        for (long target = 21; target <= 40; target++) {
            long expected = target;
            while (expected >= 20 && missingInFallback.contains(expected)) {
                expected--;
            }
            assertThat(findLatestVersionUsingTemporal(fileSystem, fallbackTable, commitTimestamp(target)))
                    .as("fallback search at version %d timestamp", target)
                    .isEqualTo(expected);
        }

        // Case 4: _last_checkpoint commit has no commitInfo -> falls through to v0 / tail search
        String checkpointNoInfoTable = "memory:///checkpoint_no_commit_info";
        writeCommitsWithMissingInfo(fileSystem, checkpointNoInfoTable, 0, 15, Set.of(10L));
        writeLastCheckpoint(fileSystem, checkpointNoInfoTable, 10);
        assertThat(findLatestVersionUsingTemporal(fileSystem, checkpointNoInfoTable, commitTimestamp(10))).isEqualTo(9);
        assertThat(findLatestVersionUsingTemporal(fileSystem, checkpointNoInfoTable, commitTimestamp(12))).isEqualTo(12);
    }

    @Test
    public void testMissingCheckpointCommitFile()
            throws Exception
    {
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = memoryFactory.create(IDENTITY);
        String tableLocation = "memory:///missing_checkpoint_file";
        writeCommits(fileSystem, tableLocation, 0, 5);
        writeLastCheckpoint(fileSystem, tableLocation, 10);

        assertThatThrownBy(() -> findLatestVersionUsingTemporal(fileSystem, tableLocation, commitTimestamp(3)))
                .isInstanceOf(MissingTransactionLogException.class);
    }

    @Test
    public void testInCommitTimestampPrecedenceBeforeCheckpoint()
            throws Exception
    {
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = memoryFactory.create(IDENTITY);
        String tableLocation = "memory:///in_commit_timestamp";

        // Write commits 0..25 where inCommitTimestamp diverges from timestamp (shifted backward by 100s)
        for (long version = 0; version <= 25; version++) {
            long authoritativeTime = commitTimestamp(version);
            long staleTimestamp = authoritativeTime - 100_000L;
            writeCommit(fileSystem, tableLocation, version, staleTimestamp, OptionalLong.of(authoritativeTime));
        }
        writeLastCheckpoint(fileSystem, tableLocation, 20);

        // Before _last_checkpoint (head search): uses inCommitTimestamp over commitInfo.timestamp
        assertThat(findLatestVersionUsingTemporal(fileSystem, tableLocation, commitTimestamp(5))).isEqualTo(5);
        assertThat(findLatestVersionUsingTemporal(fileSystem, tableLocation, commitTimestamp(0))).isEqualTo(0);
        assertThat(findLatestVersionUsingTemporal(fileSystem, tableLocation, commitTimestamp(19))).isEqualTo(19);
        assertTrinoExceptionThrownBy(() -> findLatestVersionUsingTemporal(fileSystem, tableLocation, commitTimestamp(0) - 1))
                .hasErrorCode(INVALID_ARGUMENTS);

        // At and after _last_checkpoint (tail search)
        assertThat(findLatestVersionUsingTemporal(fileSystem, tableLocation, commitTimestamp(20))).isEqualTo(20);
        assertThat(findLatestVersionUsingTemporal(fileSystem, tableLocation, commitTimestamp(23))).isEqualTo(23);

        // Whole-transactions fallback (delete _last_checkpoint and v0)
        fileSystem.deleteFile(Location.of(getTransactionLogDir(tableLocation)).appendPath(LAST_CHECKPOINT_FILENAME));
        fileSystem.deleteFile(getTransactionLogJsonEntryPath(getTransactionLogDir(tableLocation), 0));
        assertThat(findLatestVersionUsingTemporal(fileSystem, tableLocation, commitTimestamp(5))).isEqualTo(5);
        assertTrinoExceptionThrownBy(() -> findLatestVersionUsingTemporal(fileSystem, tableLocation, commitTimestamp(1) - 1))
                .hasErrorCode(INVALID_ARGUMENTS);
    }

    @Test
    public void testDuplicateTimestamps()
            throws Exception
    {
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = memoryFactory.create(IDENTITY);
        String tableLocation = "memory:///duplicate_timestamps";

        // Place ties so binary search midpoints land strictly inside each tied range (v9 in 7..10, v29 in 28..30),
        // and include a tie spanning _last_checkpoint (20..22).
        for (long version = 0; version <= 40; version++) {
            long timestamp;
            if (version >= 7 && version <= 10) {
                timestamp = commitTimestamp(7);
            }
            else if (version >= 20 && version <= 22) {
                timestamp = commitTimestamp(20);
            }
            else if (version >= 28 && version <= 30) {
                timestamp = commitTimestamp(28);
            }
            else {
                timestamp = commitTimestamp(version);
            }
            writeCommit(fileSystem, tableLocation, version, timestamp, OptionalLong.empty());
        }
        writeLastCheckpoint(fileSystem, tableLocation, 20);

        // Head search returns the latest version matching the duplicate timestamp
        assertThat(findLatestVersionUsingTemporal(fileSystem, tableLocation, commitTimestamp(7))).isEqualTo(10);
        // Exact checkpoint timestamp advances past later commits with the same timestamp
        assertThat(findLatestVersionUsingTemporal(fileSystem, tableLocation, commitTimestamp(20))).isEqualTo(22);
        // Tail search returns the latest version matching the duplicate timestamp
        assertThat(findLatestVersionUsingTemporal(fileSystem, tableLocation, commitTimestamp(28))).isEqualTo(30);
    }

    @Test
    public void testIoExceptionPropagation()
            throws Exception
    {
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = memoryFactory.create(IDENTITY);
        String tableLocation = "memory:///io_exception";
        writeCommits(fileSystem, tableLocation, 0, 10);
        writeLastCheckpoint(fileSystem, tableLocation, 10);

        TrinoFileSystem failingFileSystem = new ForwardingTrinoFileSystem(fileSystem)
        {
            @Override
            public TrinoInputFile newInputFile(Location location)
            {
                if (location.fileName().equals(commitFileName(9))) {
                    return new MemoryInputFile(location, Slices.EMPTY_SLICE)
                    {
                        @Override
                        public long length()
                                throws IOException
                        {
                            throw new IOException("Simulated storage failure");
                        }
                    };
                }
                return super.newInputFile(location);
            }
        };

        assertThatThrownBy(() -> findLatestVersionUsingTemporal(failingFileSystem, tableLocation, commitTimestamp(3)))
                .isInstanceOf(IOException.class)
                .hasMessage("Simulated storage failure");
    }

    private static long commitTimestamp(long version)
    {
        return BASE_TIMESTAMP + version * TIMESTAMP_STEP;
    }

    private static String commitFileName(long version)
    {
        return "%020d.json".formatted(version);
    }

    private static void writeCommits(TrinoFileSystem fileSystem, String tableLocation, long startVersion, long endVersion)
            throws IOException
    {
        for (long version = startVersion; version <= endVersion; version++) {
            writeCommit(fileSystem, tableLocation, version, commitTimestamp(version), OptionalLong.empty());
        }
    }

    private static void writeCommitsWithMissingInfo(TrinoFileSystem fileSystem, String tableLocation, long startVersion, long endVersion, Set<Long> missingCommitInfoVersions)
            throws IOException
    {
        for (long version = startVersion; version <= endVersion; version++) {
            if (missingCommitInfoVersions.contains(version)) {
                writeRawFile(
                        fileSystem,
                        getTransactionLogJsonEntryPath(getTransactionLogDir(tableLocation), version),
                        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n");
            }
            else {
                writeCommit(fileSystem, tableLocation, version, commitTimestamp(version), OptionalLong.empty());
            }
        }
    }

    private static void writeCommit(TrinoFileSystem fileSystem, String tableLocation, long version, long timestamp, OptionalLong inCommitTimestamp)
            throws IOException
    {
        String inCommitField = inCommitTimestamp.isPresent()
                ? ",\"inCommitTimestamp\":" + inCommitTimestamp.orElseThrow()
                : "";
        String content = "{\"commitInfo\":{\"timestamp\":%d%s,\"operation\":\"WRITE\"}}\n".formatted(timestamp, inCommitField);
        writeRawFile(fileSystem, getTransactionLogJsonEntryPath(getTransactionLogDir(tableLocation), version), content);
    }

    private static void writeLastCheckpoint(TrinoFileSystem fileSystem, String tableLocation, long version)
            throws IOException
    {
        Location path = Location.of(getTransactionLogDir(tableLocation)).appendPath(LAST_CHECKPOINT_FILENAME);
        writeRawFile(fileSystem, path, "{\"version\":%d,\"size\":1}\n".formatted(version));
    }

    private static void writeRawFile(TrinoFileSystem fileSystem, Location location, String content)
            throws IOException
    {
        fileSystem.newOutputFile(location).createOrOverwrite(content.getBytes(UTF_8));
    }

    private static void assertFindVersion(
            TestingTelemetry telemetry,
            TrinoFileSystem fileSystem,
            String tableLocation,
            long epochMillis,
            long expectedVersion,
            Multiset<FileOperation> expectedOperations)
            throws Exception
    {
        AtomicLong version = new AtomicLong();
        List<SpanData> spans = telemetry.captureSpans(() -> version.set(findLatestVersionUsingTemporal(fileSystem, tableLocation, epochMillis)));
        assertThat(version.get()).isEqualTo(expectedVersion);
        assertMultisetsEqual(getOperations(spans), expectedOperations);
    }

    private static Multiset<FileOperation> getOperations(List<SpanData> spans)
    {
        return spans.stream()
                .filter(span -> span.getName().startsWith("InputFile.") || span.getName().startsWith("FileSystem."))
                .map(span -> {
                    String location = requireNonNull(span.getAttributes().get(FILE_LOCATION), "FILE_LOCATION is null");
                    String path = location.endsWith("/_delta_log")
                            ? "_delta_log"
                            : location.replaceFirst(".*/_delta_log/", "");
                    return new FileOperation(path, span.getName());
                })
                .collect(toCollection(HashMultiset::create));
    }

    private static List<FileOperation> commitReadOperations(long... versions)
    {
        ImmutableList.Builder<FileOperation> operations = ImmutableList.builder();
        for (long version : versions) {
            String fileName = commitFileName(version);
            operations.add(new FileOperation(fileName, "InputFile.length"));
            operations.add(new FileOperation(fileName, "InputFile.newStream"));
        }
        return operations.build();
    }

    private record FileOperation(String path, String operationType)
    {
        FileOperation
        {
            requireNonNull(path, "path is null");
            requireNonNull(operationType, "operationType is null");
        }
    }
}
