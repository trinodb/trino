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

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.plugin.deltalake.transactionlog.checkpoint.LastCheckpoint;
import io.trino.spi.TrinoException;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Stream;

import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.readLastCheckpoint;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.extractCommitVersion;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogDir;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogJsonEntryPath;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.TransactionLogTail.getEntriesFromJson;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.util.Comparator.comparingLong;

public final class TemporalTimeTravelUtil
{
    private static final long VERSION_NOT_FOUND = -1;

    private TemporalTimeTravelUtil() {}

    /**
     * Finds the latest version where the commit timestamp is less than or equal to the given {@code epochMillis}:
     * <ul>
     *     <li>If {@code _last_checkpoint} exists in {@code _delta_log} and its commit JSON contains {@code commitInfo}:
     *         <ul>
     *             <li>If the checkpoint commit timestamp is less than or equal to {@code epochMillis}, the target version is at or after the checkpoint; proceed with {@code searchTowardsTail}.</li>
     *             <li>If the checkpoint commit timestamp is greater than {@code epochMillis}, the target version is before the checkpoint; proceed with {@code searchTowardsHead}.</li>
     *         </ul>
     *     </li>
     *     <li>Otherwise (no {@code _last_checkpoint}, or the checkpoint commit has no {@code commitInfo}):
     *         <ul>
     *             <li>If the earliest (version 0) transaction log exists, search forward from version 0.</li>
     *             <li>If version 0 does not exist, list commit files under {@code _delta_log} and binary search them.</li>
     *         </ul>
     *     </li>
     * </ul>
     *
     * <p>This assumes commit timestamps are monotonically non-decreasing with commit version.</p>
     *
     * <p>If no version is found with a commit timestamp less than or equal to {@code epochMillis},
     * a {@link TrinoException} with error code {@code INVALID_ARGUMENTS} is thrown,
     * indicating that the table did not exist yet at the specified time or the version at that time is expired.</p>
     */
    public static long findLatestVersionUsingTemporal(TrinoFileSystem fileSystem, String tableLocation, long epochMillis)
            throws IOException
    {
        long version = findLatestVersionUsingTemporalInternal(fileSystem, tableLocation, epochMillis);
        if (version >= 0) {
            return version;
        }

        throw new TrinoException(INVALID_ARGUMENTS, format("No temporal version history at or before %s", Instant.ofEpochMilli(epochMillis)));
    }

    private static long findLatestVersionUsingTemporalInternal(TrinoFileSystem fileSystem, String tableLocation, long epochMillis)
            throws IOException
    {
        String transactionLogDir = getTransactionLogDir(tableLocation);
        CommitProber versionProber = version -> probeCommit(fileSystem, version, version, fileSystem.newInputFile(getTransactionLogJsonEntryPath(transactionLogDir, version)));

        Optional<LastCheckpoint> lastCheckpoint = readLastCheckpoint(fileSystem, tableLocation);
        if (lastCheckpoint.isPresent()) {
            long entryNumber = lastCheckpoint.orElseThrow().version();
            switch (versionProber.probe(entryNumber)) {
                case CommitProbe.MissingFile _ -> throw new MissingTransactionLogException(getTransactionLogJsonEntryPath(transactionLogDir, entryNumber).toString());
                case CommitProbe.Timestamp(_, long checkpointVersion, long commitTimeMillis) -> {
                    if (commitTimeMillis <= epochMillis) {
                        return searchTowardsTail(versionProber, checkpointVersion + 1, epochMillis, checkpointVersion);
                    }
                    return searchTowardsHead(versionProber, checkpointVersion - 1, epochMillis);
                }
                case CommitProbe.NoCommitInfo _ -> {}
            }
        }

        return switch (versionProber.probe(0)) {
            case CommitProbe.MissingFile _ -> findLatestVersionFromWholeTransactions(fileSystem, transactionLogDir, epochMillis);
            case CommitProbe.NoCommitInfo _ -> searchTowardsTail(versionProber, 1, epochMillis, VERSION_NOT_FOUND);
            case CommitProbe.Timestamp(_, _, long commitTimeMillis) -> {
                if (commitTimeMillis > epochMillis) {
                    yield VERSION_NOT_FOUND;
                }
                yield searchTowardsTail(versionProber, 1, epochMillis, 0);
            }
        };
    }

    private static long searchTowardsHead(CommitProber prober, long end, long epochMillis)
            throws IOException
    {
        // Exponentially step backward from checkpoint - 1 to bracket the target in
        // O(log(checkpoint - target)) probes (when commits carry commitInfo) without
        // hitting expired log prefixes when querying recent commits.
        long hi = end;
        long step = 1;

        while (hi >= 0) {
            long probe = hi - Math.min(hi, step - 1);
            switch (probeFirstWithTimestamp(prober, probe, hi, false)) {
                case CommitProbe.MissingFile _ -> {
                    return binarySearchRange(prober, probe + 1, hi, epochMillis, VERSION_NOT_FOUND, true);
                }
                case CommitProbe.Timestamp(long index, long version, long commitTimeMillis) -> {
                    if (commitTimeMillis <= epochMillis) {
                        return binarySearchRange(prober, index + 1, hi, epochMillis, version, true);
                    }
                    hi = probe - 1;
                }
                case CommitProbe.NoCommitInfo _ -> hi = probe - 1;
            }
            step *= 2;
        }

        return VERSION_NOT_FOUND;
    }

    private static long searchTowardsTail(CommitProber prober, long start, long epochMillis, long initialBest)
            throws IOException
    {
        // Exponentially step forward to bracket the target in O(log(target - start)) probes
        // (when commits carry commitInfo), then binary search the bracket.
        long best = initialBest;
        long lo = start;
        long step = 1;
        while (true) {
            long probe = lo + step - 1;
            switch (probeFirstWithTimestamp(prober, probe, Long.MAX_VALUE, true)) {
                case CommitProbe.MissingFile _, CommitProbe.NoCommitInfo _ -> {
                    return binarySearchRange(prober, lo, probe - 1, epochMillis, best, false);
                }
                case CommitProbe.Timestamp(long index, long version, long commitTimeMillis) -> {
                    if (commitTimeMillis > epochMillis) {
                        return binarySearchRange(prober, lo, probe - 1, epochMillis, best, false);
                    }
                    best = version;
                    lo = index + 1;
                }
            }
            step *= 2;
        }
    }

    private static long binarySearchRange(
            CommitProber prober,
            long lo,
            long hi,
            long epochMillis,
            long initialBest,
            boolean missingMeansExpired)
            throws IOException
    {
        long best = initialBest;
        while (lo <= hi) {
            long mid = lo + (hi - lo) / 2;
            switch (probeFirstWithTimestamp(prober, mid, hi, !missingMeansExpired)) {
                case CommitProbe.MissingFile _ -> {
                    if (missingMeansExpired) {
                        lo = mid + 1;
                    }
                    else {
                        hi = mid - 1;
                    }
                }
                case CommitProbe.Timestamp(long index, long version, long commitTimeMillis) -> {
                    if (commitTimeMillis <= epochMillis) {
                        best = version;
                        lo = index + 1;
                    }
                    else {
                        hi = mid - 1;
                    }
                }
                case CommitProbe.NoCommitInfo _ -> hi = mid - 1;
            }
        }
        return best;
    }

    private static CommitProbe probeFirstWithTimestamp(CommitProber prober, long start, long end, boolean stopOnMissing)
            throws IOException
    {
        CommitProbe first = prober.probe(start);
        if (!(first instanceof CommitProbe.NoCommitInfo)) {
            return first;
        }
        for (long index = start + 1; index <= end; index++) {
            CommitProbe probe = prober.probe(index);
            if (probe instanceof CommitProbe.Timestamp) {
                return probe;
            }
            if (probe instanceof CommitProbe.MissingFile && stopOnMissing) {
                return CommitProbe.NO_COMMIT_INFO;
            }
        }
        return CommitProbe.NO_COMMIT_INFO;
    }

    // Used when version 0 does not exist and _last_checkpoint is absent or its commit has no commitInfo.
    private static long findLatestVersionFromWholeTransactions(TrinoFileSystem fileSystem, String transactionLogDir, long epochMillis)
            throws IOException
    {
        FileIterator fileIterator = fileSystem.listFiles(Location.of(transactionLogDir));
        ImmutableList.Builder<CommitLogFile> unsortedCommitFiles = ImmutableList.builder();
        while (fileIterator.hasNext()) {
            FileEntry entry = fileIterator.next();
            OptionalLong commitVersion = extractCommitVersion(entry.location().fileName());
            if (commitVersion.isPresent()) {
                unsortedCommitFiles.add(new CommitLogFile(commitVersion.orElseThrow(), entry.location(), entry.length()));
            }
        }
        List<CommitLogFile> commitFiles = ImmutableList.sortedCopyOf(comparingLong(CommitLogFile::version), unsortedCommitFiles.build());
        if (commitFiles.isEmpty()) {
            return VERSION_NOT_FOUND;
        }

        CommitProber listProber = index -> {
            CommitLogFile commitFile = commitFiles.get(toIntExact(index));
            // Predeclared length avoids an InputFile.length call in getEntriesFromJson (so MissingFile cannot occur here;
            // a file deleted after listing fails later when opening its stream in TransactionLogEntries).
            return probeCommit(fileSystem, index, commitFile.version(), fileSystem.newInputFile(commitFile.location(), commitFile.length()));
        };
        return binarySearchRange(listProber, 0, commitFiles.size() - 1, epochMillis, VERSION_NOT_FOUND, true);
    }

    private static CommitProbe probeCommit(TrinoFileSystem fileSystem, long index, long entryNumber, TrinoInputFile inputFile)
            throws IOException
    {
        // TODO: open the stream directly and catch FileNotFoundException instead of calling getEntriesFromJson to avoid the extra InputFile.length call
        Optional<TransactionLogEntries> entries = getEntriesFromJson(entryNumber, inputFile, DataSize.ofBytes(0));
        if (entries.isEmpty()) {
            return CommitProbe.MISSING_FILE;
        }
        try (Stream<DeltaLakeTransactionLogEntry> logEntries = entries.orElseThrow().getEntries(fileSystem)) {
            return logEntries.map(DeltaLakeTransactionLogEntry::getCommitInfo)
                    .filter(Objects::nonNull)
                    .findFirst()
                    .map(TemporalTimeTravelUtil::getCommitInfoTimestamp)
                    .<CommitProbe>map(commitTimeMillis -> new CommitProbe.Timestamp(index, entryNumber, commitTimeMillis))
                    .orElse(CommitProbe.NO_COMMIT_INFO);
        }
    }

    // https://github.com/delta-io/delta/blob/master/PROTOCOL.md#in-commit-timestamps
    // Use the inCommitTimestamps if exists, otherwise use the timestamp in commitInfo
    private static long getCommitInfoTimestamp(CommitInfoEntry commitInfoEntry)
    {
        return commitInfoEntry.inCommitTimestamp().orElse(commitInfoEntry.timestamp());
    }

    private record CommitLogFile(long version, Location location, long length) {}

    @FunctionalInterface
    private interface CommitProber
    {
        CommitProbe probe(long index)
                throws IOException;
    }

    private sealed interface CommitProbe
    {
        CommitProbe MISSING_FILE = new MissingFile();
        CommitProbe NO_COMMIT_INFO = new NoCommitInfo();

        record MissingFile()
                implements CommitProbe {}

        record NoCommitInfo()
                implements CommitProbe {}

        record Timestamp(long index, long version, long commitTimeMillis)
                implements CommitProbe {}
    }
}
