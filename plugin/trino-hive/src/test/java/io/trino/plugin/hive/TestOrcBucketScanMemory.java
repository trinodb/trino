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
package io.trino.plugin.hive;

import io.trino.filesystem.Location;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.metadata.Split;
import io.trino.metadata.TableHandle;
import io.trino.orc.OrcRecordReader;
import io.trino.orc.OrcWriterOptions;
import io.trino.orc.metadata.CompressionKind;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.HivePageSourceProvider.BucketAdaptation;
import io.trino.plugin.hive.HiveSplit.BucketConversion;
import io.trino.plugin.hive.orc.OrcPageSource;
import io.trino.plugin.hive.orc.OrcPageSourceFactory;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.spi.Page;
import io.trino.spi.SplitWeight;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.MemoryUsageReportingPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.PARTITION_KEY;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.StagedHiveScan.inCall;
import static io.trino.plugin.hive.StagedHiveScan.read;
import static io.trino.plugin.hive.StagedHiveScan.sha256;
import static io.trino.plugin.hive.StagedHiveScan.writeOrc;
import static io.trino.plugin.hive.acid.AcidTransaction.NO_ACID_TRANSACTION;
import static io.trino.plugin.hive.util.HiveBucketing.BucketingVersion.BUCKETING_V1;
import static io.trino.plugin.hive.util.HiveBucketing.getHiveBucket;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A discarded final page can leave the only releasable reservation in the current stripe.
final class TestOrcBucketScanMemory
{
    private static final int MIB = 1 << 20;
    private static final int KEY_BYTES = 9 * MIB;
    private static final HiveColumnHandle KEY = createBaseColumn("x", 0, HIVE_STRING, VARCHAR, REGULAR, Optional.empty());

    @Test
    @Timeout(60)
    void testDiscardedLastPage(@TempDir Path directory)
            throws Exception
    {
        Location file = Location.of("local:///buckets/p=a/000000_0");
        Path path = directory.resolve(file.path());
        // Cross the default 8 MiB tiny file and stream thresholds with one uncompressed value.
        write(path, List.of("x".repeat(KEY_BYTES)));
        long size = Files.size(path);
        String digest = sha256(path);
        assertThat(size).isBetween((long) KEY_BYTES, 10L * MIB);

        // Physical file 0 feeds table buckets 0 and 2. The only row belongs to 0.
        assertThat(BackgroundHiveSplitLoader.getBucketNumber(file.fileName())).contains(0);
        assertThat(HiveSplitManager.isBucketCountCompatible(4, 2)).isTrue();
        var conversion = new BucketConversion(BUCKETING_V1, 4, 2, List.of(KEY));
        var split = new Split(TEST_CATALOG_HANDLE, new HiveSplit(
                "p=a",
                file.toString(),
                0,
                size,
                size,
                Files.getLastModifiedTime(path).toMillis(),
                new Schema(ORC.getSerde(), false, Map.of()),
                List.of(new HivePartitionKey("p", "a")),
                OptionalInt.of(2),
                OptionalInt.of(2),
                false,
                Map.of(),
                Optional.of(conversion),
                Optional.empty(),
                Optional.empty(),
                SplitWeight.standard()));
        var partitioning = new HiveTablePartitioning(true, BUCKETING_V1, 4, List.of(KEY), false, List.of(), false);
        var partition = createBaseColumn("p", -1, HIVE_STRING, VARCHAR, PARTITION_KEY, Optional.empty());
        var handle = new TableHandle(
                TEST_CATALOG_HANDLE,
                new HiveTableHandle("test", "buckets", Map.of("bucketing_version", "1"), List.of(partition), List.of(KEY), Optional.of(partitioning)),
                new HiveTransactionHandle(false));
        var config = new HiveConfig();
        var stats = new ReadStats();
        var factory = new OrcPageSourceFactory(new OrcReaderConfig(), new LocalFileSystemFactory(directory), stats, config);
        var hive = new HivePageSourceProvider(TESTING_TYPE_MANAGER, config, Set.of(factory));

        try (var source = new DiscardProbe(hive, handle, split)) {
            source.poll();
        }
        assertThat(stats.bucketBytes).isGreaterThanOrEqualTo((long) KEY_BYTES);
        assertThat(sha256(path)).isEqualTo(digest);
    }

    @Test
    void testDiscardBoundaries(@TempDir Path directory)
            throws Exception
    {
        // ORC starts with one row. Physical bucket 0 feeds table buckets 0 and 2.
        Location file = Location.of("local:///buckets/p=a/000000_0");
        Path path = directory.resolve(file.path());
        write(path, List.of("x", "z"));
        String digest = sha256(path);
        var factory = new OrcPageSourceFactory(new OrcReaderConfig(), new LocalFileSystemFactory(directory), new ReadStats(), new HiveConfig());
        for (int keep : List.of(2, 0)) {
            var adapter = new BucketAdapter(new BucketAdaptation(new int[] {0}, List.of(HIVE_STRING), BUCKETING_V1, 4, 2, keep));
            var projected = TransformConnectorPageSource.builder().column(0).forceTransforms().build(open(factory, file, path));
            var filtered = TransformConnectorPageSource.create(projected, adapter::filterPageToEligibleRowsOrDiscard);
            try (var source = new MemoryUsageReportingPageSource(filtered, MemoryContext.NO_LIMIT)) {
                SourcePage first = source.getNextSourcePage();
                assertThat(source.getCompletedPositions()).hasValue(1);
                assertThat(source.isFinished()).isFalse();
                if (keep == 2) {
                    assertThat(first).isNull();
                    assertThat(source.isBlocked().isDone()).isTrue();
                    assertKey(source.getNextSourcePage(), "z");
                    assertThat(source.isFinished()).isFalse();
                    assertThat(source.getNextSourcePage()).isNull();
                }
                else {
                    assertKey(first, "x");
                    assertThat(source.getNextSourcePage()).isNull();
                }
                assertThat(source.getCompletedPositions()).hasValue(2);
                assertThat(source.isFinished()).isTrue();
            }
        }

        // An opaque layer below the discard hides the cursor. Leave EOF to the caller.
        var opaque = new MemoryUsageReportingPageSource(open(factory, file, path), MemoryContext.NO_LIMIT);
        try (var source = TransformConnectorPageSource.create(opaque, _ -> null)) {
            assertThat(source.getNextSourcePage()).isNull();
            assertThat(source.getNextSourcePage()).isNull();
            assertThat(source.getCompletedPositions()).hasValue(2);
            assertThat(source.isFinished()).isFalse();
            assertThat(source.getNextSourcePage()).isNull();
            assertThat(source.isFinished()).isTrue();
        }

        // A transform can return a lazy page, including a non-null empty selection.
        for (boolean empty : List.of(false, true)) {
            try (var source = TransformConnectorPageSource.create(open(factory, file, path), page -> {
                if (empty) {
                    page.selectPositions(new int[0], 0, 0);
                }
                return page;
            })) {
                assertThat(source.getNextSourcePage()).isNotNull();
                SourcePage last = source.getNextSourcePage();
                assertThat(source.isFinished()).isFalse();
                assertThat(last.getSizeInBytes()).isZero();
                if (empty) {
                    assertThat(last.getPage().getPositionCount()).isZero();
                }
                else {
                    assertKey(last, "z");
                }
                assertThat(source.getNextSourcePage()).isNull();
                assertThat(source.isFinished()).isTrue();
            }
        }

        var failure = new IllegalStateException("transform failed");
        try (var source = TransformConnectorPageSource.create(open(factory, file, path), _ -> {
            throw failure;
        })) {
            assertThatThrownBy(source::getNextSourcePage).isSameAs(failure);
            assertThat(source.isFinished()).isTrue();
            assertThat(source.getCompletedPositions()).hasValue(1);
        }
        assertThat(sha256(path)).isEqualTo(digest);
    }

    private static ConnectorPageSource open(OrcPageSourceFactory factory, Location file, Path path)
            throws IOException
    {
        long size = Files.size(path);
        return factory.createPageSource(
                        SESSION,
                        file,
                        0,
                        size,
                        size,
                        Files.getLastModifiedTime(path).toMillis(),
                        new Schema(ORC.getSerde(), false, Map.of()),
                        List.of(KEY),
                        TupleDomain.all(),
                        Optional.empty(),
                        OptionalInt.of(0),
                        true,
                        NO_ACID_TRANSACTION,
                        MemoryContext.NO_LIMIT)
                .orElseThrow();
    }

    private static void assertKey(SourcePage page, String key)
    {
        assertThat(page.getPositionCount()).isOne();
        assertThat(page.getChannelCount()).isOne();
        assertThat(page.getBlock(0).isNull(0)).isFalse();
        assertThat(VARCHAR.getSlice(page.getBlock(0), 0).toStringUtf8()).isEqualTo(key);
    }

    private static void write(Path path, List<String> keys)
            throws IOException
    {
        var block = VARCHAR.createBlockBuilder(null, keys.size());
        keys.forEach(key -> VARCHAR.writeString(block, key));
        Page page = new Page(block.build());
        for (int position = 0; position < keys.size(); position++) {
            assertThat(getHiveBucket(BUCKETING_V1, 2, List.of(HIVE_STRING.getTypeInfo()), page, position)).isZero();
            assertThat(getHiveBucket(BUCKETING_V1, 4, List.of(HIVE_STRING.getTypeInfo()), page, position)).isEqualTo(2 * position);
        }
        var writer = writeOrc(path, List.of(KEY.getName()), List.of(VARCHAR), CompressionKind.NONE, new OrcWriterOptions(), output -> output.write(page));
        assertThat(writer.getFileRowCount()).isEqualTo(keys.size());
        assertThat(writer.getStripeOffsets()).hasSize(1);
    }

    private static final class ReadStats
            extends FileFormatDataSourceStats
    {
        private long bucketBytes;

        @Override
        public void readDataBytesPerSecond(long bytes, long nanos)
        {
            super.readDataBytesPerSecond(bytes, nanos);
            assertThat(inCall(OrcPageSource.class, "finishIfLastPageDiscarded")).isFalse();
            if (inCall(BucketAdapter.class, "filterPageToEligibleRowsOrDiscard")) {
                bucketBytes += bytes;
            }
        }
    }

    /// Opens the split through Hive with a recording split context and polls it once. The
    /// bucket filter discards the only page, and advancing past it releases the 9 MiB stripe
    /// inside that same poll, so the engine sees the release before the poll returns and never
    /// waits for a grant. The engine half, that a finished reader closes without a grant, is
    /// TestScanPendingMemory#testFinishedReaderClosesWithoutGrant.
    private static final class DiscardProbe
            implements AutoCloseable
    {
        private final List<Long> reports = new ArrayList<>();
        private final ConnectorPageSource source;
        private final OrcRecordReader reader;
        private AggregatedMemoryContext stripe;
        private long bytesAtDiscard;
        private int polls;
        private int closes;

        DiscardProbe(HivePageSourceProvider hive, TableHandle handle, Split split)
        {
            source = hive.createPageSource(
                    handle.transaction(),
                    SESSION,
                    split.getConnectorSplit(),
                    handle.connectorHandle(),
                    Optional.empty(),
                    List.of(KEY),
                    DynamicFilter.EMPTY,
                    this::report);
            try {
                assertThat(source).isInstanceOf(TransformConnectorPageSource.class);
                var orc = (OrcPageSource) read(source, "connectorPageSource");
                reader = (OrcRecordReader) read(orc, "recordReader");
                assertThat(reader.hasReadLastPage()).isFalse();
                assertThat(reader.getFileRowCount()).isOne();
                assertThat(reader.getReaderRowCount()).isOne();
                assertThat(reader.getTotalDataLength()).isGreaterThanOrEqualTo((long) KEY_BYTES);
                assertThat(reader.getSplitLength()).isEqualTo(((HiveSplit) split.getConnectorSplit()).getLength());
                assertThat(reports).isEmpty();
                assertThat(source.getMemoryUsage()).isZero();
            }
            catch (Throwable failure) {
                closeAllSuppress(failure, source);
                throw failure;
            }
        }

        private void report(long bytes)
        {
            // Every report comes from the first poll
            assertThat(polls).isOne();
            if (bytes == 9L * MIB) {
                assertThat(inCall(BucketAdapter.class, "filterPageToEligibleRowsOrDiscard")).isTrue();
            }
            if (bytes == 0) {
                // The child context propagates its release before clearing its own bytes.
                assertThat(inCall(OrcPageSource.class, "finishIfLastPageDiscarded")).isTrue();
                assertThat(inCall(OrcRecordReader.class, "advanceToNextStripe")).isTrue();
                assertThat(source.isFinished()).isFalse();
                assertThat(source.isBlocked().isDone()).isTrue();
                assertThat(source.getCompletedPositions()).hasValue(1);
                assertThat(closes).isZero();
                bytesAtDiscard = source.getCompletedBytes();
                assertThat(bytesAtDiscard).isGreaterThanOrEqualTo((long) KEY_BYTES);
                stripe = (AggregatedMemoryContext) read(reader, "currentStripeMemoryContext");
                assertThat(stripe.getBytes()).isGreaterThan(8L * MIB).isLessThan(9L * MIB);
                assertThat(source.getMemoryUsage()).isEqualTo(stripe.getBytes());
                assertThat(reports).containsExactly((long) MIB, 9L * MIB);
            }
            reports.add(bytes);
        }

        void poll()
        {
            polls++;
            SourcePage page = source.getNextSourcePage();
            assertThat(page).isNull();
            assertThat(reports).containsExactly((long) MIB, 9L * MIB, 0L);
            assertThat(source.getCompletedPositions()).hasValue(1);
            assertThat(source.isBlocked().isDone()).isTrue();
            assertThat(reader.getFilePosition()).isOne();
            assertThat(source.getCompletedBytes()).isEqualTo(bytesAtDiscard);
            assertThat(source.isFinished()).isTrue();
            assertThat(stripe.getBytes()).isZero();
            assertThat(reader.hasReadLastPage()).isFalse();
            assertThat(source.getMemoryUsage()).isZero();
            assertThat(closes).isZero();
        }

        @Override
        public void close()
                throws IOException
        {
            closes++;
            source.close();
            assertThat(polls).isOne();
            assertThat(closes).isOne();
            assertThat(reports).containsExactly((long) MIB, 9L * MIB, 0L);
        }
    }
}
