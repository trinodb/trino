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
package io.trino.orc;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.filesystem.local.LocalOutputFile;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.orc.OrcWriteValidation.OrcWriteValidationMode;
import io.trino.orc.metadata.ColumnMetadata;
import io.trino.orc.metadata.CompressionKind;
import io.trino.orc.metadata.Footer;
import io.trino.orc.metadata.MetadataReader;
import io.trino.orc.metadata.OrcColumnId;
import io.trino.orc.metadata.OrcMetadataReader;
import io.trino.orc.metadata.OrcType;
import io.trino.orc.metadata.PostScript.HiveWriterVersion;
import io.trino.orc.metadata.RowGroupIndex;
import io.trino.orc.metadata.Stream;
import io.trino.orc.metadata.StripeFooter;
import io.trino.orc.metadata.StripeInformation;
import io.trino.orc.metadata.statistics.BloomFilter;
import io.trino.orc.metadata.statistics.ColumnStatistics;
import io.trino.orc.stream.OrcDataReader;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.SqlRow;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.orc.OrcReader.MAX_BATCH_SIZE;
import static io.trino.orc.OrcWriteValidation.OrcWriteValidationMode.HASHED;
import static io.trino.orc.metadata.Stream.StreamKind.BLOOM_FILTER;
import static io.trino.orc.metadata.Stream.StreamKind.BLOOM_FILTER_UTF8;
import static io.trino.orc.metadata.Stream.StreamKind.DICTIONARY_COUNT;
import static io.trino.orc.metadata.Stream.StreamKind.ROW_INDEX;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.RowType.field;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestStripeReader
{
    private static final OrcReaderOptions UNCACHED_OPTIONS = new OrcReaderOptions().withTinyStripeThreshold(DataSize.ofBytes(0));
    private static final int ROW_GROUP_SIZE = 10_000;

    @Test
    @SuppressWarnings("deprecation")
    public void testFullyPrunedStripesSkipData()
            throws Exception
    {
        try (TempFile tempFile = new TempFile()) {
            writeMultiStripeTestFile(tempFile.getFile(), 3, 3, 8, -1, true);

            for (boolean lazyReadSmallRanges : ImmutableList.of(true, false)) {
                OrcReaderOptions options = UNCACHED_OPTIONS
                        .withLazyReadSmallRanges(lazyReadSmallRanges);
                List<StripeInformation> stripes = readStripeInfos(tempFile.getFile(), options);
                assertThat(stripes).hasSize(3);

                // col0 stripe min/max is [0..20999], while row groups are [0..999], [10000..10999], [20000..20999].
                // Value 7500 passes stripe stats in every stripe, then prunes 100% of row groups in StripeReader.
                OrcPredicate predicate = TupleDomainOrcPredicate.builder()
                        .addColumn(new OrcColumnId(1), Domain.singleValue(BIGINT, 7500L))
                        .build();

                AggregatedMemoryContext memoryUsage = newSimpleAggregatedMemoryContext();
                try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), options, stripes)) {
                    OrcReader reader = OrcReader.createOrcReader(dataSource, options).orElseThrow();
                    dataSource.resetCounters();
                    List<OrcColumn> columns = reader.getRootColumn().getNestedColumns();
                    try (OrcRecordReader recordReader = reader.createRecordReader(
                            columns,
                            Collections.nCopies(columns.size(), BIGINT),
                            false,
                            predicate,
                            DateTimeZone.UTC,
                            memoryUsage,
                            MAX_BATCH_SIZE,
                            RuntimeException::new)) {
                        assertThat(recordReader.nextPage()).isNull();
                    }

                    assertThat(dataSource.getDataBytesRead()).isZero();
                    assertThat(dataSource.getIndexBytesRead()).isPositive();
                    assertThat(dataSource.getRequestedStreamIds())
                            .noneMatch(streamId -> streamId.getStreamKind() == BLOOM_FILTER || streamId.getStreamKind() == BLOOM_FILTER_UTF8)
                            .allMatch(streamId -> streamId.getStreamKind() == ROW_INDEX && streamId.getColumnId().equals(new OrcColumnId(1)));
                }
                assertThat(memoryUsage.getBytes()).isZero();
            }
        }
    }

    @Test
    public void testSelectivePredicateReturnsExpectedRows()
            throws Exception
    {
        try (TempFile tempFile = new TempFile()) {
            int stripeCount = 10;
            int matchingStripe = 7;
            int rowGroupsPerStripe = 3;
            int columnCount = 8;
            writeMultiStripeTestFile(tempFile.getFile(), stripeCount, rowGroupsPerStripe, columnCount, matchingStripe, true);

            OrcReaderOptions options = UNCACHED_OPTIONS;
            List<StripeInformation> stripes = readStripeInfos(tempFile.getFile(), options);
            assertThat(stripes).hasSize(stripeCount);

            // Matches ONLY row group 1 of stripe 7 (values [5000..5999])
            OrcPredicate predicate = TupleDomainOrcPredicate.builder()
                    .addColumn(new OrcColumnId(1), Domain.singleValue(BIGINT, 5500L))
                    .build();

            List<long[]> actualRows;
            try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), options, stripes)) {
                actualRows = readAllRows(dataSource, options, predicate, columnCount);

                // Only the surviving stripe's data section should be touched; pruned stripes read zero data bytes
                long survivingStripeDataLength = stripes.get(matchingStripe).getDataLength();
                assertThat(dataSource.getDataBytesRead()).isGreaterThan(0L).isLessThanOrEqualTo(survivingStripeDataLength);
                for (int stripeIndex = 0; stripeIndex < stripeCount; stripeIndex++) {
                    if (stripeIndex != matchingStripe) {
                        assertThat(dataSource.getDataBytesReadForStripe(stripeIndex)).isZero();
                    }
                }
            }

            List<long[]> expectedRows = readExpectedRowsForRowGroup(tempFile.getFile(), options, matchingStripe, 1, rowGroupsPerStripe, columnCount);
            assertThat(actualRows).hasSize(ROW_GROUP_SIZE);
            assertRowsEqual(actualRows, expectedRows);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testMiddleColumnPredicate()
            throws Exception
    {
        try (TempFile tempFile = new TempFile()) {
            int stripeCount = 2;
            int rowGroupsPerStripe = 3;
            int columnCount = 8;
            writeMultiStripeTestFile(tempFile.getFile(), stripeCount, rowGroupsPerStripe, columnCount, -1, true);

            // Predicate on a middle column (col4 -> OrcColumnId 5) whose min/max spans every row group
            OrcPredicate predicate = TupleDomainOrcPredicate.builder()
                    .addColumn(new OrcColumnId(5), Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, Long.MIN_VALUE + 1)), false))
                    .build();

            OrcReaderOptions referenceOptions = UNCACHED_OPTIONS;
            List<StripeInformation> stripes = readStripeInfos(tempFile.getFile(), referenceOptions);
            List<long[]> expectedRows;
            try (FileOrcDataSource referenceDataSource = new FileOrcDataSource(tempFile.getFile(), referenceOptions)) {
                expectedRows = readAllRows(referenceDataSource, referenceOptions, OrcPredicate.TRUE, columnCount);
            }

            for (boolean lazyReadSmallRanges : ImmutableList.of(true, false)) {
                OrcReaderOptions options = UNCACHED_OPTIONS
                        .withLazyReadSmallRanges(lazyReadSmallRanges);
                try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), options, stripes)) {
                    List<long[]> actualRows = readAllRows(dataSource, options, predicate, columnCount);
                    assertRowsEqual(actualRows, expectedRows);
                    assertThat(dataSource.getReadDiskRangesCallCount()).isEqualTo(stripeCount * 2);
                    assertThat(dataSource.getRequestedStreamIds())
                            .noneMatch(streamId -> streamId.getStreamKind() == BLOOM_FILTER || streamId.getStreamKind() == BLOOM_FILTER_UTF8);
                }
            }
        }
    }

    @Test
    public void testFullScanPreservesSingleCoalescedRead()
            throws Exception
    {
        try (TempFile tempFile = new TempFile()) {
            int stripeCount = 3;
            int rowGroupsPerStripe = 3;
            int columnCount = 8;
            writeMultiStripeTestFile(tempFile.getFile(), stripeCount, rowGroupsPerStripe, columnCount, -1, true);

            OrcReaderOptions options = UNCACHED_OPTIONS;
            List<StripeInformation> stripes = readStripeInfos(tempFile.getFile(), options);
            assertThat(stripes).hasSize(stripeCount);

            List<OrcPredicate> fullScanPredicates = ImmutableList.of(
                    OrcPredicate.TRUE,
                    TupleDomainOrcPredicate.builder().build(),
                    TupleDomainOrcPredicate.builder()
                            .addColumn(new OrcColumnId(1), Domain.all(BIGINT))
                            .build());

            for (OrcPredicate predicate : fullScanPredicates) {
                try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), options, stripes)) {
                    long rowsRead = readRowCount(dataSource, options, predicate);
                    assertThat(rowsRead).isEqualTo((long) stripeCount * rowGroupsPerStripe * ROW_GROUP_SIZE);
                    assertThat(dataSource.getReadDiskRangesCallCount()).isEqualTo(stripeCount);
                    assertThat(dataSource.getRequestedStreamIds())
                            .noneMatch(streamId -> streamId.getStreamKind() == BLOOM_FILTER || streamId.getStreamKind() == BLOOM_FILTER_UTF8);
                }
            }
        }
    }

    @Test
    public void testPredicateOnUnprojectedColumnSkipsPhaseOne()
            throws Exception
    {
        try (TempFile tempFile = new TempFile()) {
            int stripeCount = 2;
            int rowGroupsPerStripe = 3;
            writeMultiStripeTestFile(tempFile.getFile(), stripeCount, rowGroupsPerStripe, 4, -1, true);

            OrcReaderOptions options = UNCACHED_OPTIONS;
            List<StripeInformation> stripes = readStripeInfos(tempFile.getFile(), options);

            // Predicate references col0 (OrcColumnId 1), but only col1 (OrcColumnId 2) is projected in readColumns
            OrcPredicate predicate = TupleDomainOrcPredicate.builder()
                    .addColumn(new OrcColumnId(1), Domain.singleValue(BIGINT, 7500L))
                    .build();

            try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), options, stripes)) {
                OrcReader reader = OrcReader.createOrcReader(dataSource, options).orElseThrow();
                dataSource.resetCounters();
                OrcColumn col1 = reader.getRootColumn().getNestedColumns().get(1);
                long rows = 0;
                try (OrcRecordReader recordReader = reader.createRecordReader(
                        ImmutableList.of(col1),
                        ImmutableList.of(BIGINT),
                        false,
                        predicate,
                        DateTimeZone.UTC,
                        newSimpleAggregatedMemoryContext(),
                        MAX_BATCH_SIZE,
                        RuntimeException::new)) {
                    for (SourcePage page = recordReader.nextPage(); page != null; page = recordReader.nextPage()) {
                        rows += page.getPage().getPositionCount();
                    }
                }
                assertThat(rows).isEqualTo((long) stripeCount * rowGroupsPerStripe * ROW_GROUP_SIZE);
                assertThat(dataSource.getReadDiskRangesCallCount()).isEqualTo(stripeCount);
            }
        }
    }

    @Test
    public void testSingleRowGroupStripeSkipsBloomFilters()
            throws Exception
    {
        try (TempFile tempFile = new TempFile()) {
            writeMultiStripeTestFile(tempFile.getFile(), 2, 1, 4, -1, true);

            OrcReaderOptions options = UNCACHED_OPTIONS;
            List<StripeInformation> stripes = readStripeInfos(tempFile.getFile(), options);
            assertThat(stripes).hasSize(2);
            assertThat(stripes).allSatisfy(stripe -> assertThat(stripe.getNumberOfRows()).isEqualTo(ROW_GROUP_SIZE));

            OrcPredicate predicate = TupleDomainOrcPredicate.builder()
                    .addColumn(new OrcColumnId(2), Domain.singleValue(BIGINT, 500_000L))
                    .setBloomFiltersEnabled(true)
                    .build();

            try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), options, stripes)) {
                long rows = readRowCount(dataSource, options, predicate);
                assertThat(rows).isEqualTo(2L * ROW_GROUP_SIZE);
                assertThat(dataSource.getReadDiskRangesCallCount()).isEqualTo(2);
                assertThat(dataSource.getRequestedStreamIds())
                        .noneMatch(streamId -> streamId.getStreamKind() == BLOOM_FILTER || streamId.getStreamKind() == BLOOM_FILTER_UTF8);
            }
        }
    }

    @Test
    public void testTwoPhasePruningWithCachingOrcDataSource()
            throws Exception
    {
        try (TempFile tempFile = new TempFile()) {
            int stripeCount = 4;
            int matchingStripe = 2;
            int rowGroupsPerStripe = 3;
            int columnCount = 6;
            writeMultiStripeTestFile(tempFile.getFile(), stripeCount, rowGroupsPerStripe, columnCount, matchingStripe, true);

            // Pick a threshold below file size (avoids MemoryOrcDataSource) but above each stripe (enables CachingOrcDataSource)
            List<StripeInformation> stripes = readStripeInfos(tempFile.getFile(), UNCACHED_OPTIONS);
            long maxStripeLength = stripes.stream().mapToLong(StripeInformation::getTotalLength).max().orElseThrow();
            long fileSize = tempFile.getFile().length();
            long threshold = maxStripeLength + 1024;
            assertThat(fileSize).isGreaterThan(threshold);

            OrcReaderOptions options = new OrcReaderOptions()
                    .withTinyStripeThreshold(DataSize.ofBytes(threshold))
                    .withMaxMergeDistance(DataSize.of(64, KILOBYTE));

            try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), options, stripes)) {
                OrcPredicate predicate = TupleDomainOrcPredicate.builder()
                        .addColumn(new OrcColumnId(1), Domain.singleValue(BIGINT, 5500L))
                        .build();

                List<long[]> actualRows = readAllRows(dataSource, options, predicate, columnCount);
                // The cache loads complete stripes and serves the range requests itself.
                assertThat(dataSource.getReadDiskRangesCallCount()).isZero();
                assertThat(dataSource.getDataBytesRead()).isEqualTo(stripes.stream().mapToLong(StripeInformation::getDataLength).sum());
                List<long[]> expectedRows = readExpectedRowsForRowGroup(
                        tempFile.getFile(),
                        UNCACHED_OPTIONS,
                        matchingStripe,
                        1,
                        rowGroupsPerStripe,
                        columnCount);
                assertRowsEqual(actualRows, expectedRows);
            }
        }
    }

    @Test
    public void testBloomFilterSelection()
            throws Exception
    {
        try (TempFile tempFile = new TempFile()) {
            int stripeCount = 3;
            int rowGroupsPerStripe = 3;
            int columnCount = 8;
            writeMultiStripeTestFile(tempFile.getFile(), stripeCount, rowGroupsPerStripe, columnCount, -1, true);

            OrcReaderOptions baseOptions = UNCACHED_OPTIONS;
            List<StripeInformation> stripes = readStripeInfos(tempFile.getFile(), baseOptions);
            assertThat(stripes).hasSize(stripeCount);

            // col1 (OrcColumnId 2) contains even numbers spanning [0..1_000_000] in every row group.
            // 500_001 is inside min/max range but absent from the bloom filter; 500_000 is present.
            // Case 1: bloomFiltersEnabled = false -> no BLOOM_FILTER* streams requested, all rows returned
            TupleDomainOrcPredicate disabledPredicate = TupleDomainOrcPredicate.builder()
                    .addColumn(new OrcColumnId(2), Domain.singleValue(BIGINT, 500_001L))
                    .setBloomFiltersEnabled(false)
                    .build();
            try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), baseOptions, stripes)) {
                long rows = readRowCount(dataSource, baseOptions, disabledPredicate);
                assertThat(rows).isEqualTo((long) stripeCount * rowGroupsPerStripe * ROW_GROUP_SIZE);
                assertThat(dataSource.getRequestedStreamIds())
                        .noneMatch(streamId -> streamId.getStreamKind() == BLOOM_FILTER || streamId.getStreamKind() == BLOOM_FILTER_UTF8);
            }

            // Case 2: bloomFiltersEnabled = true, absent value -> ONLY col1 bloom filter read, all row groups pruned, zero data bytes read
            TupleDomainOrcPredicate prunedPredicate = TupleDomainOrcPredicate.builder()
                    .addColumn(new OrcColumnId(2), Domain.singleValue(BIGINT, 500_001L))
                    .setBloomFiltersEnabled(true)
                    .build();
            try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), baseOptions, stripes)) {
                long rows = readRowCount(dataSource, baseOptions, prunedPredicate);
                assertThat(rows).isZero();
                assertThat(dataSource.getDataBytesRead()).isZero();
                assertThat(dataSource.getRequestedStreamIds())
                        .contains(new StreamId(new OrcColumnId(2), BLOOM_FILTER_UTF8))
                        .allMatch(streamId -> streamId.getColumnId().equals(new OrcColumnId(2)));
            }

            // Case 3: bloomFiltersEnabled = true, present value -> ONLY col1 bloom filter read, all rows returned
            TupleDomainOrcPredicate matchingPredicate = TupleDomainOrcPredicate.builder()
                    .addColumn(new OrcColumnId(2), Domain.singleValue(BIGINT, 500_000L))
                    .setBloomFiltersEnabled(true)
                    .build();
            try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), baseOptions, stripes)) {
                long rows = readRowCount(dataSource, baseOptions, matchingPredicate);
                assertThat(rows).isEqualTo((long) stripeCount * rowGroupsPerStripe * ROW_GROUP_SIZE);
                Set<StreamId> bloomStreams = dataSource.getRequestedStreamIds().stream()
                        .filter(streamId -> streamId.getStreamKind() == BLOOM_FILTER || streamId.getStreamKind() == BLOOM_FILTER_UTF8)
                        .collect(toImmutableSet());
                assertThat(bloomStreams).containsExactly(new StreamId(new OrcColumnId(2), BLOOM_FILTER_UTF8));
            }

            // Case 4: bloomFiltersEnabled = true, non-discrete range (not expandable) -> ZERO bloom filter streams requested
            TupleDomainOrcPredicate nonDiscreteRangePredicate = TupleDomainOrcPredicate.builder()
                    .addColumn(new OrcColumnId(2), Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 100L, true, 900_000L, true)), false))
                    .setBloomFiltersEnabled(true)
                    .setDomainCompactionThreshold(10)
                    .build();
            try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), baseOptions, stripes)) {
                long rows = readRowCount(dataSource, baseOptions, nonDiscreteRangePredicate);
                assertThat(rows).isEqualTo((long) stripeCount * rowGroupsPerStripe * ROW_GROUP_SIZE);
                assertThat(dataSource.getRequestedStreamIds())
                        .noneMatch(streamId -> streamId.getStreamKind() == BLOOM_FILTER || streamId.getStreamKind() == BLOOM_FILTER_UTF8);
            }

            // The open BIGINT range (1, 2) overlaps the statistics but expands to no values.
            TupleDomainOrcPredicate emptyRange = TupleDomainOrcPredicate.builder()
                    .addColumn(new OrcColumnId(2), Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 1L, false, 2L, false)), false))
                    .setBloomFiltersEnabled(true)
                    .setDomainCompactionThreshold(10)
                    .build();
            try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), baseOptions, stripes)) {
                assertThat(readRowCount(dataSource, baseOptions, emptyRange)).isZero();
                assertThat(dataSource.getRequestedStreamIds()).contains(new StreamId(new OrcColumnId(2), BLOOM_FILTER_UTF8));
            }
        }
    }

    @Test
    public void testCorruptCheckpointFallback()
            throws Exception
    {
        try (TempFile tempFile = new TempFile()) {
            writeMultiStripeTestFile(tempFile.getFile(), 1, 3, 6, 0, false);

            OrcReaderOptions options = UNCACHED_OPTIONS;
            List<StripeInformation> stripes = readStripeInfos(tempFile.getFile(), options);
            assertThat(stripes).hasSize(1);

            List<OrcPredicate> predicates = ImmutableList.of(
                    OrcPredicate.TRUE,
                    TupleDomainOrcPredicate.builder()
                            .addColumn(new OrcColumnId(1), Domain.singleValue(BIGINT, 5500L))
                            .build());

            for (OrcPredicate predicate : predicates) {
                try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), options, stripes)) {
                    OrcReader orcReader = OrcReader.createOrcReader(dataSource, options).orElseThrow();
                    dataSource.resetCounters();
                    MetadataReader corruptCheckpointMetadataReader = new TransformingMetadataReader(
                            options,
                            UnaryOperator.identity(),
                            indexes -> indexes.stream()
                                    .map(index -> new RowGroupIndex(ImmutableList.of(), index.getColumnStatistics()))
                                    .toList(),
                            UnaryOperator.identity());

                    try (OrcRecordReader recordReader = createRecordReaderWithMetadataReader(orcReader, dataSource, options, predicate, corruptCheckpointMetadataReader, Collections.nCopies(6, BIGINT))) {
                        long totalRows = 0;
                        for (SourcePage page = recordReader.nextPage(); page != null; page = recordReader.nextPage()) {
                            totalRows += page.getPage().getPositionCount();
                        }
                        // Fallback treats the entire multi-row-group stripe as one row group
                        assertThat(totalRows).isEqualTo(3L * ROW_GROUP_SIZE);
                    }

                    // Data streams are not re-read on checkpoint fallback
                    int expectedReadDiskRanges = predicate == OrcPredicate.TRUE ? 1 : 2;
                    assertThat(dataSource.getReadDiskRangesCallCount()).isEqualTo(expectedReadDiskRanges);
                }
            }
        }
    }

    @Test
    public void testNullableStructWithIncompleteIndexes()
            throws Exception
    {
        RowType structType = RowType.from(ImmutableList.of(field("a", BIGINT)));
        int rowGroupCount = 3;
        int totalRows = rowGroupCount * ROW_GROUP_SIZE;

        try (TempFile tempFile = new TempFile()) {
            List<String> columnNames = ImmutableList.of("k", "s");
            List<Type> types = ImmutableList.of(BIGINT, structType);
            OrcWriterOptions writerOptions = new OrcWriterOptions()
                    .withStripeMinSize(DataSize.of(32, MEGABYTE))
                    .withStripeMaxSize(DataSize.of(64, MEGABYTE))
                    .withStripeMaxRowCount(totalRows * 2)
                    .withRowGroupMaxRowCount(ROW_GROUP_SIZE);

            try (OrcWriter writer = new OrcWriter(
                    OutputStreamOrcDataSink.create(new LocalOutputFile(tempFile.getFile())),
                    columnNames,
                    types,
                    OrcType.createRootOrcType(columnNames, types),
                    CompressionKind.LZ4,
                    writerOptions,
                    ImmutableMap.of(),
                    false,
                    HASHED,
                    new OrcWriterStats())) {
                for (int rowGroup = 0; rowGroup < rowGroupCount; rowGroup++) {
                    long[] keys = new long[ROW_GROUP_SIZE];
                    RowBlockBuilder structBuilder = structType.createBlockBuilder(null, ROW_GROUP_SIZE);
                    for (int r = 0; r < ROW_GROUP_SIZE; r++) {
                        int globalRow = rowGroup * ROW_GROUP_SIZE + r;
                        keys[r] = globalRow;
                        if (globalRow % 3 == 0) {
                            structBuilder.appendNull();
                        }
                        else {
                            long fieldValue = globalRow * 10L;
                            structBuilder.buildEntry(fieldBuilders -> BIGINT.writeLong(fieldBuilders.get(0), fieldValue));
                        }
                    }
                    Block keyBlock = new LongArrayBlock(ROW_GROUP_SIZE, Optional.empty(), keys);
                    writer.write(new Page(ROW_GROUP_SIZE, keyBlock, structBuilder.build()));
                }
            }

            OrcReaderOptions options = UNCACHED_OPTIONS;
            OrcColumnId keyColumnId = new OrcColumnId(1);
            OrcColumnId structColumnId = new OrcColumnId(2);

            List<OrcPredicate> predicates = ImmutableList.of(
                    OrcPredicate.TRUE,
                    TupleDomainOrcPredicate.builder()
                            .addColumn(keyColumnId, Domain.singleValue(BIGINT, 15_000L))
                            .build());

            List<Function<OrcReaderOptions, MetadataReader>> corruptions = ImmutableList.of(
                    // Replace the struct row index with an equal-length ignored stream to keep subsequent offsets aligned.
                    readerOptions -> new TransformingMetadataReader(
                            readerOptions,
                            stripeFooter -> new StripeFooter(
                                    stripeFooter.getStreams().stream()
                                            .map(stream -> stream.getColumnId().equals(structColumnId) && stream.getStreamKind() == ROW_INDEX
                                                    ? new Stream(stream.getColumnId(), DICTIONARY_COUNT, stream.getLength(), stream.isUseVInts())
                                                    : stream)
                                            .toList(),
                                    stripeFooter.getColumnEncodings(),
                                    stripeFooter.getTimeZone()),
                            UnaryOperator.identity(),
                            UnaryOperator.identity()),
                    // Zero-length ROW_INDEX stream for nullable struct column (add a dummy padding stream so offsets remain aligned)
                    readerOptions -> new TransformingMetadataReader(
                            readerOptions,
                            stripeFooter -> new StripeFooter(
                                    stripeFooter.getStreams().stream()
                                            .flatMap(stream -> stream.getColumnId().equals(structColumnId) && stream.getStreamKind() == ROW_INDEX
                                                    ? java.util.stream.Stream.of(
                                                    new Stream(stream.getColumnId(), ROW_INDEX, 0, stream.isUseVInts()),
                                                    new Stream(stream.getColumnId(), DICTIONARY_COUNT, stream.getLength(), stream.isUseVInts()))
                                                    : java.util.stream.Stream.of(stream))
                                            .toList(),
                                    stripeFooter.getColumnEncodings(),
                                    stripeFooter.getTimeZone()),
                            UnaryOperator.identity(),
                            UnaryOperator.identity()),
                    // Truncated ROW_INDEX (only 1 entry instead of 3) on every decoded index stream (tests Phase 1 and single-phase)
                    readerOptions -> new TransformingMetadataReader(
                            readerOptions,
                            UnaryOperator.identity(),
                            indexes -> indexes.subList(0, 1),
                            UnaryOperator.identity()),
                    // Truncate every row index after the first to exercise fallback after predicate evaluation.
                    readerOptions -> {
                        AtomicInteger indexReadCount = new AtomicInteger();
                        return new TransformingMetadataReader(
                                readerOptions,
                                UnaryOperator.identity(),
                                indexes -> indexReadCount.incrementAndGet() >= 2 ? indexes.subList(0, 1) : indexes,
                                UnaryOperator.identity());
                    });

            for (Function<OrcReaderOptions, MetadataReader> corruption : corruptions) {
                for (OrcPredicate predicate : predicates) {
                    try (FileOrcDataSource dataSource = new FileOrcDataSource(tempFile.getFile(), options)) {
                        OrcReader orcReader = OrcReader.createOrcReader(dataSource, options).orElseThrow();
                        MetadataReader corruptMetadataReader = corruption.apply(options);
                        try (OrcRecordReader recordReader = createRecordReaderWithMetadataReader(orcReader, dataSource, options, predicate, corruptMetadataReader, types)) {
                            int seenRows = 0;
                            for (SourcePage sourcePage = recordReader.nextPage(); sourcePage != null; sourcePage = recordReader.nextPage()) {
                                Page page = sourcePage.getPage();
                                Block keyBlock = page.getBlock(0);
                                Block structBlock = page.getBlock(1);
                                for (int position = 0; position < page.getPositionCount(); position++) {
                                    long key = BIGINT.getLong(keyBlock, position);
                                    assertThat(key).isEqualTo(seenRows);
                                    boolean expectedNull = (seenRows % 3 == 0);
                                    assertThat(structBlock.isNull(position))
                                            .as("struct nullability at row %s", seenRows)
                                            .isEqualTo(expectedNull);
                                    if (!expectedNull) {
                                        SqlRow sqlRow = structType.getObject(structBlock, position);
                                        assertThat(BIGINT.getLong(sqlRow.getRawFieldBlock(0), sqlRow.getRawIndex()))
                                                .as("struct field at row %s", seenRows)
                                                .isEqualTo(seenRows * 10L);
                                    }
                                    seenRows++;
                                }
                            }
                            assertThat(seenRows).isEqualTo(totalRows);
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testInconsistentIndexesFallBackToOneRowGroup()
            throws Exception
    {
        try (TempFile tempFile = new TempFile()) {
            writeMultiStripeTestFile(tempFile.getFile(), 1, 3, 4, -1, true);
            TupleDomainOrcPredicate predicate = TupleDomainOrcPredicate.builder()
                    .addColumn(new OrcColumnId(2), Domain.singleValue(BIGINT, 500_000L))
                    .setBloomFiltersEnabled(true)
                    .build();

            List<MetadataReader> readers = ImmutableList.of(
                    new TransformingMetadataReader(UNCACHED_OPTIONS, UnaryOperator.identity(), indexes -> indexes.subList(0, 1), UnaryOperator.identity()),
                    new TransformingMetadataReader(UNCACHED_OPTIONS, UnaryOperator.identity(), UnaryOperator.identity(), filters -> filters.subList(0, 1)),
                    new TransformingMetadataReader(UNCACHED_OPTIONS, UnaryOperator.identity(), UnaryOperator.identity(), filters -> ImmutableList.<BloomFilter>builder().addAll(filters).add(filters.getFirst()).build()));
            for (MetadataReader metadataReader : readers) {
                try (FileOrcDataSource dataSource = new FileOrcDataSource(tempFile.getFile(), UNCACHED_OPTIONS)) {
                    AggregatedMemoryContext memoryUsage = newSimpleAggregatedMemoryContext();
                    OrcReader reader = OrcReader.createOrcReader(dataSource, UNCACHED_OPTIONS).orElseThrow();
                    StripeReader stripeReader = createStripeReader(reader, dataSource, predicate, metadataReader, Optional.empty());
                    Stripe stripe = stripeReader.readStripe(reader.getFooter().getStripes().getFirst(), memoryUsage);
                    assertThat(stripe.getRowGroups()).extracting(RowGroup::getRowCount).containsExactly(3L * ROW_GROUP_SIZE);
                    memoryUsage.close();
                }
            }
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testStripeReadFailureFreesMemoryBeforeReaderClose()
            throws Exception
    {
        try (TempFile tempFile = new TempFile()) {
            writeMultiStripeTestFile(tempFile.getFile(), 2, 3, 8, 1, true);

            OrcReaderOptions baseOptions = UNCACHED_OPTIONS;
            List<StripeInformation> stripes = readStripeInfos(tempFile.getFile(), baseOptions);
            assertThat(stripes).hasSize(2);

            StripeInformation stripe0 = stripes.get(0);
            StripeInformation stripe1 = stripes.get(1);
            OrcPredicate predicate = TupleDomainOrcPredicate.builder()
                    .addColumn(new OrcColumnId(1), Domain.singleValue(BIGINT, 5500L))
                    .build();

            for (boolean lazyReadSmallRanges : ImmutableList.of(true, false)) {
                OrcReaderOptions options = baseOptions.withLazyReadSmallRanges(lazyReadSmallRanges);

                // Failure during stripe 0 footer read
                assertStripeFailureFreesMemory(
                        tempFile.getFile(),
                        options,
                        predicate,
                        stripe0,
                        stripe0.getOffset() + stripe0.getIndexLength() + stripe0.getDataLength(),
                        stripe0.getOffset() + stripe0.getTotalLength());

                // Failure during Phase 1 index read of stripe 0
                assertStripeFailureFreesMemory(
                        tempFile.getFile(),
                        options,
                        predicate,
                        stripe0,
                        stripe0.getOffset(),
                        stripe0.getOffset() + stripe0.getIndexLength());

                // Failure during Phase 2 read of matching stripe 1 (fails during non-predicate ROW_INDEX or eager data read)
                long stripe1Phase2Target = lazyReadSmallRanges
                        ? stripe1.getOffset() + stripe1.getIndexLength() - 16
                        : stripe1.getOffset() + stripe1.getIndexLength();
                assertStripeFailureFreesMemory(
                        tempFile.getFile(),
                        options,
                        predicate,
                        stripe1,
                        stripe1Phase2Target,
                        stripe1Phase2Target + 1024);
            }
        }
    }

    @Test
    public void testEarlyRecordReaderCloseFreesStripeMemory()
            throws Exception
    {
        try (TempFile tempFile = new TempFile()) {
            writeMultiStripeTestFile(tempFile.getFile(), 2, 3, 8, -1, false);

            OrcReaderOptions options = UNCACHED_OPTIONS;
            AggregatedMemoryContext memoryUsage = newSimpleAggregatedMemoryContext();
            try (FileOrcDataSource dataSource = new FileOrcDataSource(tempFile.getFile(), options)) {
                OrcReader reader = OrcReader.createOrcReader(dataSource, options).orElseThrow();
                List<OrcColumn> columns = reader.getRootColumn().getNestedColumns();
                OrcRecordReader recordReader = reader.createRecordReader(
                        columns,
                        Collections.nCopies(columns.size(), BIGINT),
                        false,
                        OrcPredicate.TRUE,
                        DateTimeZone.UTC,
                        memoryUsage,
                        MAX_BATCH_SIZE,
                        RuntimeException::new);
                try {
                    SourcePage page = recordReader.nextPage();
                    assertThat(page).isNotNull();
                    page.getPage();
                    assertThat(recordReader.getCurrentStripeRetainedSizeInBytes()).isPositive();
                    assertThat(memoryUsage.getBytes()).isPositive();
                }
                finally {
                    recordReader.close();
                }
                assertThat(recordReader.getCurrentStripeRetainedSizeInBytes()).isZero();
                assertThat(memoryUsage.getBytes()).isZero();
            }
        }
    }

    @Test
    public void testWriteValidation()
            throws Exception
    {
        for (OrcWriteValidationMode validationMode : OrcWriteValidationMode.values()) {
            try (TempFile tempFile = new TempFile()) {
                List<String> columnNames = ImmutableList.of("c0", "c1", "c2", "c3");
                List<Type> types = Collections.nCopies(columnNames.size(), BIGINT);

                OrcWriterOptions writerOptions = new OrcWriterOptions()
                        .withStripeMinSize(DataSize.of(0, MEGABYTE))
                        .withStripeMaxSize(DataSize.of(1, MEGABYTE))
                        .withStripeMaxRowCount(25_000)
                        .withRowGroupMaxRowCount(ROW_GROUP_SIZE);

                OrcWriter writer = new OrcWriter(
                        OutputStreamOrcDataSink.create(new LocalOutputFile(tempFile.getFile())),
                        columnNames,
                        types,
                        OrcType.createRootOrcType(columnNames, types),
                        CompressionKind.LZ4,
                        writerOptions,
                        ImmutableMap.of(),
                        true,
                        validationMode,
                        new OrcWriterStats());

                try (writer) {
                    for (int rowGroup = 0; rowGroup < 5; rowGroup++) {
                        Block[] blocks = new Block[columnNames.size()];
                        for (int column = 0; column < columnNames.size(); column++) {
                            long[] values = new long[ROW_GROUP_SIZE];
                            for (int r = 0; r < ROW_GROUP_SIZE; r++) {
                                values[r] = (long) rowGroup * 100_000L + column * 10_000L + r;
                            }
                            blocks[column] = new LongArrayBlock(ROW_GROUP_SIZE, Optional.empty(), values);
                        }
                        writer.write(new Page(ROW_GROUP_SIZE, blocks));
                    }
                }
                try (FileOrcDataSource dataSource = new FileOrcDataSource(tempFile.getFile(), new OrcReaderOptions())) {
                    writer.validate(dataSource);
                }
            }
        }
    }

    @Test
    public void testWriteValidationReadsBloomFilters()
            throws Exception
    {
        try (TempFile tempFile = new TempFile()) {
            writeMultiStripeTestFile(tempFile.getFile(), 1, 2, 4, -1, true);

            OrcReaderOptions options = UNCACHED_OPTIONS;
            List<StripeInformation> stripes = readStripeInfos(tempFile.getFile(), options);

            OrcWriteValidation.OrcWriteValidationBuilder validationBuilder = new OrcWriteValidation.OrcWriteValidationBuilder(
                    HASHED,
                    Collections.nCopies(4, BIGINT));
            validationBuilder.setTimeZone(ZoneId.of("UTC"));

            List<ColumnMetadata<ColumnStatistics>> captured = new ArrayList<>();
            try (FileOrcDataSource dataSource = new FileOrcDataSource(tempFile.getFile(), options)) {
                OrcReader reader = OrcReader.createOrcReader(dataSource, options).orElseThrow();
                StripeReader captureReader = createStripeReader(
                        reader,
                        dataSource,
                        (_, stats) -> {
                            captured.add(stats);
                            return true;
                        },
                        new OrcMetadataReader(options),
                        Optional.empty());
                captureReader.readStripe(stripes.get(0), newSimpleAggregatedMemoryContext());
            }

            assertThat(captured).hasSize(2);
            for (ColumnMetadata<ColumnStatistics> rowGroupStatistics : captured) {
                ImmutableMap.Builder<OrcColumnId, ColumnStatistics> byColumn = ImmutableMap.builder();
                for (int c = 1; c <= 4; c++) {
                    OrcColumnId columnId = new OrcColumnId(c);
                    ColumnStatistics stats = rowGroupStatistics.get(columnId);
                    assertThat(stats.getBloomFilter()).isNotNull();
                    byColumn.put(columnId, stats);
                }
                validationBuilder.addRowGroupStatistics(byColumn.buildOrThrow());
            }
            validationBuilder.addStripeStatistics(stripes.get(0).getOffset(), null);
            OrcWriteValidation writeValidation = validationBuilder.build();

            try (FileOrcDataSource dataSource = new FileOrcDataSource(tempFile.getFile(), options)) {
                OrcReader reader = OrcReader.createOrcReader(dataSource, options).orElseThrow();
                MetadataReader truncated = new TransformingMetadataReader(options, UnaryOperator.identity(), UnaryOperator.identity(), filters -> filters.subList(0, 1));
                StripeReader validatingReader = createStripeReader(reader, dataSource, OrcPredicate.TRUE, truncated, Optional.of(writeValidation));
                AggregatedMemoryContext memoryUsage = newSimpleAggregatedMemoryContext();
                assertThatThrownBy(() -> validatingReader.readStripe(stripes.getFirst(), memoryUsage))
                        .isInstanceOf(OrcCorruptionException.class)
                        .hasMessageContaining("Bloom filter count (1) does not match row group index count (2)");
                assertThat(memoryUsage.getBytes()).isZero();
            }

            // Even with OrcPredicate.TRUE, writeValidation presence must read BLOOM_FILTER_UTF8 and pass validation
            try (TrackingOrcDataSource dataSource = new TrackingOrcDataSource(tempFile.getFile(), options, stripes)) {
                OrcReader reader = OrcReader.createOrcReader(dataSource, options).orElseThrow();
                dataSource.resetCounters();
                StripeReader validatingReader = createStripeReader(reader, dataSource, OrcPredicate.TRUE, new OrcMetadataReader(options), Optional.of(writeValidation));
                Stripe stripe = validatingReader.readStripe(stripes.get(0), newSimpleAggregatedMemoryContext());
                assertThat(stripe).isNotNull();
                assertThat(dataSource.getRequestedStreamIds())
                        .contains(
                                new StreamId(new OrcColumnId(1), BLOOM_FILTER_UTF8),
                                new StreamId(new OrcColumnId(2), BLOOM_FILTER_UTF8),
                                new StreamId(new OrcColumnId(3), BLOOM_FILTER_UTF8),
                                new StreamId(new OrcColumnId(4), BLOOM_FILTER_UTF8));
            }
        }
    }

    @Test
    public void testIndependentRowGroupStatistics()
            throws Exception
    {
        int columnCount = 50;
        int rowGroupCount = 20;
        int rowGroupSize = 100;

        try (TempFile tempFile = new TempFile()) {
            List<String> columnNames = new ArrayList<>(columnCount);
            List<Type> types = new ArrayList<>(columnCount);
            for (int c = 0; c < columnCount; c++) {
                columnNames.add("c" + c);
                types.add(BIGINT);
            }

            OrcWriterOptions writerOptions = new OrcWriterOptions()
                    .withStripeMinSize(DataSize.of(32, MEGABYTE))
                    .withStripeMaxSize(DataSize.of(64, MEGABYTE))
                    .withStripeMaxRowCount(rowGroupCount * rowGroupSize * 2)
                    .withRowGroupMaxRowCount(rowGroupSize);

            try (OrcWriter writer = new OrcWriter(
                    OutputStreamOrcDataSink.create(new LocalOutputFile(tempFile.getFile())),
                    columnNames,
                    types,
                    OrcType.createRootOrcType(columnNames, types),
                    CompressionKind.LZ4,
                    writerOptions,
                    ImmutableMap.of(),
                    false,
                    HASHED,
                    new OrcWriterStats())) {
                for (int rowGroup = 0; rowGroup < rowGroupCount; rowGroup++) {
                    Block[] blocks = new Block[columnCount];
                    for (int c = 0; c < columnCount; c++) {
                        long[] values = new long[rowGroupSize];
                        long base = rowGroup * 10_000L + c;
                        for (int r = 0; r < rowGroupSize; r++) {
                            values[r] = base + r * 100L;
                        }
                        blocks[c] = new LongArrayBlock(rowGroupSize, Optional.empty(), values);
                    }
                    writer.write(new Page(rowGroupSize, blocks));
                }
            }

            OrcReaderOptions options = UNCACHED_OPTIONS;
            try (FileOrcDataSource dataSource = new FileOrcDataSource(tempFile.getFile(), options)) {
                OrcReader reader = OrcReader.createOrcReader(dataSource, options).orElseThrow();
                Footer footer = reader.getFooter();
                assertThat(footer.getStripes()).hasSize(1);

                List<ColumnMetadata<ColumnStatistics>> capturedStats = new ArrayList<>();
                OrcPredicate capturingPredicate = (_, allColumnStatistics) -> {
                    capturedStats.add(allColumnStatistics);
                    long min = allColumnStatistics.get(new OrcColumnId(1)).getIntegerStatistics().getMin();
                    return min == 50_000L || min == 150_000L;
                };

                StripeReader stripeReader = createStripeReader(reader, dataSource, capturingPredicate, new OrcMetadataReader(options), Optional.empty());

                Stripe stripe = stripeReader.readStripe(footer.getStripes().get(0), newSimpleAggregatedMemoryContext());
                assertThat(stripe).isNotNull();
                assertThat(stripe.getRowGroups()).extracting(RowGroup::getGroupId).containsExactly(5, 15);
                assertThat(capturedStats).hasSize(rowGroupCount);

                // Verify every captured ColumnMetadata snapshot retained its own unmutated row group stats
                for (int rowGroup = 0; rowGroup < rowGroupCount; rowGroup++) {
                    ColumnMetadata<ColumnStatistics> snapshot = capturedStats.get(rowGroup);
                    assertThat(snapshot.get(new OrcColumnId(0))).isNull();
                    for (int c = 0; c < columnCount; c++) {
                        ColumnStatistics stats = snapshot.get(new OrcColumnId(c + 1));
                        assertThat(stats).isNotNull();
                        assertThat(stats.getIntegerStatistics().getMin()).isEqualTo(rowGroup * 10_000L + c);
                    }
                }
            }
        }
    }

    private static void assertStripeFailureFreesMemory(
            File file,
            OrcReaderOptions options,
            OrcPredicate predicate,
            StripeInformation targetStripe,
            long failRangeStart,
            long failRangeEnd)
            throws IOException
    {
        AggregatedMemoryContext memoryUsage = newSimpleAggregatedMemoryContext();
        try (RangeFailingOrcDataSource dataSource = new RangeFailingOrcDataSource(file, options, failRangeStart, failRangeEnd)) {
            OrcReader reader = OrcReader.createOrcReader(dataSource, options).orElseThrow();
            StripeReader stripeReader = createStripeReader(reader, dataSource, predicate, new OrcMetadataReader(options), Optional.empty());

            assertThatThrownBy(() -> stripeReader.readStripe(targetStripe, memoryUsage))
                    .satisfiesAnyOf(
                            throwable -> assertThat(throwable).isInstanceOf(IOException.class).hasMessageContaining("Simulated connection drop"),
                            throwable -> assertThat(throwable).isInstanceOf(UncheckedIOException.class)
                                    .hasCauseInstanceOf(IOException.class)
                                    .hasMessageContaining("Simulated connection drop"));
            assertThat(memoryUsage.getBytes()).isZero();
        }
    }

    private static StripeReader createStripeReader(
            OrcReader orcReader,
            OrcDataSource dataSource,
            OrcPredicate predicate,
            MetadataReader metadataReader,
            Optional<OrcWriteValidation> writeValidation)
            throws IOException
    {
        Footer footer = orcReader.getFooter();
        return new StripeReader(
                dataSource,
                ZoneOffset.UTC,
                OrcDecompressor.createOrcDecompressor(dataSource.getId(), orcReader.getCompressionKind(), orcReader.getBufferSize()),
                footer.getTypes(),
                ImmutableSet.copyOf(orcReader.getRootColumn().getNestedColumns()),
                footer.getRowsInRowGroup(),
                predicate,
                HiveWriterVersion.ORC_HIVE_8732,
                metadataReader,
                writeValidation);
    }

    private static OrcRecordReader createRecordReaderWithMetadataReader(
            OrcReader orcReader,
            OrcDataSource dataSource,
            OrcReaderOptions options,
            OrcPredicate predicate,
            MetadataReader metadataReader,
            List<Type> types)
            throws IOException
    {
        Footer footer = orcReader.getFooter();
        List<OrcColumn> columns = orcReader.getRootColumn().getNestedColumns();
        return new OrcRecordReader(
                columns,
                types,
                Collections.nCopies(columns.size(), OrcReader.fullyProjectedLayout()),
                false,
                predicate,
                footer.getNumberOfRows(),
                footer.getStripes(),
                footer.getFileStats(),
                orcReader.getMetadata().getStripeStatsList(),
                dataSource,
                0,
                dataSource.getEstimatedSize(),
                footer.getTypes(),
                OrcDecompressor.createOrcDecompressor(dataSource.getId(), orcReader.getCompressionKind(), orcReader.getBufferSize()),
                footer.getRowsInRowGroup(),
                DateTimeZone.UTC,
                HiveWriterVersion.ORC_HIVE_8732,
                metadataReader,
                options,
                footer.getUserMetadata(),
                newSimpleAggregatedMemoryContext(),
                Optional.empty(),
                MAX_BATCH_SIZE,
                RuntimeException::new,
                NameBasedFieldMapper::create);
    }

    private static OrcRecordReader createRecordReader(OrcDataSource dataSource, OrcReaderOptions options, OrcPredicate predicate)
            throws IOException
    {
        OrcReader reader = OrcReader.createOrcReader(dataSource, options).orElseThrow();
        if (dataSource instanceof TrackingOrcDataSource tracking) {
            tracking.resetCounters();
        }
        List<OrcColumn> columns = reader.getRootColumn().getNestedColumns();
        return reader.createRecordReader(
                columns,
                Collections.nCopies(columns.size(), BIGINT),
                false,
                predicate,
                DateTimeZone.UTC,
                newSimpleAggregatedMemoryContext(),
                MAX_BATCH_SIZE,
                RuntimeException::new);
    }

    private static long readRowCount(TrackingOrcDataSource dataSource, OrcReaderOptions options, OrcPredicate predicate)
            throws IOException
    {
        long rows = 0;
        try (OrcRecordReader recordReader = createRecordReader(dataSource, options, predicate)) {
            for (SourcePage sourcePage = recordReader.nextPage(); sourcePage != null; sourcePage = recordReader.nextPage()) {
                rows += sourcePage.getPage().getPositionCount();
            }
        }
        return rows;
    }

    private static List<long[]> readAllRows(OrcDataSource dataSource, OrcReaderOptions options, OrcPredicate predicate, int columnCount)
            throws IOException
    {
        List<long[]> rows = new ArrayList<>();
        try (OrcRecordReader recordReader = createRecordReader(dataSource, options, predicate)) {
            for (SourcePage sourcePage = recordReader.nextPage(); sourcePage != null; sourcePage = recordReader.nextPage()) {
                Page page = sourcePage.getPage();
                for (int position = 0; position < page.getPositionCount(); position++) {
                    long[] row = new long[columnCount];
                    for (int column = 0; column < columnCount; column++) {
                        row[column] = BIGINT.getLong(page.getBlock(column), position);
                    }
                    rows.add(row);
                }
            }
        }
        return rows;
    }

    private static void assertRowsEqual(List<long[]> actualRows, List<long[]> expectedRows)
    {
        assertThat(actualRows).hasSameSizeAs(expectedRows);
        for (int row = 0; row < actualRows.size(); row++) {
            assertThat(actualRows.get(row))
                    .as("row %s", row)
                    .isEqualTo(expectedRows.get(row));
        }
    }

    private static List<long[]> readExpectedRowsForRowGroup(
            File file,
            OrcReaderOptions options,
            int targetStripe,
            int targetRowGroup,
            int rowGroupsPerStripe,
            int columnCount)
            throws IOException
    {
        long startRow = ((long) targetStripe * rowGroupsPerStripe + targetRowGroup) * ROW_GROUP_SIZE;
        try (FileOrcDataSource dataSource = new FileOrcDataSource(file, options)) {
            return readAllRows(dataSource, options, OrcPredicate.TRUE, columnCount).subList(toIntExact(startRow), toIntExact(startRow + ROW_GROUP_SIZE));
        }
    }

    private static List<StripeInformation> readStripeInfos(File file, OrcReaderOptions options)
            throws IOException
    {
        try (FileOrcDataSource dataSource = new FileOrcDataSource(file, options)) {
            return OrcReader.createOrcReader(dataSource, options).orElseThrow().getFooter().getStripes();
        }
    }

    private static void writeMultiStripeTestFile(
            File outputFile,
            int stripeCount,
            int rowGroupsPerStripe,
            int columnCount,
            int matchingStripeIndex,
            boolean withBloomFilters)
            throws IOException
    {
        List<String> columnNames = new ArrayList<>(columnCount);
        List<Type> types = new ArrayList<>(columnCount);
        for (int i = 0; i < columnCount; i++) {
            columnNames.add("c" + i);
            types.add(BIGINT);
        }

        int rowsPerStripe = rowGroupsPerStripe * ROW_GROUP_SIZE;
        OrcWriterOptions writerOptions = new OrcWriterOptions()
                .withStripeMinSize(DataSize.of(0, MEGABYTE))
                .withStripeMaxSize(DataSize.of(64, MEGABYTE))
                .withStripeMaxRowCount(rowsPerStripe)
                .withRowGroupMaxRowCount(ROW_GROUP_SIZE)
                .withBloomFilterColumns(withBloomFilters ? ImmutableSet.copyOf(columnNames) : ImmutableSet.of());

        try (OrcWriter writer = new OrcWriter(
                OutputStreamOrcDataSink.create(new LocalOutputFile(outputFile)),
                columnNames,
                types,
                OrcType.createRootOrcType(columnNames, types),
                CompressionKind.LZ4,
                writerOptions,
                ImmutableMap.of(),
                false,
                HASHED,
                new OrcWriterStats())) {
            long rng = 0x9E3779B97F4A7C15L;
            for (int stripe = 0; stripe < stripeCount; stripe++) {
                for (int rowGroup = 0; rowGroup < rowGroupsPerStripe; rowGroup++) {
                    Block[] blocks = new Block[columnCount];

                    // col0: clustered ranges [0..999], [10000..10999], [20000..20999], ...
                    // except matchingStripeIndex RG 1 has [5000..5999]
                    long[] col0 = new long[ROW_GROUP_SIZE];
                    long base = (stripe == matchingStripeIndex && rowGroup == 1) ? 5000L : (rowGroup * 10_000L);
                    for (int r = 0; r < ROW_GROUP_SIZE; r++) {
                        col0[r] = base + (r % 1000);
                    }
                    blocks[0] = new LongArrayBlock(ROW_GROUP_SIZE, Optional.empty(), col0);

                    // col1: even values spanning [0..1_000_000] in every row group
                    long[] col1 = new long[ROW_GROUP_SIZE];
                    for (int r = 0; r < ROW_GROUP_SIZE; r++) {
                        col1[r] = ((long) r * 100L) % 1_000_002L;
                    }
                    col1[0] = 0L;
                    col1[ROW_GROUP_SIZE - 1] = 1_000_000L;
                    blocks[1] = new LongArrayBlock(ROW_GROUP_SIZE, Optional.empty(), col1);

                    // High-entropy payload columns so LZ4 produces realistic multi-range stripes
                    for (int c = 2; c < columnCount; c++) {
                        long[] values = new long[ROW_GROUP_SIZE];
                        for (int r = 0; r < ROW_GROUP_SIZE; r++) {
                            rng ^= (rng << 13);
                            rng ^= (rng >>> 7);
                            rng ^= (rng << 17);
                            values[r] = rng;
                        }
                        blocks[c] = new LongArrayBlock(ROW_GROUP_SIZE, Optional.empty(), values);
                    }

                    writer.write(new Page(ROW_GROUP_SIZE, blocks));
                }
            }
        }
    }

    private static final class TrackingOrcDataSource
            implements OrcDataSource
    {
        private final CountingFileOrcDataSource delegate;
        private int readDiskRangesCallCount;
        private final List<StreamId> requestedStreamIds = new ArrayList<>();

        TrackingOrcDataSource(File file, OrcReaderOptions options, List<StripeInformation> stripes)
                throws IOException
        {
            this.delegate = new CountingFileOrcDataSource(file, options, stripes);
        }

        void resetCounters()
        {
            readDiskRangesCallCount = 0;
            requestedStreamIds.clear();
            delegate.resetCounters();
        }

        int getReadDiskRangesCallCount()
        {
            return readDiskRangesCallCount;
        }

        List<StreamId> getRequestedStreamIds()
        {
            return requestedStreamIds;
        }

        long getIndexBytesRead()
        {
            return delegate.indexBytesRead;
        }

        long getDataBytesRead()
        {
            return delegate.dataBytesRead;
        }

        long getDataBytesReadForStripe(int stripeIndex)
        {
            return delegate.stripeDataBytesRead[stripeIndex];
        }

        @Override
        public OrcDataSourceId getId()
        {
            return delegate.getId();
        }

        @Override
        public long getReadBytes()
        {
            return delegate.getReadBytes();
        }

        @Override
        public long getReadTimeNanos()
        {
            return delegate.getReadTimeNanos();
        }

        @Override
        public long getEstimatedSize()
        {
            return delegate.getEstimatedSize();
        }

        @Override
        public long getRetainedSize()
        {
            return delegate.getRetainedSize();
        }

        @Override
        public Slice readTail(int length)
                throws IOException
        {
            return delegate.readTail(length);
        }

        @Override
        public Slice readFully(long position, int length)
                throws IOException
        {
            return delegate.readFully(position, length);
        }

        @Override
        public <K> Map<K, OrcDataReader> readFully(Map<K, DiskRange> diskRanges)
                throws IOException
        {
            readDiskRangesCallCount++;
            for (K key : diskRanges.keySet()) {
                if (key instanceof StreamId streamId) {
                    requestedStreamIds.add(streamId);
                }
            }
            return delegate.readFully(diskRanges);
        }

        @Override
        public void close()
                throws IOException
        {
            delegate.close();
        }
    }

    private static final class CountingFileOrcDataSource
            extends FileOrcDataSource
    {
        private final List<StripeInformation> stripes;
        private long indexBytesRead;
        private long dataBytesRead;
        private final long[] stripeDataBytesRead;

        CountingFileOrcDataSource(File file, OrcReaderOptions options, List<StripeInformation> stripes)
                throws IOException
        {
            super(file, options);
            this.stripes = ImmutableList.copyOf(stripes);
            this.stripeDataBytesRead = new long[stripes.size()];
        }

        void resetCounters()
        {
            indexBytesRead = 0;
            dataBytesRead = 0;
            Arrays.fill(stripeDataBytesRead, 0L);
        }

        @Override
        protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
                throws IOException
        {
            long end = position + bufferLength;
            for (int i = 0; i < stripes.size(); i++) {
                StripeInformation stripe = stripes.get(i);
                long indexStart = stripe.getOffset();
                long indexEnd = indexStart + stripe.getIndexLength();
                long dataEnd = indexEnd + stripe.getDataLength();
                if (end <= indexStart || position >= dataEnd) {
                    continue;
                }
                long indexOverlap = Math.max(0, Math.min(end, indexEnd) - Math.max(position, indexStart));
                long dataOverlap = Math.max(0, Math.min(end, dataEnd) - Math.max(position, indexEnd));
                indexBytesRead += indexOverlap;
                dataBytesRead += dataOverlap;
                stripeDataBytesRead[i] += dataOverlap;
            }
            super.readInternal(position, buffer, bufferOffset, bufferLength);
        }
    }

    private static final class RangeFailingOrcDataSource
            extends FileOrcDataSource
    {
        private final long failRangeStart;
        private final long failRangeEnd;

        RangeFailingOrcDataSource(File file, OrcReaderOptions options, long failRangeStart, long failRangeEnd)
                throws IOException
        {
            super(file, options);
            this.failRangeStart = failRangeStart;
            this.failRangeEnd = failRangeEnd;
        }

        @Override
        protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
                throws IOException
        {
            if (position < failRangeEnd && (position + bufferLength) > failRangeStart) {
                throw new IOException("Simulated connection drop");
            }
            super.readInternal(position, buffer, bufferOffset, bufferLength);
        }
    }

    private static final class TransformingMetadataReader
            extends OrcMetadataReader
    {
        private final UnaryOperator<StripeFooter> stripeFooterTransform;
        private final UnaryOperator<List<RowGroupIndex>> rowIndexesTransform;
        private final UnaryOperator<List<BloomFilter>> bloomFiltersTransform;

        TransformingMetadataReader(
                OrcReaderOptions options,
                UnaryOperator<StripeFooter> stripeFooterTransform,
                UnaryOperator<List<RowGroupIndex>> rowIndexesTransform,
                UnaryOperator<List<BloomFilter>> bloomFiltersTransform)
        {
            super(options);
            this.stripeFooterTransform = stripeFooterTransform;
            this.rowIndexesTransform = rowIndexesTransform;
            this.bloomFiltersTransform = bloomFiltersTransform;
        }

        @Override
        public StripeFooter readStripeFooter(ColumnMetadata<OrcType> types, InputStream inputStream, ZoneId legacyFileTimeZone)
                throws IOException
        {
            return stripeFooterTransform.apply(super.readStripeFooter(types, inputStream, legacyFileTimeZone));
        }

        @Override
        public List<RowGroupIndex> readRowIndexes(HiveWriterVersion hiveWriterVersion, InputStream inputStream)
                throws IOException
        {
            return rowIndexesTransform.apply(super.readRowIndexes(hiveWriterVersion, inputStream));
        }

        @Override
        public List<BloomFilter> readBloomFilterIndexes(InputStream inputStream)
                throws IOException
        {
            return bloomFiltersTransform.apply(super.readBloomFilterIndexes(inputStream));
        }
    }
}
