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
import io.airlift.units.DataSize;
import io.trino.filesystem.local.LocalOutputFile;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.orc.metadata.CompressionKind;
import io.trino.orc.metadata.Footer;
import io.trino.orc.metadata.MetadataReader;
import io.trino.orc.metadata.OrcColumnId;
import io.trino.orc.metadata.OrcMetadataReader;
import io.trino.orc.metadata.OrcType;
import io.trino.orc.metadata.PostScript.HiveWriterVersion;
import io.trino.orc.metadata.StripeInformation;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.type.Type;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.orc.OrcReader.MAX_BATCH_SIZE;
import static io.trino.orc.OrcWriteValidation.OrcWriteValidationMode.HASHED;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestStripeReader
{
    private static final OrcReaderOptions UNCACHED_OPTIONS = new OrcReaderOptions().withTinyStripeThreshold(DataSize.ofBytes(0));
    private static final int ROW_GROUP_SIZE = 10_000;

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

                // Failure during index read of stripe 0
                assertStripeFailureFreesMemory(
                        tempFile.getFile(),
                        options,
                        predicate,
                        stripe0,
                        stripe0.getOffset(),
                        stripe0.getOffset() + stripe0.getIndexLength());

                // Failure during read of matching stripe 1
                long stripe1Target = lazyReadSmallRanges
                        ? stripe1.getOffset() + stripe1.getIndexLength() - 16
                        : stripe1.getOffset() + stripe1.getIndexLength();
                assertStripeFailureFreesMemory(
                        tempFile.getFile(),
                        options,
                        predicate,
                        stripe1,
                        stripe1Target,
                        stripe1Target + 1024);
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
}
