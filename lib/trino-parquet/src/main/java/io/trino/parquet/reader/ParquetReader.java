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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import com.google.errorprone.annotations.CheckReturnValue;
import com.google.errorprone.annotations.FormatMethod;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.parquet.ChunkKey;
import io.trino.parquet.Column;
import io.trino.parquet.DiskRange;
import io.trino.parquet.Field;
import io.trino.parquet.GroupField;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.ParquetWriteValidation;
import io.trino.parquet.ParquetWriteValidation.OffsetIndexValidation;
import io.trino.parquet.ParquetWriteValidation.StatisticsValidation;
import io.trino.parquet.ParquetWriteValidation.WriteChecksumBuilder;
import io.trino.parquet.PresenceField;
import io.trino.parquet.PrimitiveField;
import io.trino.parquet.VariantField;
import io.trino.parquet.VariantValueField;
import io.trino.parquet.VariantValueField.TypedArrayField;
import io.trino.parquet.VariantValueField.TypedObjectField;
import io.trino.parquet.VariantValueField.TypedPrimitiveField;
import io.trino.parquet.VariantValueField.UntypedField;
import io.trino.parquet.crypto.FileDecryptionContext;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.IndexReference;
import io.trino.parquet.metadata.PrunedBlockMetadata;
import io.trino.parquet.predicate.TupleDomainParquetPredicate;
import io.trino.parquet.reader.FilteredOffsetIndex.OffsetRange;
import io.trino.parquet.reader.VariantColumnReader.Positions;
import io.trino.parquet.reader.flat.FlatColumnReader;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ArrayNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.ShreddedVariantNode.UntypedNode;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.Domain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Variant;
import jakarta.annotation.Nullable;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.internal.filter2.columnindex.ColumnIndexFilter;
import org.apache.parquet.internal.filter2.columnindex.ColumnIndexStore;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.joda.time.DateTimeZone;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PrimitiveIterator;
import java.util.Set;
import java.util.function.Function;
import java.util.function.ObjLongConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.parquet.ParquetReaderUtils.isOnlyDictionaryEncodingPages;
import static io.trino.parquet.ParquetReaderUtils.isOnlyPlainEncodingPages;
import static io.trino.parquet.ParquetValidationUtils.validateParquet;
import static io.trino.parquet.ParquetWriteValidation.StatisticsValidation.createStatisticsValidationBuilder;
import static io.trino.parquet.ParquetWriteValidation.WriteChecksumBuilder.createWriteChecksumBuilder;
import static io.trino.parquet.reader.ColumnReaderFactory.isFlatColumn;
import static io.trino.parquet.reader.ListColumnReader.calculateCollectionOffsets;
import static io.trino.parquet.reader.PageReader.createPageReader;
import static io.trino.parquet.reader.VariantColumnReader.calculateArrayOffsets;
import static io.trino.parquet.reader.VariantColumnReader.calculateContainerPresence;
import static io.trino.parquet.reader.VariantColumnReader.calculatePresence;
import static io.trino.parquet.reader.VariantColumnReader.containsLevel;
import static io.trino.parquet.reader.VariantColumnReader.countPositions;
import static io.trino.spi.block.Bitmap.getBits;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;

public class ParquetReader
        implements Closeable
{
    private static final Logger log = Logger.get(ParquetReader.class);

    private static final int INITIAL_BATCH_SIZE = 1;
    private static final int BATCH_SIZE_GROWTH_FACTOR = 2;
    private static final int MAX_FIXED_WIDTH_SELECTED_PERCENTAGE = 5;
    private static final int MAX_NULLABLE_FIXED_WIDTH_SELECTED_PERCENTAGE = 20;
    private static final int MAX_DICTIONARY_SELECTED_PERCENTAGE = 10;
    private static final int MAX_NULL_FILTER_SELECTED_PERCENTAGE = 20;
    private static final int MAX_BINARY_SELECTED_PERCENTAGE = 25;
    private static final long VERY_WIDE_BINARY_BYTES = 1_024;
    private static final int MAX_VERY_WIDE_BINARY_PROJECTED_COLUMNS = 4;
    private static final int MIN_SKIPPED_POSITIONS_PER_RUN = 300;
    private static final long MIN_SKIPPED_PAGE_BYTES = 4 * 1024;
    private static final int MAX_PAGE_AWARE_SELECTED_PERCENTAGE = 75;
    private static final int MAX_RETAINED_TO_LOGICAL_SIZE_RATIO = 2;
    public static final String PARQUET_CODEC_METRIC_PREFIX = "ParquetReaderCompressionFormat_";
    public static final String COLUMN_INDEX_ROWS_FILTERED = "ParquetColumnIndexRowsFiltered";
    public static final String DEFINITION_LEVEL_ROWS_FILTERED = "ParquetDefinitionLevelRowsFiltered";
    public static final String SELECTED_POSITIONS_PUSHDOWNS = "ParquetSelectedPositionsPushdowns";

    private final Optional<String> fileCreatedBy;
    private final List<RowGroupInfo> rowGroups;
    private final List<Column> columnFields;
    private final boolean appendRowNumberColumn;
    private final List<PrimitiveField> primitiveFields;
    private final List<PresenceField> presenceFields;
    private final List<PhysicalColumn> physicalColumns;
    private final ParquetDataSource dataSource;
    private final ZoneId zoneId;
    private final ColumnReaderFactory columnReaderFactory;
    private final AggregatedMemoryContext memoryContext;

    private int currentRowGroup = -1;
    private PrunedBlockMetadata currentBlockMetadata;
    @Nullable
    private RowGroupValueBounds currentGroupValueBounds;
    private long currentGroupRowCount;
    /**
     * Index in the Parquet file of the first row of the current group
     */
    private long firstRowIndexInGroup;
    /**
     * Index in the current group of the next row
     */
    private long nextRowInGroup;
    // Row indexes within the current row group selected by the column index filter, null when every row is read
    private PrimitiveIterator.OfLong currentGroupSelectedRows;
    // File row numbers of the current batch, null unless the row number column is requested and the column index filter selected the rows
    private long[] currentBatchRowNumbers;
    private int batchSize;
    private int nextBatchSize = INITIAL_BATCH_SIZE;
    private final Map<Integer, ColumnReader> columnReaders;
    private final Map<Integer, LevelsReader> levelsReaders;
    private final Map<Integer, SelectedPositionsPushdownCharacteristics> selectedPositionsPushdownCharacteristics = new HashMap<>();
    private final Map<Integer, Double> maxBytesPerCell;
    private double maxCombinedBytesPerRow;
    private final ParquetReaderOptions options;
    private int maxBatchSize;

    private AggregatedMemoryContext currentRowGroupMemoryContext;
    private final Map<ChunkKey, ChunkedInputStream> chunkReaders;
    // Each entry of these maps is built while planning the reads and taken when its column chunk is opened, or dropped with its row group
    private final Map<ChunkKey, FilteredOffsetIndex> filteredOffsetIndexes = new HashMap<>();
    private final Map<ChunkKey, Supplier<OffsetIndex>> offsetIndexLoaders = new HashMap<>();
    private final Optional<ParquetWriteValidation> writeValidation;
    private final Optional<WriteChecksumBuilder> writeChecksumBuilder;
    private final Optional<StatisticsValidation> rowGroupStatisticsValidation;
    private final FilteredRowRanges[] blockRowRanges;
    private final Function<Exception, RuntimeException> exceptionTransform;
    private final Map<String, Metric<?>> codecMetrics;

    private int currentPageId;
    private int completedRowGroupDataPageReadCount;
    private int selectedPositionsFallbackCount;
    private int selectedPositionsPushdownCount;

    private long columnIndexRowsFiltered = -1;
    private long definitionLevelRowsFiltered = -1;
    private final Optional<FileDecryptionContext> decryptionContext;
    private final boolean forceSelectedPositionsPushdown;

    // The channels whose predicate accepts only nulls, and those of them which select the rows of the current row group.
    // Other predicates only prune, and leave the rows that do not match to the engine.
    private final List<OnlyNullChannel> onlyNullChannels;
    private List<OnlyNullChannel> currentNullFilters = ImmutableList.of();

    // The primitive fields under each column field, empty when prefetch is disabled
    private final List<List<PrimitiveField>> columnPrimitiveFields;
    // The columns of the next row group whose prefetch is not started yet, empty when prefetch is disabled
    private List<NextRowGroupColumn> nextRowGroupColumns = ImmutableList.of();

    public ParquetReader(
            Optional<String> fileCreatedBy,
            List<Column> columnFields,
            boolean appendRowNumberColumn,
            List<RowGroupInfo> rowGroups,
            ParquetDataSource dataSource,
            DateTimeZone timeZone,
            AggregatedMemoryContext memoryContext,
            ParquetReaderOptions options,
            Function<Exception, RuntimeException> exceptionTransform,
            List<TupleDomainParquetPredicate> parquetPredicates,
            Optional<ParquetWriteValidation> writeValidation,
            Optional<FileDecryptionContext> decryptionContext)
            throws IOException
    {
        this(fileCreatedBy,
                columnFields,
                appendRowNumberColumn,
                rowGroups,
                dataSource,
                timeZone,
                memoryContext,
                options,
                exceptionTransform,
                parquetPredicates,
                writeValidation,
                decryptionContext,
                false);
    }

    @VisibleForTesting
    public ParquetReader(
            Optional<String> fileCreatedBy,
            List<Column> columnFields,
            boolean appendRowNumberColumn,
            List<RowGroupInfo> rowGroups,
            ParquetDataSource dataSource,
            DateTimeZone timeZone,
            AggregatedMemoryContext memoryContext,
            ParquetReaderOptions options,
            Function<Exception, RuntimeException> exceptionTransform,
            List<TupleDomainParquetPredicate> parquetPredicates,
            Optional<ParquetWriteValidation> writeValidation,
            Optional<FileDecryptionContext> decryptionContext,
            boolean forceSelectedPositionsPushdown)
            throws IOException
    {
        this.fileCreatedBy = requireNonNull(fileCreatedBy, "fileCreatedBy is null");
        requireNonNull(columnFields, "columnFields is null");
        this.columnFields = ImmutableList.copyOf(columnFields);
        this.appendRowNumberColumn = appendRowNumberColumn;
        List<Field> rootFields = columnFields.stream().map(Column::field).collect(toImmutableList());
        this.primitiveFields = getPrimitiveFields(rootFields);
        Set<Integer> primitiveFieldIds = primitiveFields.stream().map(PrimitiveField::getId).collect(toImmutableSet());
        this.presenceFields = getPresenceFields(rootFields, primitiveFieldIds);
        this.rowGroups = requireNonNull(rowGroups, "rowGroups is null");
        this.dataSource = requireNonNull(dataSource, "dataSource is null");
        this.zoneId = requireNonNull(timeZone, "timeZone is null").toTimeZone().toZoneId();
        this.columnReaderFactory = new ColumnReaderFactory(timeZone, options);
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
        this.currentRowGroupMemoryContext = memoryContext.newAggregatedMemoryContext();
        this.options = requireNonNull(options, "options is null");
        this.maxBatchSize = options.getMaxReadBlockRowCount();
        this.columnReaders = new HashMap<>();
        this.levelsReaders = new HashMap<>();
        this.maxBytesPerCell = new HashMap<>();
        this.decryptionContext = requireNonNull(decryptionContext, "decryptionContext is null");
        this.forceSelectedPositionsPushdown = forceSelectedPositionsPushdown;

        this.writeValidation = requireNonNull(writeValidation, "writeValidation is null");
        validateWrite(
                validation -> fileCreatedBy.equals(Optional.of(validation.getCreatedBy())),
                "Expected created by %s, found %s",
                writeValidation.map(ParquetWriteValidation::getCreatedBy),
                fileCreatedBy);
        validateBlockMetadata(rowGroups);
        this.writeChecksumBuilder = writeValidation.map(validation -> createWriteChecksumBuilder(validation.getTypes()));
        this.rowGroupStatisticsValidation = writeValidation.map(validation -> createStatisticsValidationBuilder(validation.getTypes()));

        requireNonNull(parquetPredicates, "parquetPredicates is null");
        this.blockRowRanges = calculateFilteredRowRanges(rowGroups, options.isUseColumnIndex() ? parquetPredicates : ImmutableList.of(), primitiveFields);

        this.onlyNullChannels = findOnlyNullChannels(parquetPredicates);

        this.exceptionTransform = exceptionTransform;
        ListMultimap<ChunkKey, DiskRange> ranges = ArrayListMultimap.create();
        ImmutableList.Builder<PhysicalColumn> allPhysicalColumnsBuilder = ImmutableList.builder();
        for (PrimitiveField field : primitiveFields) {
            allPhysicalColumnsBuilder.add(new PhysicalColumn(field.getId(), field.getDescriptor()));
        }
        for (PresenceField field : presenceFields) {
            allPhysicalColumnsBuilder.add(new PhysicalColumn(field.id(), field.descriptor()));
        }
        this.physicalColumns = allPhysicalColumnsBuilder.build();
        Set<ColumnPath> readPaths = physicalColumns.stream()
                .map(field -> ColumnPath.get(field.descriptor().getPath()))
                .collect(toImmutableSet());
        Map<String, LongCount> codecMetrics = new HashMap<>();
        for (int rowGroup = 0; rowGroup < rowGroups.size(); rowGroup++) {
            PrunedBlockMetadata blockMetadata = rowGroups.get(rowGroup).prunedBlockMetadata();
            long rowGroupRowCount = blockMetadata.getRowCount();
            // Reads the offset indexes of the large column chunks together when the first of them is needed
            List<ColumnChunkMetadata> largeChunks = new ArrayList<>();
            ColumnIndexStore largeChunkOffsetIndexes = new TrinoColumnIndexStore(dataSource, new BlockMetadata(0, rowGroupRowCount, largeChunks), readPaths, ImmutableSet.of(), Optional.empty(), Optional.empty());
            for (PhysicalColumn field : physicalColumns) {
                int columnId = field.id();
                ColumnChunkMetadata chunkMetadata = blockMetadata.getColumnChunkMetaData(field.descriptor());
                ColumnPath columnPath = chunkMetadata.getPath();

                long startingPosition = chunkMetadata.getStartingPos();
                long totalLength = chunkMetadata.getTotalSize();
                long totalDataSize = 0;
                OffsetIndex offsetIndex = null;
                if (blockRowRanges[rowGroup] != null) {
                    offsetIndex = getOffsetIndex(rowGroup, columnPath);
                }
                if (offsetIndex == null) {
                    DiskRange range = new DiskRange(startingPosition, totalLength);
                    totalDataSize = range.length();
                    ranges.put(new ChunkKey(columnId, rowGroup), range);
                }
                else {
                    ChunkKey chunkKey = new ChunkKey(columnId, rowGroup);
                    FilteredOffsetIndex filteredOffsetIndex = FilteredOffsetIndex.filterOffsetIndex(offsetIndex, blockRowRanges[rowGroup].getParquetRowRanges(), rowGroupRowCount);
                    filteredOffsetIndexes.put(chunkKey, filteredOffsetIndex);
                    // The pages of a flat column with no rows selected by a batch are skipped by their rows in the filtered offset index, without reading them.
                    // Write validation reads every page to check it against the offset index.
                    boolean skippablePages = isFlatColumn(field.descriptor()) && decryptionContext.isEmpty() && writeValidation.isEmpty() && usableOffsetIndex(offsetIndex, chunkMetadata, rowGroupRowCount) != null;
                    if (skippablePages) {
                        offsetIndexLoaders.put(chunkKey, () -> filteredOffsetIndex);
                    }
                    List<OffsetRange> offsetRanges = filteredOffsetIndex.calculateOffsetRanges(startingPosition);
                    for (OffsetRange offsetRange : offsetRanges) {
                        DiskRange range = new DiskRange(offsetRange.getOffset(), offsetRange.getLength());
                        totalDataSize += range.length();
                        ranges.put(chunkKey, range);
                    }
                    // Initialize columnIndexRowsFiltered only when column indexes are found and used
                    columnIndexRowsFiltered = 0;
                }
                IndexReference offsetIndexReference = chunkMetadata.getOffsetIndexReference();
                if (options.isUseColumnIndex() && blockRowRanges[rowGroup] == null && offsetIndexReference != null && offsetIndexReference.getLength() > 0 && decryptionContext.isEmpty()) {
                    // The offset index avoids decoding the skipped pages of nested columns, and avoids reading them
                    // for column chunks larger than the buffer, which are read in parts. Other column chunks are read whole,
                    // and the offset index is not worth an additional read for them.
                    boolean largerThanBuffer = totalLength > options.getMaxBufferSize().toBytes();
                    if (!isFlatColumn(field.descriptor()) || largerThanBuffer) {
                        ChunkKey chunkKey = new ChunkKey(columnId, rowGroup);
                        OffsetIndex columnIndexStoreOffsetIndex = rowGroups.get(rowGroup).columnIndexStore()
                                .map(store -> store.getOffsetIndex(columnPath))
                                .orElse(null);
                        if (columnIndexStoreOffsetIndex != null) {
                            // Already read for pruning pages by the column index
                            offsetIndexLoaders.put(chunkKey, () -> usableOffsetIndex(columnIndexStoreOffsetIndex, chunkMetadata, rowGroupRowCount));
                        }
                        else if (largerThanBuffer) {
                            largeChunks.add(chunkMetadata);
                            offsetIndexLoaders.put(chunkKey, () -> usableOffsetIndex(largeChunkOffsetIndexes.getOffsetIndex(columnPath), chunkMetadata, rowGroupRowCount));
                        }
                    }
                }
                // Update the metrics which records the codecs used along with data size
                codecMetrics.merge(
                        PARQUET_CODEC_METRIC_PREFIX + chunkMetadata.getCodec().name(),
                        new LongCount(totalDataSize),
                        LongCount::mergeWith);
            }
        }
        this.codecMetrics = ImmutableMap.copyOf(codecMetrics);
        if (dataSource.isPrefetchEnabled()) {
            this.columnPrimitiveFields = columnFields.stream()
                    .map(column -> getPrimitiveFields(ImmutableList.of(column.field())))
                    .collect(toImmutableList());
        }
        else {
            this.columnPrimitiveFields = ImmutableList.of();
        }
        this.chunkReaders = dataSource.planRead(ranges, memoryContext);
    }

    @Override
    public void close()
            throws IOException
    {
        // Release memory usage from column readers
        columnReaders.values().forEach(ColumnReader::close);
        columnReaders.clear();
        levelsReaders.values().forEach(LevelsReader::close);
        levelsReaders.clear();
        // Release the offset indexes of the column chunks which were not opened
        filteredOffsetIndexes.clear();
        offsetIndexLoaders.clear();
        nextRowGroupColumns = ImmutableList.of();

        for (ChunkedInputStream chunkedInputStream : chunkReaders.values()) {
            chunkedInputStream.close();
        }
        currentRowGroupMemoryContext.close();
        dataSource.close();

        if (writeChecksumBuilder.isPresent()) {
            ParquetWriteValidation parquetWriteValidation = writeValidation.orElseThrow();
            parquetWriteValidation.validateChecksum(dataSource.getId(), writeChecksumBuilder.get().build());
        }
    }

    public SourcePage nextPage()
            throws IOException
    {
        while (true) {
            int batchSize = nextBatch();
            if (batchSize <= 0) {
                return null;
            }
            // create a lazy page
            currentPageId++;
            ParquetSourcePage page = new ParquetSourcePage(batchSize);
            if (!currentNullFilters.isEmpty() && !page.selectNulls()) {
                continue;
            }
            validateWritePageChecksum(page);
            return page;
        }
    }

    /// Returns the bytes of dictionary storage held in this reader's memory context that the loaded blocks of the
    /// page reference. Answers only for the current page. The caller must verify that the reader is open and that
    /// its memory context reports to the requested split context.
    public long coveredBytes(SourcePage page)
    {
        if (!(page instanceof ParquetSourcePage source) || !source.isCurrent(this)) {
            return 0;
        }
        return source.coveredBytes();
    }

    /// Returns the part of [#coveredBytes(SourcePage)] that one channel's loaded block references. Channels never
    /// share covered storage, so a sum over distinct channels counts each allocation at most once. The caller must
    /// make the same checks as for [#coveredBytes(SourcePage)].
    public long coveredBytes(SourcePage page, int channel)
    {
        if (!(page instanceof ParquetSourcePage source) || !source.isCurrent(this)) {
            return 0;
        }
        return source.coveredBytes(channel);
    }

    private class ParquetSourcePage
            implements SourcePage
    {
        private static final long INSTANCE_SIZE = instanceSize(ParquetSourcePage.class);

        private final int expectedPageId = currentPageId;
        private final Block[] blocks = new Block[columnFields.size() + (appendRowNumberColumn ? 1 : 0)];
        private final int rowNumberColumnIndex = appendRowNumberColumn ? columnFields.size() : -1;
        private final long batchStartRow = lastBatchStartRow();
        private final long[] batchRowNumbers = currentBatchRowNumbers;
        @Nullable
        private final RowGroupValueBounds groupValueBounds = currentGroupValueBounds;
        private SelectedPositions selectedPositions;
        @Nullable
        private SelectedPositionsReadMode[] selectedPositionsReadModes;
        private int unloadedSelectedColumns;
        private boolean selectedPositionsPushedDown;
        // The batches of a row group share the dictionary of a column, so the engine can reuse what it computed for the dictionary, unless
        // each batch is compacted. The engine expects it from the pages it filters itself, and from those the reader filtered for it.
        private boolean keepSharedDictionaries;

        private long sizeInBytes;
        private long retainedSizeInBytes;
        // Negative until coverage is first requested, then kept current as columns load
        private long coveredBytes = -1;

        public ParquetSourcePage(int positionCount)
        {
            selectedPositions = SelectedPositions.allPositions(positionCount);
            retainedSizeInBytes = shallowRetainedSizeInBytes();
        }

        /// Keeps the rows whose columns are null where the predicate accepts only nulls, and returns whether there are any
        private boolean selectNulls()
        {
            int positionCount = selectedPositions.positionCount();
            long[] valueIsValid = new long[wordsForBits(positionCount)];
            try {
                for (OnlyNullChannel nullFilter : currentNullFilters) {
                    long[] columnIsValid = initializeColumnReader(nullFilter.field()).readValidity();
                    for (int word = 0; word < valueIsValid.length; word++) {
                        valueIsValid[word] |= columnIsValid[word];
                    }
                }
            }
            catch (IOException | RuntimeException e) {
                throw transformException(e);
            }

            int[] nullPositions = unsetPositions(valueIsValid, positionCount);
            definitionLevelRowsFiltered += positionCount - nullPositions.length;
            if (nullPositions.length == 0) {
                return false;
            }
            if (nullPositions.length < positionCount) {
                selectedPositions = new SelectedPositions(positionCount, nullPositions.length, nullPositions, 0, new SelectionAnalysis());
                keepSharedDictionaries = true;
            }
            retainedSizeInBytes = shallowRetainedSizeInBytes();
            for (OnlyNullChannel nullFilter : currentNullFilters) {
                Block block = RunLengthEncodedBlock.create(nullFilter.field().getType(), null, nullPositions.length);
                blocks[nullFilter.channel()] = block;
                sizeInBytes += block.getSizeInBytes();
                retainedSizeInBytes += block.getRetainedSizeInBytes();
            }
            if (selectedPositions.hasPositions()) {
                resetSelectionTracking();
            }
            return true;
        }

        @Override
        public int getPositionCount()
        {
            return selectedPositions.positionCount();
        }

        @Override
        public long getSizeInBytes()
        {
            return sizeInBytes;
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return retainedSizeInBytes;
        }

        private long shallowRetainedSizeInBytes()
        {
            return INSTANCE_SIZE +
                    sizeOf(blocks) +
                    sizeOf(batchRowNumbers) +
                    sizeOf(selectedPositionsReadModes) +
                    selectedPositions.retainedSizeInBytes();
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            consumer.accept(this, INSTANCE_SIZE);
            consumer.accept(blocks, sizeOf(blocks));
            if (batchRowNumbers != null) {
                consumer.accept(batchRowNumbers, sizeOf(batchRowNumbers));
            }
            if (selectedPositionsReadModes != null) {
                consumer.accept(selectedPositionsReadModes, sizeOf(selectedPositionsReadModes));
            }
            consumer.accept(selectedPositions, selectedPositions.retainedSizeInBytes());
            for (Block block : blocks) {
                if (block != null) {
                    block.retainedBytesForEachPart(consumer);
                }
            }
        }

        @Override
        public int getChannelCount()
        {
            return blocks.length;
        }

        @Override
        public Optional<Domain> getValueBounds(int channel)
        {
            checkIndex(channel, blocks.length);
            if (channel == rowNumberColumnIndex || groupValueBounds == null) {
                return Optional.empty();
            }
            return groupValueBounds.forChannel(channel);
        }

        @Override
        public Block getBlock(int channel)
        {
            checkState(currentPageId == expectedPageId, "Parquet reader has been advanced beyond block");
            Block block = blocks[channel];
            if (block == null) {
                if (channel == rowNumberColumnIndex) {
                    block = selectedPositions.createRowNumberBlock(batchStartRow, batchRowNumbers);
                }
                else {
                    try {
                        Field field = columnFields.get(channel).field();
                        SelectedPositionsReadMode readMode = selectedPositionsReadModes == null
                                ? getSelectedPositionsReadMode(field, selectedPositions, unloadedSelectedColumns)
                                : requireNonNull(selectedPositionsReadModes[channel], "selected positions read mode is null");
                        block = switch (readMode) {
                            case FULL -> selectPositionsOfFullRead(field, readBlock(field));
                            case PAGE -> compactIfRetainingExcessData(readPrimitivePageFiltered((PrimitiveField) field, selectedPositions).getBlock());
                            case ROW -> compactIfRetainingExcessData(readPrimitive((PrimitiveField) field, selectedPositions).getBlock());
                        };
                        recordSelectionDecision(readMode);
                    }
                    catch (IOException | RuntimeException e) {
                        throw transformException(e);
                    }
                }
                blocks[channel] = block;
                sizeInBytes += block.getSizeInBytes();
                retainedSizeInBytes += block.getRetainedSizeInBytes();
                if (coveredBytes >= 0) {
                    coveredBytes += channelCoveredBytes(channel, block);
                }
            }
            return block;
        }

        private boolean isCurrent(ParquetReader reader)
        {
            // Reaching the end of the data releases the last row group without advancing the page
            return reader == ParquetReader.this && expectedPageId == currentPageId && currentRowGroup < rowGroups.size();
        }

        private long coveredBytes()
        {
            if (coveredBytes < 0) {
                coveredBytes = 0;
                for (int channel = 0; channel < blocks.length; channel++) {
                    if (blocks[channel] != null) {
                        coveredBytes += channelCoveredBytes(channel, blocks[channel]);
                    }
                }
            }
            return coveredBytes;
        }

        private long coveredBytes(int channel)
        {
            checkIndex(channel, blocks.length);
            // The cached page total skips the column lookups when nothing is covered
            if (blocks[channel] == null || coveredBytes() == 0) {
                return 0;
            }
            return channelCoveredBytes(channel, blocks[channel]);
        }

        private long channelCoveredBytes(int channel, Block block)
        {
            // Each channel reads a distinct column, since a column reader can read each batch only once
            if (channel < columnFields.size() && columnFields.get(channel).field() instanceof PrimitiveField field) {
                if (columnReaders.get(field.getId()) instanceof FlatColumnReader<?> columnReader) {
                    return columnReader.coveredBytes(block);
                }
            }
            return 0;
        }

        private RuntimeException transformException(Exception exception)
        {
            // Page readers cannot throw checked exceptions, so unwrap to let the transform see the original cause
            if (exception instanceof UncheckedIOException uncheckedIOException) {
                return exceptionTransform.apply(uncheckedIOException.getCause());
            }
            return exceptionTransform.apply(exception);
        }

        @Override
        public Page getPage()
        {
            if (selectedPositions.positionCount() > 0) {
                prefetchUnloadedColumns();
            }
            // ensure all blocks are loaded
            for (int i = 0; i < blocks.length; i++) {
                getBlock(i);
            }
            return new Page(selectedPositions.positionCount(), blocks);
        }

        @Override
        public boolean trySelectPositions(int[] positions, int offset, int size)
        {
            // The engine calls this for the rows that remain after all of its filters. The selectPositions method does not tell the same,
            // as a connector also calls it to remove deleted rows, before the filters are evaluated.
            if (size > 0) {
                prefetchUnloadedColumns();
            }
            // There is nothing to select when all positions remain
            if (size == selectedPositions.positionCount() || !options.isSelectedPositionsPushdownEnabled()) {
                return false;
            }
            SelectedPositions newSelectedPositions = selectedPositions.selectPositionsView(positions, offset, size);
            SelectedPositionsReadMode[] readModes = new SelectedPositionsReadMode[columnFields.size()];
            int unloadedColumnCount = countUnloadedColumns();
            boolean beneficial = false;
            for (int channel = 0; channel < columnFields.size(); channel++) {
                if (blocks[channel] == null) {
                    try {
                        readModes[channel] = getSelectedPositionsReadMode(columnFields.get(channel).field(), newSelectedPositions, unloadedColumnCount);
                    }
                    catch (IOException | RuntimeException e) {
                        throw transformException(e);
                    }
                    beneficial |= readModes[channel] != SelectedPositionsReadMode.FULL;
                }
            }
            if (!beneficial) {
                retainedSizeInBytes -= sizeOf(selectedPositionsReadModes);
                selectedPositionsReadModes = null;
                return false;
            }

            selectedPositionsReadModes = readModes;
            keepSharedDictionaries = true;
            SelectedPositions retainedSelectedPositions = selectedPositions.hasPositions()
                    ? newSelectedPositions
                    : newSelectedPositions.retainedCopy();
            selectPositions(retainedSelectedPositions, positions, offset, size);
            resetSelectionTracking();
            return true;
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            selectedPositionsReadModes = null;
            keepSharedDictionaries = false;
            SelectedPositions newSelectedPositions = selectedPositions.selectPositions(positions, offset, size);
            selectPositions(newSelectedPositions, positions, offset, size);
            resetSelectionTracking();
        }

        /**
         * Called once rows of this page are known to be needed, which makes it likely that the remaining columns are needed too
         */
        private void prefetchUnloadedColumns()
        {
            if (!dataSource.isPrefetchEnabled() || currentPageId != expectedPageId) {
                return;
            }
            if (currentRowGroup == rowGroups.size() || columnReaders.isEmpty()) {
                // The reader is finished or closed
                return;
            }
            for (int channel = 0; channel < columnFields.size(); channel++) {
                if (blocks[channel] == null) {
                    prefetchUnopenedColumnChunks(columnPrimitiveFields.get(channel));
                }
            }
        }

        private void resetSelectionTracking()
        {
            unloadedSelectedColumns = countUnloadedColumns();
            selectedPositionsPushedDown = false;
            if (unloadedSelectedColumns == 0) {
                selectedPositionsFallbackCount++;
            }
        }

        private int countUnloadedColumns()
        {
            int unloadedColumnCount = 0;
            for (int channel = 0; channel < columnFields.size(); channel++) {
                if (blocks[channel] == null) {
                    unloadedColumnCount++;
                }
            }
            return unloadedColumnCount;
        }

        private void recordSelectionDecision(SelectedPositionsReadMode readMode)
        {
            if (unloadedSelectedColumns == 0) {
                return;
            }
            unloadedSelectedColumns--;
            if (readMode != SelectedPositionsReadMode.FULL && !selectedPositionsPushedDown) {
                selectedPositionsPushedDown = true;
                selectedPositionsPushdownCount++;
            }
            if (unloadedSelectedColumns == 0 && !selectedPositionsPushedDown) {
                selectedPositionsFallbackCount++;
            }
        }

        private void selectPositions(SelectedPositions newSelectedPositions, int[] positions, int offset, int size)
        {
            selectedPositions = newSelectedPositions;
            coveredBytes = -1;
            sizeInBytes = 0;
            retainedSizeInBytes = shallowRetainedSizeInBytes();
            for (int i = 0; i < blocks.length; i++) {
                Block block = blocks[i];
                if (block != null) {
                    // loaded blocks already reflect the previous selection, so the incoming
                    // positions apply to them directly
                    block = selectedPositionsReadModes == null
                            ? block.getPositions(positions, offset, size)
                            : block.copyPositions(positions, offset, size);
                    sizeInBytes += block.getSizeInBytes();
                    retainedSizeInBytes += block.getRetainedSizeInBytes();
                    blocks[i] = block;
                }
            }
        }

        private Block selectPositionsOfFullRead(Field field, Block block)
        {
            if (keepSharedDictionaries) {
                if (field instanceof PrimitiveField && block instanceof DictionaryBlock) {
                    return selectedPositions.apply(block);
                }
                if (block instanceof ValueBlock && selectedPositions.positionCount() < block.getPositionCount() / MAX_RETAINED_TO_LOGICAL_SIZE_RATIO) {
                    // Copying the few selected values is faster than compacting a view of them
                    return block.copyPositions(selectedPositions.positions(), selectedPositions.positionsOffset(), selectedPositions.positionCount());
                }
            }
            return compactIfRetainingExcessData(selectedPositions.apply(block));
        }

        private Block compactIfRetainingExcessData(Block block)
        {
            if (!selectedPositions.hasPositions()) {
                return block;
            }
            long sizeInBytes = block.getSizeInBytes();
            // Selected reads can return dictionary views over a much larger decoded block.
            if (sizeInBytes > 0 && block.getRetainedSizeInBytes() > sizeInBytes * MAX_RETAINED_TO_LOGICAL_SIZE_RATIO) {
                if (block instanceof DictionaryBlock dictionaryBlock) {
                    return dictionaryBlock.compact();
                }
                return block.copyRegion(0, block.getPositionCount());
            }
            return block;
        }
    }

    private static int[] unsetPositions(long[] words, int bitCount)
    {
        int unsetCount = bitCount;
        for (int word = 0; word < wordsForBits(bitCount); word++) {
            unsetCount -= Long.bitCount(getBits(words, 0, word * Long.SIZE, min(Long.SIZE, bitCount - word * Long.SIZE)));
        }
        int[] positions = new int[unsetCount];
        int count = 0;
        for (int word = 0; count < unsetCount; word++) {
            long unsetBits = ~words[word];
            while (unsetBits != 0 && count < unsetCount) {
                positions[count] = word * Long.SIZE + Long.numberOfTrailingZeros(unsetBits);
                count++;
                unsetBits &= unsetBits - 1;
            }
        }
        return positions;
    }

    private record OnlyNullChannel(int channel, PrimitiveField field) {}

    private record SelectedPositions(
            int originalPositionCount,
            int positionCount,
            @Nullable int[] positions,
            int positionsOffset,
            SelectionAnalysis analysis)
    {
        private static final long INSTANCE_SIZE = instanceSize(SelectedPositions.class);
        private static final long ANALYSIS_INSTANCE_SIZE = instanceSize(SelectionAnalysis.class);

        private static SelectedPositions allPositions(int positionCount)
        {
            return new SelectedPositions(positionCount, positionCount, null, 0, SelectionAnalysis.analyzed(true, positionCount == 0 ? 0 : 1, 0));
        }

        public long retainedSizeInBytes()
        {
            return INSTANCE_SIZE + ANALYSIS_INSTANCE_SIZE + sizeOf(positions);
        }

        public boolean hasPositions()
        {
            return positions != null;
        }

        public boolean strictlyAscending()
        {
            analyze();
            return analysis.strictlyAscending;
        }

        public boolean isSingleRunAtPageEdge()
        {
            return positionCount > 0
                    && selectedRunCount() == 1
                    && (positions[positionsOffset] == 0 || positions[positionsOffset + positionCount - 1] == originalPositionCount - 1);
        }

        public int selectedRunCount()
        {
            analyze();
            return analysis.selectedRunCount;
        }

        public int maxSkippedPositionCount()
        {
            analyze();
            return analysis.maxSkippedPositionCount;
        }

        public boolean hasRowSelectionLocality()
        {
            if (analysis.analyzed) {
                return meetsRowSelectionLocality(
                        originalPositionCount - positionCount,
                        analysis.selectedRunCount,
                        analysis.maxSkippedPositionCount);
            }

            checkFromIndexSize(positionsOffset, positionCount, positions.length);
            int skippedPositionCount = originalPositionCount - positionCount;

            // Each disjoint window with excess span contains at least one distinct run break.
            int maximumBeneficialRunCount = skippedPositionCount / MIN_SKIPPED_POSITIONS_PER_RUN;
            if (positionCount > 1 && maximumBeneficialRunCount < positionCount) {
                int sampleStride = toIntExact((positionCount - 1L + maximumBeneficialRunCount) / (maximumBeneficialRunCount + 1));
                int minimumSelectedRunCount = 1;
                for (int index = 0; index < positionCount - 1; index += sampleStride) {
                    int nextIndex = min(index + sampleStride, positionCount - 1);
                    if ((long) positions[positionsOffset + nextIndex] - positions[positionsOffset + index] > nextIndex - index
                            && ++minimumSelectedRunCount > maximumBeneficialRunCount) {
                        return false;
                    }
                }
            }

            analyze();
            return analysis.strictlyAscending
                    && meetsRowSelectionLocality(skippedPositionCount, analysis.selectedRunCount, analysis.maxSkippedPositionCount);
        }

        public boolean mayHaveMinimumPotentialSkippedBytes(long estimatedUncompressedBytesPerValue, long minimumSkippedPageBytes)
        {
            if (positionCount == 0) {
                return hasMinimumPotentialSkippedBytes(originalPositionCount, estimatedUncompressedBytesPerValue, minimumSkippedPageBytes);
            }
            int maximumPotentialSkippedPositions = max(positions[positionsOffset], originalPositionCount - positions[positionsOffset + positionCount - 1] - 1);
            for (int index = 0; index < positionCount - 1; index += 64) {
                int nextIndex = min(index + 64, positionCount - 1);
                int skippedPositions = positions[positionsOffset + nextIndex] - positions[positionsOffset + index] - (nextIndex - index);
                maximumPotentialSkippedPositions = max(maximumPotentialSkippedPositions, skippedPositions);
            }
            return hasMinimumPotentialSkippedBytes(maximumPotentialSkippedPositions, estimatedUncompressedBytesPerValue, minimumSkippedPageBytes);
        }

        @CheckReturnValue
        public Block apply(Block block)
        {
            if (positions == null) {
                return block;
            }
            return block.getPositions(positions, positionsOffset, positionCount);
        }

        public Block createRowNumberBlock(long batchStartRow, @Nullable long[] batchRowNumbers)
        {
            long[] rowNumbers = new long[positionCount];
            for (int i = 0; i < positionCount; i++) {
                int position = positions == null ? i : positions[positionsOffset + i];
                if (batchRowNumbers == null) {
                    rowNumbers[i] = batchStartRow + position;
                }
                else {
                    rowNumbers[i] = batchRowNumbers[position];
                }
            }
            return new LongArrayBlock(positionCount, Optional.empty(), rowNumbers);
        }

        @CheckReturnValue
        public SelectedPositions selectPositions(int[] positions, int offset, int size)
        {
            checkFromIndexSize(offset, size, positions.length);
            int[] newPositions = new int[size];
            if (this.positions == null) {
                for (int i = 0; i < size; i++) {
                    int selectedPosition = positions[offset + i];
                    checkIndex(selectedPosition, positionCount);
                    newPositions[i] = selectedPosition;
                }
            }
            else {
                for (int i = 0; i < size; i++) {
                    int selectedPosition = positions[offset + i];
                    checkIndex(selectedPosition, positionCount);
                    newPositions[i] = this.positions[positionsOffset + selectedPosition];
                }
            }

            return new SelectedPositions(originalPositionCount, size, newPositions, 0, new SelectionAnalysis());
        }

        public SelectedPositions selectPositionsView(int[] positions, int offset, int size)
        {
            if (this.positions != null) {
                return selectPositions(positions, offset, size);
            }
            checkFromIndexSize(offset, size, positions.length);
            return new SelectedPositions(originalPositionCount, size, positions, offset, new SelectionAnalysis());
        }

        public SelectedPositions retainedCopy()
        {
            analyze();
            int[] retainedPositions = Arrays.copyOfRange(positions, positionsOffset, positionsOffset + positionCount);
            return new SelectedPositions(originalPositionCount, positionCount, retainedPositions, 0, analysis);
        }

        private void analyze()
        {
            if (analysis.analyzed) {
                return;
            }
            checkFromIndexSize(positionsOffset, positionCount, positions.length);
            boolean strictlyAscending = true;
            int selectedRunCount = positionCount == 0 ? 0 : 1;
            int maxSkippedPositionCount = positionCount == 0 ? originalPositionCount : positions[positionsOffset];
            for (int i = 0; i < positionCount; i++) {
                checkIndex(positions[positionsOffset + i], originalPositionCount);
                if (i > 0) {
                    if (positions[positionsOffset + i] <= positions[positionsOffset + i - 1]) {
                        strictlyAscending = false;
                    }
                    else if (positions[positionsOffset + i] != positions[positionsOffset + i - 1] + 1) {
                        selectedRunCount++;
                        maxSkippedPositionCount = max(maxSkippedPositionCount, positions[positionsOffset + i] - positions[positionsOffset + i - 1] - 1);
                    }
                }
            }
            if (positionCount > 0 && strictlyAscending) {
                maxSkippedPositionCount = max(maxSkippedPositionCount, originalPositionCount - positions[positionsOffset + positionCount - 1] - 1);
            }
            analysis.set(strictlyAscending, selectedRunCount, maxSkippedPositionCount);
        }
    }

    private static final class SelectionAnalysis
    {
        private boolean analyzed;
        private boolean strictlyAscending;
        private int selectedRunCount;
        private int maxSkippedPositionCount;

        private static SelectionAnalysis analyzed(boolean strictlyAscending, int selectedRunCount, int maxSkippedPositionCount)
        {
            SelectionAnalysis analysis = new SelectionAnalysis();
            analysis.set(strictlyAscending, selectedRunCount, maxSkippedPositionCount);
            return analysis;
        }

        private void set(boolean strictlyAscending, int selectedRunCount, int maxSkippedPositionCount)
        {
            this.analyzed = true;
            this.strictlyAscending = strictlyAscending;
            this.selectedRunCount = selectedRunCount;
            this.maxSkippedPositionCount = maxSkippedPositionCount;
        }
    }

    private record SelectedPositionsPushdownCharacteristics(
            PrimitiveTypeName primitiveType,
            long estimatedUncompressedBytesPerValue,
            boolean dictionaryEncoded,
            boolean hasNulls,
            boolean randomAccess) {}

    private enum SelectedPositionsReadMode
    {
        FULL,
        PAGE,
        ROW,
    }

    private SelectedPositionsReadMode getSelectedPositionsReadMode(Field field, SelectedPositions selectedPositions, int unloadedColumnCount)
            throws IOException
    {
        if (!options.isSelectedPositionsPushdownEnabled() || !selectedPositions.hasPositions()) {
            return SelectedPositionsReadMode.FULL;
        }
        if (!(field instanceof PrimitiveField primitiveField)) {
            return SelectedPositionsReadMode.FULL;
        }
        if (!isFlatColumn(primitiveField.getDescriptor())
                || !columnReaders.get(primitiveField.getId()).supportsSelectedPositions()) {
            return SelectedPositionsReadMode.FULL;
        }
        if (forceSelectedPositionsPushdown) {
            return selectedPositions.strictlyAscending() ? SelectedPositionsReadMode.ROW : SelectedPositionsReadMode.FULL;
        }
        SelectedPositionsPushdownCharacteristics characteristics = selectedPositionsPushdownCharacteristics.get(primitiveField.getId());
        if (characteristics == null) {
            ColumnChunkMetadata metadata = currentBlockMetadata.getColumnChunkMetaData(primitiveField.getDescriptor());
            long valueCount = metadata.getValueCount();
            boolean hasNulls = !primitiveField.isRequired()
                    && (metadata.getStatistics() == null
                    || !metadata.getStatistics().isNumNullsSet()
                    || metadata.getStatistics().getNumNulls() > 0);
            characteristics = new SelectedPositionsPushdownCharacteristics(
                    primitiveField.getDescriptor().getPrimitiveType().getPrimitiveTypeName(),
                    valueCount == 0 ? 1 : max(1, metadata.getTotalUncompressedSize() / valueCount),
                    isOnlyDictionaryEncodingPages(metadata),
                    hasNulls,
                    isOnlyPlainEncodingPages(metadata) && columnReaders.get(primitiveField.getId()).isPlainRandomAccess());
            selectedPositionsPushdownCharacteristics.put(primitiveField.getId(), characteristics);
        }
        // Selected values that are read without decoding the ones between them do not have to be close to each other
        if (characteristics.randomAccess()
                && selectedPercentageAtMost(batchSize, selectedPositions.positionCount(), MAX_FIXED_WIDTH_SELECTED_PERCENTAGE)
                && selectedPositions.strictlyAscending()
                && !selectedPositions.isSingleRunAtPageEdge()) {
            return SelectedPositionsReadMode.ROW;
        }
        boolean potentiallyRowSelectionBeneficial = isRowSelectionBeneficial(
                batchSize,
                selectedPositions.positionCount(),
                0,
                0,
                characteristics.primitiveType(),
                characteristics.dictionaryEncoded(),
                characteristics.hasNulls(),
                characteristics.estimatedUncompressedBytesPerValue(),
                unloadedColumnCount);
        boolean potentiallyPageBeneficial = isPageSelectionBeneficial(primitiveField, characteristics)
                && selectedPercentageAtMost(batchSize, selectedPositions.positionCount(), MAX_PAGE_AWARE_SELECTED_PERCENTAGE)
                && selectedPositions.mayHaveMinimumPotentialSkippedBytes(characteristics.estimatedUncompressedBytesPerValue(), MIN_SKIPPED_PAGE_BYTES);
        if (!potentiallyRowSelectionBeneficial && !potentiallyPageBeneficial) {
            return SelectedPositionsReadMode.FULL;
        }

        if (!potentiallyPageBeneficial && !selectedPositions.hasRowSelectionLocality()) {
            return SelectedPositionsReadMode.FULL;
        }
        if (!selectedPositions.strictlyAscending()) {
            return SelectedPositionsReadMode.FULL;
        }

        boolean rowSelectionBeneficial = isRowSelectionBeneficial(
                batchSize,
                selectedPositions.positionCount(),
                selectedPositions.selectedRunCount(),
                selectedPositions.maxSkippedPositionCount(),
                characteristics.primitiveType(),
                characteristics.dictionaryEncoded(),
                characteristics.hasNulls(),
                characteristics.estimatedUncompressedBytesPerValue(),
                unloadedColumnCount);
        if (rowSelectionBeneficial && !selectedPositions.isSingleRunAtPageEdge()) {
            return SelectedPositionsReadMode.ROW;
        }

        potentiallyPageBeneficial &= hasMinimumPotentialSkippedBytes(
                selectedPositions.maxSkippedPositionCount(),
                characteristics.estimatedUncompressedBytesPerValue(),
                MIN_SKIPPED_PAGE_BYTES);
        if (!potentiallyPageBeneficial) {
            return SelectedPositionsReadMode.FULL;
        }

        ColumnReader columnReader = initializeColumnReader(primitiveField);
        long skippedPageBytes = columnReader.preparePageFilteredRead(
                selectedPositions.positions(),
                selectedPositions.positionsOffset(),
                selectedPositions.positionCount(),
                options.getMaxReadBlockSize().toBytes());
        return skippedPageBytes >= MIN_SKIPPED_PAGE_BYTES ? SelectedPositionsReadMode.PAGE : SelectedPositionsReadMode.FULL;
    }

    private static boolean isPageSelectionBeneficial(PrimitiveField field, SelectedPositionsPushdownCharacteristics characteristics)
    {
        if (characteristics.dictionaryEncoded()) {
            return false;
        }
        if (field.getType() instanceof DecimalType) {
            return true;
        }
        return switch (characteristics.primitiveType()) {
            case BOOLEAN, INT32, INT64, FLOAT -> false;
            default -> true;
        };
    }

    @VisibleForTesting
    static boolean isRowSelectionBeneficial(
            int batchSize,
            int selectedPositionCount,
            int selectedRunCount,
            int maxSkippedPositionCount,
            PrimitiveTypeName primitiveType,
            boolean dictionaryEncoded,
            boolean hasNulls,
            long estimatedUncompressedBytesPerValue,
            int projectedColumnCount)
    {
        checkArgument(batchSize >= 0, "batchSize is negative");
        checkArgument(selectedPositionCount >= 0 && selectedPositionCount <= batchSize, "selectedPositionCount is invalid");
        checkArgument(selectedRunCount >= 0 && selectedRunCount <= selectedPositionCount, "selectedRunCount is invalid");
        checkArgument(maxSkippedPositionCount >= 0 && maxSkippedPositionCount <= batchSize - selectedPositionCount, "maxSkippedPositionCount is invalid");
        requireNonNull(primitiveType, "primitiveType is null");
        checkArgument(estimatedUncompressedBytesPerValue > 0, "estimatedUncompressedBytesPerValue must be positive");
        checkArgument(projectedColumnCount > 0, "projectedColumnCount must be positive");

        if (selectedPositionCount == 0) {
            return true;
        }

        int skippedPositionCount = batchSize - selectedPositionCount;
        // A single large gap cannot amortize the seek/read overhead of the remaining runs.
        if (!meetsRowSelectionLocality(skippedPositionCount, selectedRunCount, maxSkippedPositionCount)) {
            return false;
        }
        // The generic seek/read path regresses packed Boolean values without a selection-aware decoder.
        if (primitiveType == PrimitiveTypeName.BOOLEAN) {
            return false;
        }
        if (dictionaryEncoded) {
            return selectedPercentageAtMost(batchSize, selectedPositionCount, MAX_DICTIONARY_SELECTED_PERCENTAGE);
        }
        if (primitiveType == BINARY) {
            if (estimatedUncompressedBytesPerValue >= VERY_WIDE_BINARY_BYTES
                    && projectedColumnCount > MAX_VERY_WIDE_BINARY_PROJECTED_COLUMNS) {
                return false;
            }
            return selectedPercentageAtMost(batchSize, selectedPositionCount, MAX_BINARY_SELECTED_PERCENTAGE);
        }
        int maximumSelectedPercentage = hasNulls ? MAX_NULLABLE_FIXED_WIDTH_SELECTED_PERCENTAGE : MAX_FIXED_WIDTH_SELECTED_PERCENTAGE;
        return selectedPercentageAtMost(batchSize, selectedPositionCount, maximumSelectedPercentage);
    }

    private static boolean selectedPercentageAtMost(int batchSize, int selectedPositionCount, int percentage)
    {
        return selectedPositionCount <= ((long) batchSize * percentage + 50) / 100;
    }

    private static boolean hasMinimumSkippedPositionsPerRun(int skippedPositionCount, int selectedRunCount, int minimumSkippedPositionsPerRun)
    {
        return (long) skippedPositionCount >= (long) selectedRunCount * minimumSkippedPositionsPerRun;
    }

    private static boolean meetsRowSelectionLocality(int skippedPositionCount, int selectedRunCount, int maxSkippedPositionCount)
    {
        if (!hasMinimumSkippedPositionsPerRun(skippedPositionCount, selectedRunCount, MIN_SKIPPED_POSITIONS_PER_RUN)) {
            return false;
        }
        return selectedRunCount <= 1 || hasMinimumSkippedPositionsPerRun(
                skippedPositionCount - maxSkippedPositionCount,
                selectedRunCount - 1,
                MIN_SKIPPED_POSITIONS_PER_RUN);
    }

    private static boolean hasMinimumPotentialSkippedBytes(int skippedPositionCount, long estimatedUncompressedBytesPerValue, long minimumSkippedPageBytes)
    {
        return skippedPositionCount > 0
                && estimatedUncompressedBytesPerValue >= (minimumSkippedPageBytes + skippedPositionCount - 1) / skippedPositionCount;
    }

    /**
     * Get the global row index of the first row in the last batch.
     */
    public long lastBatchStartRow()
    {
        return firstRowIndexInGroup + nextRowInGroup - batchSize;
    }

    @VisibleForTesting
    public int getDataPageReadCount()
    {
        return completedRowGroupDataPageReadCount
                + columnReaders.values().stream().mapToInt(ColumnReader::getDataPageReadCount).sum()
                + levelsReaders.values().stream().mapToInt(LevelsReader::getDataPageReadCount).sum();
    }

    @VisibleForTesting
    public int getSelectedPositionsFallbackCount()
    {
        return selectedPositionsFallbackCount;
    }

    @VisibleForTesting
    public int getSelectedPositionsPushdownCount()
    {
        return selectedPositionsPushdownCount;
    }

    private int nextBatch()
            throws IOException
    {
        if (nextRowInGroup >= currentGroupRowCount && !advanceToNextRowGroup()) {
            return -1;
        }
        // In the first half of the row group, more of its columns may still turn out to be needed, and they are needed sooner
        if (!nextRowGroupColumns.isEmpty() && nextRowInGroup >= currentGroupRowCount / 2) {
            nextRowGroupColumns.removeIf(NextRowGroupColumn::tryPrefetch);
        }

        batchSize = min(nextBatchSize, maxBatchSize);
        nextBatchSize = min(batchSize * BATCH_SIZE_GROWTH_FACTOR, options.getMaxReadBlockRowCount());
        batchSize = toIntExact(min(batchSize, currentGroupRowCount - nextRowInGroup));

        nextRowInGroup += batchSize;
        currentBatchRowNumbers = null;
        if (appendRowNumberColumn && currentGroupSelectedRows != null) {
            currentBatchRowNumbers = selectedBatchRowNumbers();
        }
        columnReaders.values().forEach(reader -> reader.prepareNextRead(batchSize));
        levelsReaders.values().forEach(reader -> reader.prepareNextRead(batchSize));
        return batchSize;
    }

    private long[] selectedBatchRowNumbers()
    {
        long[] rowNumbers = new long[batchSize];
        for (int i = 0; i < batchSize; i++) {
            rowNumbers[i] = firstRowIndexInGroup + currentGroupSelectedRows.nextLong();
        }
        return rowNumbers;
    }

    private boolean advanceToNextRowGroup()
            throws IOException
    {
        columnReaders.values().forEach(ColumnReader::close);
        levelsReaders.values().forEach(LevelsReader::close);
        freeCurrentRowGroupBuffers();
        currentRowGroupMemoryContext.close();
        currentRowGroupMemoryContext = memoryContext.newAggregatedMemoryContext();

        if (currentRowGroup >= 0 && rowGroupStatisticsValidation.isPresent()) {
            StatisticsValidation statisticsValidation = rowGroupStatisticsValidation.get();
            writeValidation.orElseThrow().validateRowGroupStatistics(dataSource.getId(), currentBlockMetadata, statisticsValidation.build());
            statisticsValidation.reset();
        }

        currentRowGroup++;
        if (currentRowGroup == rowGroups.size()) {
            return false;
        }
        RowGroupInfo rowGroupInfo = rowGroups.get(currentRowGroup);
        currentBlockMetadata = rowGroupInfo.prunedBlockMetadata();
        firstRowIndexInGroup = rowGroupInfo.fileRowOffset();
        currentGroupRowCount = currentBlockMetadata.getRowCount();
        FilteredRowRanges currentGroupRowRanges = blockRowRanges[currentRowGroup];
        currentGroupSelectedRows = null;
        log.debug("advanceToNextRowGroup dataSource %s, currentRowGroup %d, rowRanges %s, currentBlockMetadata %s", dataSource.getId(), currentRowGroup, currentGroupRowRanges, currentBlockMetadata);
        if (currentGroupRowRanges != null) {
            long rowCount = currentGroupRowRanges.getRowCount();
            columnIndexRowsFiltered += currentGroupRowCount - rowCount;
            if (rowCount == 0) {
                // Filters on multiple columns with page indexes may yield non-overlapping row ranges and eliminate the entire row group.
                // Advance to next row group to ensure that we don't return a null Page and close the page source before all row groups are processed
                return advanceToNextRowGroup();
            }
            currentGroupRowCount = rowCount;
            currentGroupSelectedRows = currentGroupRowRanges.getParquetRowRanges().iterator();
        }
        currentGroupValueBounds = options.isIgnoreStatistics()
                ? null
                : new RowGroupValueBounds(columnFields, currentBlockMetadata, dataSource.getId());
        nextRowInGroup = 0L;
        initializeColumnReaders();
        if (dataSource.isPrefetchEnabled()) {
            nextRowGroupColumns = createNextRowGroupColumns();
        }
        return true;
    }

    private List<NextRowGroupColumn> createNextRowGroupColumns()
    {
        int nextRowGroup = findNextRowGroupWithRows();
        if (nextRowGroup < 0) {
            return ImmutableList.of();
        }
        List<NextRowGroupColumn> columns = new ArrayList<>(primitiveFields.size());
        for (PrimitiveField field : primitiveFields) {
            columns.add(new NextRowGroupColumn(
                    columnReaders.get(field.getId()),
                    chunkReaders.get(new ChunkKey(field.getId(), currentRowGroup)),
                    chunkReaders.get(new ChunkKey(field.getId(), nextRowGroup))));
        }
        return columns;
    }

    private int findNextRowGroupWithRows()
    {
        for (int rowGroup = currentRowGroup + 1; rowGroup < rowGroups.size(); rowGroup++) {
            FilteredRowRanges rowRanges = blockRowRanges[rowGroup];
            long rowCount = rowRanges == null ? rowGroups.get(rowGroup).prunedBlockMetadata().getRowCount() : rowRanges.getRowCount();
            if (rowCount > 0) {
                return rowGroup;
            }
        }
        return -1;
    }

    /**
     * A column of the next row group which is prefetched once the column was opened in the current row group, and has nothing left to start reading there
     */
    private record NextRowGroupColumn(ColumnReader currentColumnReader, ChunkedInputStream currentChunks, ChunkedInputStream nextChunks)
    {
        /**
         * Returns whether the first chunk of the next row group is being read
         */
        public boolean tryPrefetch()
        {
            return currentColumnReader.hasPageReader() && !currentChunks.hasUnstartedChunks() && nextChunks.prefetchFirstChunk(false);
        }
    }

    private void prefetchUnopenedColumnChunks(List<PrimitiveField> fields)
    {
        for (PrimitiveField field : fields) {
            if (!columnReaders.get(field.getId()).hasPageReader()) {
                // Opening the column reads its first page, which may be a dictionary, even when the rows are in a later chunk
                chunkReaders.get(new ChunkKey(field.getId(), currentRowGroup)).prefetchFirstChunk(true);
            }
        }
    }

    private void freeCurrentRowGroupBuffers()
    {
        if (currentRowGroup < 0) {
            return;
        }

        for (PhysicalColumn field : physicalColumns) {
            ChunkKey chunkKey = new ChunkKey(field.id(), currentRowGroup);
            filteredOffsetIndexes.remove(chunkKey);
            offsetIndexLoaders.remove(chunkKey);
            ChunkedInputStream chunkedStream = chunkReaders.get(chunkKey);
            if (chunkedStream != null) {
                chunkedStream.close();
            }
        }
    }

    private ColumnChunk readVariant(VariantField field)
            throws IOException
    {
        ColumnChunk metadataChunk = readPrimitive(field.getMetadata());
        // Some writers make the metadata optional, but every variant must have it
        if (!field.getMetadata().isRequired() && containsLevel(metadataChunk.getDefinitionLevels(), field.getDefinitionLevel())) {
            throw new ParquetCorruptionException(dataSource.getId(), "Variant column %s has a row without metadata", variantColumnName(field));
        }

        StructColumnReader.RowBlockPositions variantPositions = StructColumnReader.calculateStructOffsets(
                field,
                metadataChunk.getDefinitionLevels(),
                metadataChunk.getRepetitionLevels());
        int positionsCount = variantPositions.positionsCount();
        Optional<long[]> valueIsValid = variantPositions.valueIsValid();

        // if isNull is present, we need to convert the blocks to not-null-suppressed blocks
        Block metadataBlock = metadataChunk.getBlock();
        if (valueIsValid.isPresent()) {
            metadataBlock = toVariantMetadata(positionsCount, valueIsValid.orElseThrow(), metadataBlock);
        }

        Block variantBlock;
        if (field.getValue() instanceof UntypedField(PrimitiveField valueField)) {
            ColumnChunk valueChunk = readPrimitive(valueField);
            Block valueBlock = valueChunk.getBlock();
            // The variant is present, but its value is not
            if (!valueField.isRequired() && containsLevel(valueChunk.getDefinitionLevels(), valueField.getDefinitionLevel() - 1)) {
                valueBlock = nullToVariantNull(valueBlock);
            }
            if (valueIsValid.isPresent()) {
                valueBlock = toNotNullSupressedBlock(positionsCount, valueIsValid.orElseThrow(), valueBlock);
            }
            variantBlock = VariantBlock.create(positionsCount, metadataBlock, valueBlock, valueIsValid);
        }
        else {
            Positions positions = new Positions(
                    field.getRepetitionLevel(),
                    field.isRequired() ? field.getDefinitionLevel() : field.getDefinitionLevel() - 1,
                    field.getDefinitionLevel());
            try {
                ShreddedVariantNode shreddedRoot = readVariantValue(field.getValue(), positions).node();
                variantBlock = VariantBlock.createShredded(
                        positionsCount,
                        metadataBlock,
                        field.getValue().schema(),
                        shreddedRoot,
                        valueIsValid);
            }
            catch (IllegalArgumentException e) {
                throw new ParquetCorruptionException(e, dataSource.getId(), "Invalid shredded variant column %s: %s", variantColumnName(field), e.getMessage());
            }
        }
        return new ColumnChunk(variantBlock, metadataChunk.getDefinitionLevels(), metadataChunk.getRepetitionLevels());
    }

    private static String variantColumnName(VariantField field)
    {
        String[] metadataPath = field.getMetadata().getDescriptor().getPath();
        return String.join(".", Arrays.copyOf(metadataPath, metadataPath.length - 1));
    }

    /// Adds a position for every null variant. The metadata of a null variant is never read, so it can be the one of another variant.
    private static Block toVariantMetadata(int positionCount, long[] variantIsValid, Block metadata)
    {
        return switch (metadata) {
            case RunLengthEncodedBlock rle -> RunLengthEncodedBlock.create(rle.getValue(), positionCount);
            case DictionaryBlock dictionary -> addPositions(positionCount, variantIsValid, dictionary, dictionary.getDictionary(), 0);
            case ValueBlock _ -> toNotNullSupressedBlock(positionCount, variantIsValid, metadata);
        };
    }

    /// A value that is missing where one is required must be read as Variant null.
    private static Block nullToVariantNull(Block valueBlock)
    {
        if (valueBlock instanceof RunLengthEncodedBlock rle) {
            return RunLengthEncodedBlock.create(nullToVariantNull(rle.getValue()), rle.getPositionCount());
        }
        if (valueBlock instanceof DictionaryBlock dictionaryBlock) {
            return dictionaryBlock.createProjection(nullToVariantNull(dictionaryBlock.getDictionary()));
        }
        BlockBuilder blockBuilder = VARBINARY.createBlockBuilder(null, valueBlock.getPositionCount());
        for (int position = 0; position < valueBlock.getPositionCount(); position++) {
            VARBINARY.writeSlice(blockBuilder, valueBlock.isNull(position) ? Variant.NULL_VALUE.data() : VARBINARY.getSlice(valueBlock, position));
        }
        return blockBuilder.build();
    }

    /// The levels are from any of the columns that hold the value. They show at which positions the objects and arrays around
    /// the value are present, and where the elements of these arrays start.
    private record VariantValueChunk(ShreddedVariantNode node, int[] definitionLevels, int[] repetitionLevels) {}

    private VariantValueChunk readVariantValue(VariantValueField field, Positions positions)
            throws IOException
    {
        return switch (field) {
            case UntypedField(PrimitiveField untypedField) -> {
                ColumnChunk untypedChunk = readPrimitive(untypedField);
                yield new VariantValueChunk(
                        new UntypedNode(toVariantPositions(untypedField, untypedChunk, positions)),
                        untypedChunk.getDefinitionLevels(),
                        untypedChunk.getRepetitionLevels());
            }
            case TypedPrimitiveField primitiveField -> {
                Optional<Block> untypedValues = readUntypedValues(primitiveField, positions);
                ColumnChunk typedChunk = readPrimitive(primitiveField.typedValue());
                yield new VariantValueChunk(
                        new PrimitiveNode(untypedValues, toVariantPositions(primitiveField.typedValue(), typedChunk, positions)),
                        typedChunk.getDefinitionLevels(),
                        typedChunk.getRepetitionLevels());
            }
            case TypedObjectField objectField -> readVariantObject(objectField, readUntypedValues(objectField, positions), positions);
            case TypedArrayField arrayField -> readVariantArray(arrayField, readUntypedValues(arrayField, positions), positions);
        };
    }

    /// Returns the untyped values of a field with typed columns, or empty if this batch does not have any. Filters and projections
    /// are faster without untyped values, so this does not make them look for a value in every batch.
    private Optional<Block> readUntypedValues(VariantValueField field, Positions positions)
            throws IOException
    {
        if (field.untypedValue().isEmpty()) {
            return Optional.empty();
        }
        PrimitiveField untypedField = field.untypedValue().orElseThrow();
        ColumnChunk untypedChunk = readPrimitive(untypedField);
        if (!containsLevel(untypedChunk.getDefinitionLevels(), untypedField.getDefinitionLevel())) {
            return Optional.empty();
        }
        return Optional.of(toVariantPositions(untypedField, untypedChunk, positions));
    }

    private VariantValueChunk readVariantObject(TypedObjectField field, Optional<Block> untypedValues, Positions positions)
            throws IOException
    {
        Positions fieldPositions = positions.withParentDefinitionLevel(field.definitionLevel());
        ShreddedVariantNode[] fieldNodes = new ShreddedVariantNode[field.fields().size()];
        int[] definitionLevels = null;
        int[] repetitionLevels = null;
        for (int i = 0; i < fieldNodes.length; i++) {
            VariantValueChunk fieldChunk = readVariantValue(field.fields().get(i), fieldPositions);
            fieldNodes[i] = fieldChunk.node();
            // The levels of all fields agree on where the object is present, so prefer the ones that are not below an array
            if (definitionLevels == null || fieldChunk.definitionLevels().length < definitionLevels.length) {
                definitionLevels = fieldChunk.definitionLevels();
                repetitionLevels = fieldChunk.repetitionLevels();
            }
        }
        int positionCount = countPositions(positions, definitionLevels, repetitionLevels);
        long[] objectIsPresent = calculateContainerPresence(positions, field.definitionLevel(), positionCount, definitionLevels, repetitionLevels);
        return new VariantValueChunk(new ObjectNode(positionCount, untypedValues, Optional.ofNullable(objectIsPresent), fieldNodes), definitionLevels, repetitionLevels);
    }

    private VariantValueChunk readVariantArray(TypedArrayField field, Optional<Block> untypedValues, Positions positions)
            throws IOException
    {
        VariantValueChunk elementChunk = readVariantValue(
                field.element(),
                new Positions(positions.repetitionLevel() + 1, field.elementDefinitionLevel(), field.elementDefinitionLevel()));
        int[] definitionLevels = elementChunk.definitionLevels();
        int[] repetitionLevels = elementChunk.repetitionLevels();

        int positionCount = countPositions(positions, definitionLevels, repetitionLevels);
        long[] arrayIsPresent = calculateContainerPresence(positions, field.definitionLevel(), positionCount, definitionLevels, repetitionLevels);
        int[] offsets = calculateArrayOffsets(positions, field.definitionLevel(), positionCount, definitionLevels, repetitionLevels);
        return new VariantValueChunk(new ArrayNode(positionCount, untypedValues, Optional.ofNullable(arrayIsPresent), offsets, elementChunk.node()), definitionLevels, repetitionLevels);
    }

    /// Adds nulls for the positions where the variant is null or an object around the value is missing, because the column
    /// chunk does not have a position there.
    private static Block toVariantPositions(PrimitiveField field, ColumnChunk columnChunk, Positions positions)
    {
        int[] definitionLevels = columnChunk.getDefinitionLevels();
        int[] repetitionLevels = columnChunk.getRepetitionLevels();
        Block block = columnChunk.getBlock();
        int positionCount = countPositions(positions, definitionLevels, repetitionLevels);
        if (block.getPositionCount() == positionCount) {
            return block;
        }
        int blockDefinitionLevel = field.isRequired() ? field.getDefinitionLevel() : field.getDefinitionLevel() - 1;
        return toNotNullSupressedBlock(
                positionCount,
                calculatePresence(positions, blockDefinitionLevel, positionCount, definitionLevels, repetitionLevels),
                block);
    }

    private ColumnChunk readVariantAsJson(VariantField field)
            throws IOException
    {
        // The field renders the variant to JSON text, so the column is the JSON type; build its
        // block through that type rather than VARCHAR, since JSON is backed by its own block.
        Type jsonType = field.getType();
        ColumnChunk variantChunk = readVariant(field);
        VariantBlock variantBlock = (VariantBlock) variantChunk.getBlock();
        // For a shredded variant, these are the reconstructed binary values
        Block metadataBlock = variantBlock.getMetadata();
        Block valueBlock = variantBlock.getValues();

        int positionCount = variantBlock.getPositionCount();
        BlockBuilder jsonBlock = jsonType.createBlockBuilder(null, max(1, positionCount));
        for (int position = 0; position < positionCount; position++) {
            if (variantBlock.isNull(position)) {
                jsonBlock.appendNull();
                continue;
            }
            Slice metadata = VARBINARY.getSlice(metadataBlock, position);
            Slice value = VARBINARY.getSlice(valueBlock, position);
            String json;
            try {
                json = new io.trino.parquet.spark.Variant(value.getBytes(), metadata.getBytes()).toJson(zoneId);
            }
            catch (IllegalArgumentException e) {
                throw new ParquetCorruptionException(e, dataSource.getId(), "Malformed variant at position %s", position);
            }
            jsonType.writeSlice(jsonBlock, utf8Slice(json));
        }
        return new ColumnChunk(jsonBlock.build(), variantChunk.getDefinitionLevels(), variantChunk.getRepetitionLevels());
    }

    private ColumnChunk readArray(GroupField field)
            throws IOException
    {
        ColumnChunk columnChunk = readColumnChunk(field.getChildren().get(0).get());

        ListColumnReader.BlockPositions collectionPositions = calculateCollectionOffsets(field, columnChunk.getDefinitionLevels(), columnChunk.getRepetitionLevels());
        int positionsCount = collectionPositions.offsets().length - 1;
        Block arrayBlock = ArrayBlock.fromElementBlock(positionsCount, collectionPositions.valueIsValid(), collectionPositions.offsets(), columnChunk.getBlock());
        return new ColumnChunk(arrayBlock, columnChunk.getDefinitionLevels(), columnChunk.getRepetitionLevels());
    }

    private ColumnChunk readMap(GroupField field)
            throws IOException
    {
        MapType mapType = (MapType) field.getType();

        Block[] blocks = new Block[2];

        ColumnChunk columnChunk = readColumnChunk(field.getChildren().get(0).get());
        blocks[0] = columnChunk.getBlock();
        Optional<Field> valueField = field.getChildren().get(1);
        blocks[1] = valueField.isPresent() ? readColumnChunk(valueField.get()).getBlock() : RunLengthEncodedBlock.create(mapType.getValueType(), null, blocks[0].getPositionCount());
        ListColumnReader.BlockPositions collectionPositions = calculateCollectionOffsets(field, columnChunk.getDefinitionLevels(), columnChunk.getRepetitionLevels());
        Block mapBlock = mapType.createBlockFromKeyValue(collectionPositions.valueIsValid(), collectionPositions.offsets(), blocks[0], blocks[1]);
        return new ColumnChunk(mapBlock, columnChunk.getDefinitionLevels(), columnChunk.getRepetitionLevels());
    }

    private ColumnChunk readStruct(GroupField field)
            throws IOException
    {
        RowType rowType = (RowType) field.getType();
        Block[] blocks = new Block[rowType.getFields().size()];
        ColumnChunk columnChunk = null;
        List<Optional<Field>> parameters = field.getChildren();
        for (int i = 0; i < blocks.length; i++) {
            Optional<Field> parameter = parameters.get(i);
            if (parameter.isPresent()) {
                columnChunk = readColumnChunk(parameter.get());
                blocks[i] = columnChunk.getBlock();
            }
        }

        int[] definitionLevels;
        int[] repetitionLevels;
        if (columnChunk == null) {
            PresenceField presenceField = field.getPresenceField()
                    .orElseThrow(() -> new ParquetCorruptionException(dataSource.getId(), "Struct field does not have any children: %s", field));
            ColumnLevels levels = readPresenceLevels(presenceField);
            definitionLevels = levels.definitionLevels();
            repetitionLevels = levels.repetitionLevels();
        }
        else {
            definitionLevels = columnChunk.getDefinitionLevels();
            repetitionLevels = columnChunk.getRepetitionLevels();
        }

        StructColumnReader.RowBlockPositions structIsNull = StructColumnReader.calculateStructOffsets(field, definitionLevels, repetitionLevels);
        Optional<long[]> valueIsValid = structIsNull.valueIsValid();
        for (int i = 0; i < blocks.length; i++) {
            if (blocks[i] == null) {
                blocks[i] = RunLengthEncodedBlock.create(rowType.getFields().get(i).getType(), null, structIsNull.positionsCount());
            }
            else if (valueIsValid.isPresent()) {
                blocks[i] = toNotNullSupressedBlock(structIsNull.positionsCount(), valueIsValid.get(), blocks[i]);
            }
        }
        Block rowBlock = RowBlock.fromNotNullSuppressedFieldBlocks(structIsNull.positionsCount(), structIsNull.valueIsValid(), blocks);
        return new ColumnChunk(rowBlock, definitionLevels, repetitionLevels);
    }

    private static Block toNotNullSupressedBlock(int positionCount, long[] rowIsValid, Block fieldBlock)
    {
        if (fieldBlock instanceof RunLengthEncodedBlock rle && rle.hasNull()) {
            return RunLengthEncodedBlock.create(rle.getValue(), positionCount);
        }
        if (fieldBlock instanceof DictionaryBlock dictionaryBlock) {
            ValueBlock dictionary = dictionaryBlock.getDictionary();
            int nullId = findNullId(dictionary);
            if (nullId == -1) {
                nullId = dictionary.getPositionCount();
                dictionary = dictionary.copyWithAppendedNull();
            }
            return addPositions(positionCount, rowIsValid, dictionaryBlock, dictionary, nullId);
        }

        // find a existing position in the block that is null
        int nullIndex = -1;
        if (fieldBlock.mayHaveNull()) {
            for (int position = 0; position < fieldBlock.getPositionCount(); position++) {
                if (fieldBlock.isNull(position)) {
                    nullIndex = position;
                    break;
                }
            }
        }
        // if there are no null positions, append a null to the end of the block
        if (nullIndex == -1) {
            nullIndex = fieldBlock.getPositionCount();
            fieldBlock = fieldBlock.copyWithAppendedNull();
        }

        // create a dictionary that maps null positions to the null index
        int[] dictionaryIds = new int[positionCount];
        int nullSuppressedPosition = 0;
        for (int position = 0; position < positionCount; position++) {
            if (isSet(rowIsValid, 0, position)) {
                dictionaryIds[position] = nullSuppressedPosition;
                nullSuppressedPosition++;
            }
            else {
                dictionaryIds[position] = nullIndex;
            }
        }
        return DictionaryBlock.create(positionCount, fieldBlock, dictionaryIds);
    }

    private static int findNullId(ValueBlock dictionary)
    {
        if (!dictionary.mayHaveNull()) {
            return -1;
        }
        // The column readers add the null at the end
        for (int id = dictionary.getPositionCount() - 1; id >= 0; id--) {
            if (dictionary.isNull(id)) {
                return id;
            }
        }
        return -1;
    }

    /// Adds a position with the missing id for every position that is not valid. The other positions keep their ids, so the new
    /// dictionary must have the same values for them.
    private static Block addPositions(int positionCount, long[] isValid, DictionaryBlock block, ValueBlock newDictionary, int missingId)
    {
        int[] ids = new int[positionCount];
        int blockPosition = 0;
        for (int position = 0; position < positionCount; position++) {
            if (isSet(isValid, 0, position)) {
                ids[position] = block.getId(blockPosition);
                blockPosition++;
            }
            else {
                ids[position] = missingId;
            }
        }
        return DictionaryBlock.create(positionCount, newDictionary, ids);
    }

    @Nullable
    private OffsetIndex getOffsetIndex(int rowGroup, ColumnPath columnPath)
    {
        Optional<ColumnIndexStore> rowGroupColumnIndexStore = this.rowGroups.get(rowGroup).columnIndexStore();
        if (rowGroupColumnIndexStore.isEmpty()) {
            return null;
        }
        // We have a selective rowRanges for the rowGroup, every column must have a valid offset index
        // to figure out which rows need to be read from the required parquet pages
        return requireNonNull(
                rowGroupColumnIndexStore.get().getOffsetIndex(columnPath),
                format("Missing OffsetIndex for column %s", columnPath));
    }

    private ColumnChunk readPrimitive(PrimitiveField field)
            throws IOException
    {
        return readPrimitive(field, null);
    }

    private ColumnChunk readPrimitive(PrimitiveField field, @Nullable SelectedPositions selectedPositions)
            throws IOException
    {
        ColumnReader columnReader = initializeColumnReader(field);
        ColumnChunk columnChunk;
        if (selectedPositions != null && selectedPositions.positions() != null) {
            columnChunk = columnReader.readPrimitive(selectedPositions.positions(), selectedPositions.positionsOffset(), selectedPositions.positionCount());
        }
        else {
            columnChunk = columnReader.readPrimitive();
        }

        updateMaxBytesPerCell(field, columnChunk);
        return columnChunk;
    }

    private ColumnChunk readPrimitivePageFiltered(PrimitiveField field, SelectedPositions selectedPositions)
            throws IOException
    {
        ColumnReader columnReader = initializeColumnReader(field);
        ColumnChunk columnChunk = columnReader.readPrimitivePageFiltered(
                selectedPositions.positions(),
                selectedPositions.positionsOffset(),
                selectedPositions.positionCount());
        updateMaxBytesPerCell(field, columnChunk);
        return columnChunk;
    }

    private void updateMaxBytesPerCell(PrimitiveField field, ColumnChunk columnChunk)
    {
        // A leaf under a repeated field holds many values per row, so its size is spread over the rows in the batch
        int rowCount = field.getRepetitionLevel() > 0 ? batchSize : columnChunk.getMaxBlockPositionCount();
        updateMaxBytesPerCell(field.getId(), columnChunk.getMaxBlockSize(), rowCount);
    }

    private void updateMaxBytesPerCell(int fieldId, long blockSize, int rowCount)
    {
        if (rowCount == 0) {
            return;
        }
        double previousBytesPerCell = maxBytesPerCell.getOrDefault(fieldId, 0.0);
        double bytesPerCell = max(previousBytesPerCell, ((double) blockSize) / rowCount);

        if (bytesPerCell != previousBytesPerCell) {
            maxBytesPerCell.put(fieldId, bytesPerCell);
            maxCombinedBytesPerRow = max(0, maxCombinedBytesPerRow + bytesPerCell - previousBytesPerCell);
            maxBatchSize = maxCombinedBytesPerRow == 0
                    ? options.getMaxReadBlockRowCount()
                    : toIntExact(min(options.getMaxReadBlockRowCount(), max(1, (long) (options.getMaxReadBlockSize().toBytes() / maxCombinedBytesPerRow))));
        }
    }

    private ColumnLevels readPresenceLevels(PresenceField field)
            throws IOException
    {
        LevelsReader levelsReader = requireNonNull(levelsReaders.get(field.id()), () -> "No levels reader found for presence field: " + field);
        if (!levelsReader.hasPageReader()) {
            levelsReader.setPageReader(
                    createFieldPageReader(field.id(), field.descriptor()),
                    Optional.ofNullable(blockRowRanges[currentRowGroup]));
        }
        ColumnLevels levels = levelsReader.readLevels();
        long levelsSizeInBytes = ((long) levels.definitionLevels().length + levels.repetitionLevels().length) * Integer.BYTES;
        int rowCount = field.descriptor().getMaxRepetitionLevel() > 0 ? batchSize : levels.definitionLevels().length;
        updateMaxBytesPerCell(field.id(), levelsSizeInBytes, rowCount);
        return levels;
    }

    private ColumnReader initializeColumnReader(PrimitiveField field)
            throws IOException
    {
        ColumnReader columnReader = columnReaders.get(field.getId());
        if (!columnReader.hasPageReader()) {
            columnReader.setPageReader(
                    createFieldPageReader(field.getId(), field.getDescriptor()),
                    Optional.ofNullable(blockRowRanges[currentRowGroup]));
        }
        return columnReader;
    }

    private PageReader createFieldPageReader(int fieldId, ColumnDescriptor columnDescriptor)
            throws IOException
    {
        validateParquet(currentBlockMetadata.getRowCount() > 0, dataSource.getId(), "Row group has 0 rows");
        ColumnChunkMetadata metadata = currentBlockMetadata.getColumnChunkMetaData(columnDescriptor);
        ChunkKey chunkKey = new ChunkKey(fieldId, currentRowGroup);
        OffsetIndex offsetIndex = filteredOffsetIndexes.remove(chunkKey);
        ChunkedInputStream columnChunkInputStream = chunkReaders.get(chunkKey);
        // Allows to skip whole pages without decoding or reading them
        Supplier<OffsetIndex> offsetIndexLoader = offsetIndexLoaders.remove(chunkKey);
        long rowGroupRowCount = currentBlockMetadata.getRowCount();
        PageReader pageReader = createPageReader(
                dataSource.getId(),
                columnChunkInputStream,
                metadata,
                columnDescriptor,
                offsetIndex,
                offsetIndexLoader,
                rowGroupRowCount,
                fileCreatedBy,
                decryptionContext,
                options.getMaxPageReadSize().toBytes());
        if (writeValidation.isPresent() && metadata.getOffsetIndexReference() != null) {
            OffsetIndex validationOffsetIndex = rowGroups.get(currentRowGroup).columnIndexStore()
                    .map(store -> store.getOffsetIndex(metadata.getPath()))
                    .orElseThrow(() -> new ParquetCorruptionException(dataSource.getId(), "Write validation failed: missing offset index for column %s", metadata.getPath()));
            pageReader.validateOffsetIndex(new OffsetIndexValidation(dataSource.getId(), metadata, columnDescriptor, validationOffsetIndex), columnChunkInputStream);
        }
        return pageReader;
    }

    /**
     * The pages are skipped based on their locations and first rows, so an offset index which does not match the column chunk is not used.
     * Pages that continue a row of the previous page have the same first row as the next page, so the first rows are not required to increase.
     */
    @VisibleForTesting
    @Nullable
    static OffsetIndex usableOffsetIndex(@Nullable OffsetIndex offsetIndex, ColumnChunkMetadata chunkMetadata, long rowGroupRowCount)
    {
        // the conversion of an index without pages returns null
        if (offsetIndex == null || offsetIndex.getPageCount() == 0) {
            return null;
        }
        int pageCount = offsetIndex.getPageCount();
        long chunkStart = chunkMetadata.getStartingPos();
        long chunkEnd = chunkStart + chunkMetadata.getTotalSize();
        long previousOffset = chunkStart - 1;
        long previousFirstRow = 0;
        for (int page = 0; page < pageCount; page++) {
            long offset = offsetIndex.getOffset(page);
            long firstRow = offsetIndex.getFirstRowIndex(page);
            if (offset <= previousOffset || offset >= chunkEnd
                    || offsetIndex.getCompressedPageSize(page) <= 0
                    || firstRow < previousFirstRow || firstRow > rowGroupRowCount
                    || (page == 0 && firstRow != 0)) {
                return null;
            }
            previousOffset = offset;
            previousFirstRow = firstRow;
        }
        return offsetIndex;
    }

    public List<Column> getColumnFields()
    {
        return columnFields;
    }

    public Metrics getMetrics()
    {
        ImmutableMap.Builder<String, Metric<?>> metrics = ImmutableMap.<String, Metric<?>>builder()
                .putAll(codecMetrics)
                .put(SELECTED_POSITIONS_PUSHDOWNS, new LongCount(selectedPositionsPushdownCount));
        if (columnIndexRowsFiltered >= 0) {
            metrics.put(COLUMN_INDEX_ROWS_FILTERED, new LongCount(columnIndexRowsFiltered));
        }
        if (definitionLevelRowsFiltered >= 0) {
            metrics.put(DEFINITION_LEVEL_ROWS_FILTERED, new LongCount(definitionLevelRowsFiltered));
        }
        metrics.putAll(dataSource.getMetrics().getMetrics());

        return new Metrics(metrics.buildOrThrow());
    }

    private void initializeColumnReaders()
            throws IOException
    {
        completedRowGroupDataPageReadCount += columnReaders.values().stream()
                .mapToInt(ColumnReader::getDataPageReadCount)
                .sum();
        completedRowGroupDataPageReadCount += levelsReaders.values().stream()
                .mapToInt(LevelsReader::getDataPageReadCount)
                .sum();
        selectedPositionsPushdownCharacteristics.clear();
        for (PrimitiveField field : primitiveFields) {
            columnReaders.put(
                    field.getId(),
                    columnReaderFactory.create(field, currentRowGroupMemoryContext));
        }
        ImmutableList.Builder<OnlyNullChannel> nullFilters = ImmutableList.builder();
        for (OnlyNullChannel channel : onlyNullChannels) {
            if (hasFewNulls(channel.field())) {
                nullFilters.add(channel);
                columnReaders.put(
                        channel.field().getId(),
                        columnReaderFactory.createNullsReader(channel.field(), currentRowGroupMemoryContext));
                definitionLevelRowsFiltered = max(definitionLevelRowsFiltered, 0);
            }
        }
        currentNullFilters = nullFilters.build();
        for (PresenceField field : presenceFields) {
            levelsReaders.put(
                    field.id(),
                    columnReaderFactory.createLevelsReader(field, currentRowGroupMemoryContext));
        }
    }

    /// The engine filters rows with less work than the reader selects them when most rows remain
    private boolean hasFewNulls(PrimitiveField field)
            throws IOException
    {
        ColumnChunkMetadata metadata = currentBlockMetadata.getColumnChunkMetaData(field.getDescriptor());
        Statistics<?> statistics = metadata.getStatistics();
        return statistics != null
                && statistics.isNumNullsSet()
                && statistics.getNumNulls() * 100 <= metadata.getValueCount() * MAX_NULL_FILTER_SELECTED_PERCENTAGE;
    }

    private List<OnlyNullChannel> findOnlyNullChannels(List<TupleDomainParquetPredicate> predicates)
    {
        // Rows that one of several predicates rejects can match another one, and write validation checks every row
        if (!options.isSelectedPositionsPushdownEnabled() || writeValidation.isPresent() || predicates.size() != 1 || predicates.getFirst().hasGuardedDomains()) {
            return ImmutableList.of();
        }
        Map<ColumnDescriptor, Domain> domains = predicates.getFirst().getEffectivePredicate().getDomains().orElse(ImmutableMap.of());
        ImmutableList.Builder<OnlyNullChannel> channels = ImmutableList.builder();
        for (int channel = 0; channel < columnFields.size(); channel++) {
            if (columnFields.get(channel).field() instanceof PrimitiveField field && isFlatColumn(field.getDescriptor())) {
                Domain domain = domains.get(field.getDescriptor());
                if (domain != null && domain.isOnlyNull()) {
                    channels.add(new OnlyNullChannel(channel, field));
                }
            }
        }
        return channels.build();
    }

    public static List<PrimitiveField> getPrimitiveFields(List<Field> fields)
    {
        Map<Integer, PrimitiveField> primitiveFields = new HashMap<>();
        fields.forEach(field -> parseField(field, primitiveFields));

        return ImmutableList.copyOf(primitiveFields.values());
    }

    private static List<PresenceField> getPresenceFields(List<Field> fields, Set<Integer> primitiveFieldIds)
    {
        Map<Integer, PresenceField> presenceFields = new HashMap<>();
        fields.forEach(field -> parsePresenceFields(field, primitiveFieldIds, presenceFields));

        return ImmutableList.copyOf(presenceFields.values());
    }

    private static void parseField(Field field, Map<Integer, PrimitiveField> primitiveFields)
    {
        if (field instanceof PrimitiveField primitiveField) {
            primitiveFields.put(primitiveField.getId(), primitiveField);
        }
        else if (field instanceof GroupField groupField) {
            groupField.getChildren().stream()
                    .flatMap(Optional::stream)
                    .forEach(child -> parseField(child, primitiveFields));
        }
        else if (field instanceof VariantField variantField) {
            parseField(variantField.getMetadata(), primitiveFields);
            parseVariantValueField(variantField.getValue(), primitiveFields);
        }
    }

    private static void parseVariantValueField(VariantValueField field, Map<Integer, PrimitiveField> primitiveFields)
    {
        field.untypedValue().ifPresent(untypedValue -> parseField(untypedValue, primitiveFields));
        switch (field) {
            case UntypedField _ -> {}
            case TypedPrimitiveField primitiveField -> parseField(primitiveField.typedValue(), primitiveFields);
            case TypedObjectField objectField -> objectField.fields().forEach(child -> parseVariantValueField(child, primitiveFields));
            case TypedArrayField arrayField -> parseVariantValueField(arrayField.element(), primitiveFields);
        }
    }

    private static void parsePresenceFields(Field field, Set<Integer> primitiveFieldIds, Map<Integer, PresenceField> presenceFields)
    {
        if (field instanceof GroupField groupField) {
            groupField.getChildren().stream()
                    .flatMap(Optional::stream)
                    .forEach(child -> parsePresenceFields(child, primitiveFieldIds, presenceFields));
            groupField.getPresenceField().ifPresent(presenceField -> {
                checkArgument(
                        !primitiveFieldIds.contains(presenceField.id()),
                        "Presence field %s must not overlap with projected primitive field",
                        presenceField);
                checkArgument(
                        presenceFields.putIfAbsent(presenceField.id(), presenceField) == null,
                        "Presence field %s is already assigned to another struct",
                        presenceField);
            });
        }
    }

    public Block readBlock(Field field)
            throws IOException
    {
        return readColumnChunk(field).getBlock();
    }

    private ColumnChunk readColumnChunk(Field field)
            throws IOException
    {
        ColumnChunk columnChunk;
        if (field instanceof VariantField variantField) {
            if (variantField.getType() == VARIANT) {
                // Directly read VARIANT as a single block
                columnChunk = readVariant(variantField);
            }
            else {
                columnChunk = readVariantAsJson(variantField);
            }
        }
        else if (field.getType() instanceof RowType) {
            columnChunk = readStruct((GroupField) field);
        }
        else if (field.getType() instanceof MapType) {
            columnChunk = readMap((GroupField) field);
        }
        else if (field.getType() instanceof ArrayType) {
            columnChunk = readArray((GroupField) field);
        }
        else {
            columnChunk = readPrimitive((PrimitiveField) field);
        }
        return columnChunk;
    }

    public ParquetDataSource getDataSource()
    {
        return dataSource;
    }

    public AggregatedMemoryContext getMemoryContext()
    {
        return memoryContext;
    }

    private static FilteredRowRanges[] calculateFilteredRowRanges(
            List<RowGroupInfo> rowGroups,
            List<TupleDomainParquetPredicate> parquetPredicates,
            List<PrimitiveField> primitiveFields)
            throws ParquetCorruptionException
    {
        FilteredRowRanges[] blockRowRanges = new FilteredRowRanges[rowGroups.size()];
        if (parquetPredicates.isEmpty()) {
            return blockRowRanges;
        }
        Set<ColumnPath> paths = primitiveFields.stream()
                .map(field -> ColumnPath.get(field.getDescriptor().getPath()))
                .collect(toImmutableSet());
        boolean hasGuardedDomains = parquetPredicates.stream().anyMatch(TupleDomainParquetPredicate::hasGuardedDomains);
        Optional<FilterPredicate> filter = Optional.empty();
        if (!hasGuardedDomains) {
            filter = TupleDomainParquetPredicate.toParquetFilter(parquetPredicates, paths);
            if (filter.isEmpty()) {
                return blockRowRanges;
            }
        }
        for (int rowGroup = 0; rowGroup < rowGroups.size(); rowGroup++) {
            RowGroupInfo rowGroupInfo = rowGroups.get(rowGroup);
            Optional<ColumnIndexStore> rowGroupColumnIndexStore = rowGroupInfo.columnIndexStore();
            if (rowGroupColumnIndexStore.isEmpty()) {
                continue;
            }
            if (hasGuardedDomains) {
                filter = TupleDomainParquetPredicate.toParquetFilter(TupleDomainParquetPredicate.forRowGroup(parquetPredicates, rowGroupInfo.prunedBlockMetadata()), paths);
                if (filter.isEmpty()) {
                    continue;
                }
            }
            long rowGroupRowCount = rowGroupInfo.prunedBlockMetadata().getRowCount();
            FilteredRowRanges rowRanges = new FilteredRowRanges(ColumnIndexFilter.calculateRowRanges(
                    FilterCompat.get(filter.get()),
                    rowGroupColumnIndexStore.get(),
                    paths,
                    rowGroupRowCount));
            if (rowRanges.getRowCount() < rowGroupRowCount) {
                blockRowRanges[rowGroup] = rowRanges;
            }
        }
        return blockRowRanges;
    }

    private void validateWritePageChecksum(SourcePage sourcePage)
    {
        if (writeChecksumBuilder.isPresent()) {
            Page page = sourcePage.getPage();
            writeChecksumBuilder.get().addPage(page);
            rowGroupStatisticsValidation.orElseThrow().addPage(page);
        }
    }

    private void validateBlockMetadata(List<RowGroupInfo> rowGroups)
            throws ParquetCorruptionException
    {
        if (writeValidation.isPresent()) {
            writeValidation.get().validateBlocksMetadata(dataSource.getId(), rowGroups);
        }
    }

    @SuppressWarnings("FormatStringAnnotation")
    @FormatMethod
    private void validateWrite(Predicate<ParquetWriteValidation> test, String messageFormat, Object... args)
            throws ParquetCorruptionException
    {
        if (writeValidation.isPresent() && !test.test(writeValidation.get())) {
            throw new ParquetCorruptionException(dataSource.getId(), "Write validation failed: " + messageFormat, args);
        }
    }

    private record PhysicalColumn(int id, ColumnDescriptor descriptor) {}
}
