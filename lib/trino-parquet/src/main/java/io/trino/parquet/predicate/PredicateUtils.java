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
package io.trino.parquet.predicate;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.io.ByteStreams;
import com.google.common.io.CountingInputStream;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.parquet.BloomFilterReader;
import io.trino.parquet.DictionaryPage;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSource.RangeMergeOptions;
import io.trino.parquet.ParquetEncoding;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.PrefetchedSlice;
import io.trino.parquet.crypto.AesCipherUtils;
import io.trino.parquet.crypto.ColumnDecryptionContext;
import io.trino.parquet.crypto.FileDecryptionContext;
import io.trino.parquet.crypto.ModuleType;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.metadata.PrunedBlockMetadata;
import io.trino.parquet.predicate.TupleDomainParquetPredicate.BloomFilterPredicates;
import io.trino.parquet.predicate.TupleDomainParquetPredicate.GuardedDomain;
import io.trino.parquet.reader.ChunkedInputStream;
import io.trino.parquet.reader.PruningPrefetcher;
import io.trino.parquet.reader.RowGroupInfo;
import io.trino.parquet.reader.TrinoColumnIndexStore;
import io.trino.parquet.reader.TrinoColumnIndexStore.ColumnIndexRequest;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.format.BlockCipher.Decryptor;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.format.DictionaryPageHeader;
import org.apache.parquet.format.InvalidParquetMetadataException;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.PageType;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.schema.MessageType;
import org.joda.time.DateTimeZone;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.parquet.BloomFilterReader.hasBloomFilter;
import static io.trino.parquet.ParquetCompressionUtils.decompress;
import static io.trino.parquet.ParquetReaderUtils.isOnlyDictionaryEncodingPages;
import static io.trino.parquet.ParquetTypeUtils.getParquetEncoding;
import static io.trino.parquet.ParquetValidationUtils.validateParquet;
import static io.trino.parquet.metadata.PrunedBlockMetadata.createPrunedColumnsMetadata;
import static io.trino.parquet.reader.TrinoColumnIndexStore.canUseColumnIndexes;
import static io.trino.parquet.reader.TrinoColumnIndexStore.deferOffsetIndexes;
import static io.trino.parquet.reader.TrinoColumnIndexStore.loadBatchColumnIndexes;
import static io.trino.parquet.reader.TrinoColumnIndexStore.loadOffsetIndexes;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static org.apache.parquet.format.Util.readPageHeader;

public final class PredicateUtils
{
    // Maximum size of dictionary that we will read for row-group pruning.
    // Reading larger dictionaries is typically not beneficial. Before checking
    // the dictionary, the row-group, page indexes and bloomfilters have already been checked
    // and when the dictionary does not eliminate a row-group, the work done to
    // decode the dictionary and match it with predicates is wasted.
    public static final int MAX_DICTIONARY_SIZE = 8096;

    // Dictionaries are separated mostly by data pages. Bridge gaps up to 8 KiB even
    // when the gaps account for most of a read, but cap the merged read at 1 MiB.
    private static final RangeMergeOptions DICTIONARY_MERGE_OPTIONS = new RangeMergeOptions(DataSize.of(64, KILOBYTE), DataSize.of(1, MEGABYTE), DataSize.of(8, KILOBYTE));

    private PredicateUtils() {}

    public static boolean isStatisticsOverflow(Type type, long min, long max)
    {
        if (type == TINYINT) {
            return min < Byte.MIN_VALUE || max > Byte.MAX_VALUE;
        }
        if (type == SMALLINT) {
            return min < Short.MIN_VALUE || max > Short.MAX_VALUE;
        }
        if (type == INTEGER || type == DATE) {
            return min < Integer.MIN_VALUE || max > Integer.MAX_VALUE;
        }
        if (type == BIGINT) {
            return false;
        }
        if (type instanceof DecimalType decimalType) {
            if (!decimalType.isShort()) {
                // Smallest long decimal type with 0 scale has broader range than representable in long, as used in ParquetLongStatistics
                return false;
            }
            return BigDecimal.valueOf(min, decimalType.getScale()).compareTo(minimalValue(decimalType)) < 0 ||
                    BigDecimal.valueOf(max, decimalType.getScale()).compareTo(maximalValue(decimalType)) > 0;
        }

        throw new IllegalArgumentException("Unsupported type: " + type);
    }

    private static BigDecimal minimalValue(DecimalType decimalType)
    {
        return new BigDecimal(format("-%s.%s", "9".repeat(decimalType.getPrecision() - decimalType.getScale()), "9".repeat(decimalType.getScale())));
    }

    private static BigDecimal maximalValue(DecimalType decimalType)
    {
        return new BigDecimal(format("+%s.%s", "9".repeat(decimalType.getPrecision() - decimalType.getScale()), "9".repeat(decimalType.getScale())));
    }

    public static TupleDomainParquetPredicate buildPredicate(
            MessageType requestedSchema,
            TupleDomain<ColumnDescriptor> parquetTupleDomain,
            Map<List<String>, ColumnDescriptor> descriptorsByPath,
            DateTimeZone timeZone)
    {
        return buildPredicate(requestedSchema, parquetTupleDomain, ImmutableList.of(), descriptorsByPath, timeZone);
    }

    public static TupleDomainParquetPredicate buildPredicate(
            MessageType requestedSchema,
            TupleDomain<ColumnDescriptor> parquetTupleDomain,
            List<GuardedDomain> guardedDomains,
            Map<List<String>, ColumnDescriptor> descriptorsByPath,
            DateTimeZone timeZone)
    {
        ImmutableList.Builder<ColumnDescriptor> columnReferences = ImmutableList.builder();
        for (String[] paths : requestedSchema.getPaths()) {
            ColumnDescriptor descriptor = descriptorsByPath.get(Arrays.asList(paths));
            if (descriptor != null) {
                columnReferences.add(descriptor);
            }
        }
        return new TupleDomainParquetPredicate(parquetTupleDomain, guardedDomains, columnReferences.build(), timeZone);
    }

    // TODO Move the pruning stages and shared read context into a per-split RowGroupPruner.
    public static List<RowGroupInfo> getFilteredRowGroups(
            long splitStart,
            long splitLength,
            ParquetDataSource dataSource,
            ParquetMetadata parquetMetadata,
            List<TupleDomain<ColumnDescriptor>> parquetTupleDomains,
            List<TupleDomainParquetPredicate> parquetPredicates,
            Map<List<String>, ColumnDescriptor> descriptorsByPath,
            DateTimeZone timeZone,
            int domainCompactionThreshold,
            ParquetReaderOptions options,
            AggregatedMemoryContext memoryContext)
            throws IOException
    {
        requireNonNull(memoryContext, "memoryContext is null");
        List<BlockMetadata> blocks = parquetMetadata.getBlocks(splitStart, splitLength);
        if (blocks.isEmpty()) {
            return ImmutableList.of();
        }

        Set<ColumnPath> columnsRead = descriptorsByPath.values().stream()
                .map(column -> ColumnPath.get(column.getPath()))
                .collect(toImmutableSet());
        boolean hasGuardedDomains = parquetPredicates.stream().anyMatch(TupleDomainParquetPredicate::hasGuardedDomains);
        Set<ColumnPath> sharedFilteredColumns = ImmutableSet.of();
        if (!hasGuardedDomains) {
            sharedFilteredColumns = getFilteredColumns(parquetTupleDomains);
        }

        // Filter all row groups using in-memory statistics before scheduling any reads.
        RowGroupInfo[] decidedRowGroups = new RowGroupInfo[blocks.size()];
        List<RowGroupCandidate> pendingCandidates = new ArrayList<>();
        for (int blockIndex = 0; blockIndex < blocks.size(); blockIndex++) {
            BlockMetadata block = blocks.get(blockIndex);
            PrunedBlockMetadata columnsMetadata = createPrunedColumnsMetadata(block, dataSource.getId(), descriptorsByPath);
            if (columnsMetadata.getRowCount() == 0) {
                continue;
            }
            Map<ColumnDescriptor, Statistics<?>> columnStatistics = getStatistics(columnsMetadata, descriptorsByPath);
            Map<ColumnDescriptor, Long> columnValueCounts = getColumnValueCounts(columnsMetadata, descriptorsByPath);
            List<TupleDomainParquetPredicate> rowGroupPredicates = TupleDomainParquetPredicate.forRowGroup(parquetPredicates, columnsMetadata);
            List<TupleDomain<ColumnDescriptor>> rowGroupTupleDomains = parquetTupleDomains;
            if (hasGuardedDomains) {
                rowGroupTupleDomains = rowGroupPredicates.stream()
                        .map(TupleDomainParquetPredicate::getEffectivePredicate)
                        .collect(toImmutableList());
            }

            List<DisjunctCandidate> disjuncts = new ArrayList<>();
            boolean unconditionallyMatched = false;
            for (int i = 0; i < rowGroupTupleDomains.size(); i++) {
                TupleDomain<ColumnDescriptor> parquetTupleDomain = rowGroupTupleDomains.get(i);
                Optional<List<ColumnDescriptor>> candidateColumns = rowGroupPredicates.get(i).getIndexLookupCandidates(columnValueCounts, columnStatistics, dataSource.getId());
                if (candidateColumns.isEmpty()) {
                    continue;
                }
                if (candidateColumns.get().isEmpty()) {
                    // The page index cannot exclude any page when the row group statistics already prove that every row matches,
                    // so the reader is not given the index and does not fetch it
                    decidedRowGroups[blockIndex] = new RowGroupInfo(columnsMetadata, block.fileRowCountOffset(), Optional.empty());
                    unconditionallyMatched = true;
                    break;
                }
                // Perform column index, bloom filter checks and dictionary lookups only for the subset of columns where it can be useful.
                // This prevents unnecessary filesystem reads and decoding work when the predicate on a column comes from
                // file-level min/max stats or more generally when the predicate selects a range equal to or wider than row-group min/max.
                TupleDomainParquetPredicate indexPredicate = new TupleDomainParquetPredicate(parquetTupleDomain, candidateColumns.get(), timeZone);
                disjuncts.add(new DisjunctCandidate(indexPredicate, candidateColumns.get()));
            }
            if (!unconditionallyMatched && !disjuncts.isEmpty()) {
                Set<ColumnPath> filteredColumns = sharedFilteredColumns;
                if (hasGuardedDomains) {
                    filteredColumns = getFilteredColumns(rowGroupTupleDomains);
                }
                pendingCandidates.add(new RowGroupCandidate(blockIndex, block, columnsMetadata, columnValueCounts, filteredColumns, disjuncts));
            }
        }

        if (pendingCandidates.isEmpty()) {
            return collectDecidedRowGroups(decidedRowGroups);
        }

        Optional<FileDecryptionContext> decryptionContext = parquetMetadata.getDecryptionContext();
        Optional<PrefetchedSlice> prefetchedMetadata = parquetMetadata.getPrefetchedMetadata();

        if (options.isUseColumnIndex()) {
            filterByColumnIndexes(dataSource, pendingCandidates, columnsRead, options, decryptionContext, prefetchedMetadata, memoryContext);
            if (pendingCandidates.isEmpty()) {
                return collectDecidedRowGroups(decidedRowGroups);
            }
        }

        for (RowGroupCandidate candidate : pendingCandidates) {
            for (DisjunctCandidate disjunct : candidate.disjuncts) {
                for (ColumnDescriptor column : disjunct.candidateColumns) {
                    ColumnChunkMetadata chunkMetadata = candidate.columnsMetadata.getColumnChunkMetaData(column);
                    if (isOnlyDictionaryEncodingPages(chunkMetadata) && chunkMetadata.getTotalSize() > 0) {
                        disjunct.pendingDictionaryColumns.add(column);
                    }
                }
            }
        }
        if (options.useBloomFilter()) {
            filterByBloomFilters(dataSource, pendingCandidates, domainCompactionThreshold, decryptionContext, prefetchedMetadata, memoryContext, options);
        }

        // Resolve legacy dictionary locations together, before separate columns need them.
        var missingOffsets = HashMultimap.<TrinoColumnIndexStore, ColumnChunkMetadata>create();
        for (RowGroupCandidate candidate : pendingCandidates) {
            if (candidate.columnIndexStore == null || candidate.disjuncts.stream().anyMatch(DisjunctCandidate::hasNoPendingChecks)) {
                continue;
            }
            for (DisjunctCandidate disjunct : candidate.disjuncts) {
                for (ColumnDescriptor descriptor : disjunct.pendingDictionaryColumns) {
                    ColumnChunkMetadata chunkMetadata = candidate.columnsMetadata.getColumnChunkMetaData(descriptor);
                    if (chunkMetadata.getStartingPos() == chunkMetadata.getFirstDataPageOffset() &&
                            chunkMetadata.getOffsetIndexReference() != null &&
                            candidate.columnIndexStore.getOffsetIndex(chunkMetadata.getPath()) == null) {
                        missingOffsets.put(candidate.columnIndexStore, chunkMetadata);
                    }
                }
            }
        }
        if (!missingOffsets.isEmpty()) {
            loadOffsetIndexes(dataSource, missingOffsets, decryptionContext, prefetchedMetadata, memoryContext);
        }

        filterByDictionaries(dataSource, pendingCandidates, options, decryptionContext, memoryContext);

        // Only surviving row groups share the lazy offset index read.
        Map<TrinoColumnIndexStore, BlockMetadata> survivingBlocks = new LinkedHashMap<>();
        for (RowGroupCandidate candidate : pendingCandidates) {
            if (candidate.disjuncts.isEmpty()) {
                continue;
            }
            if (candidate.columnIndexStore != null) {
                survivingBlocks.put(candidate.columnIndexStore, candidate.block);
            }
            decidedRowGroups[candidate.blockIndex] = new RowGroupInfo(
                    candidate.columnsMetadata,
                    candidate.block.fileRowCountOffset(),
                    Optional.ofNullable(candidate.columnIndexStore));
        }
        deferOffsetIndexes(dataSource, survivingBlocks, columnsRead, decryptionContext, prefetchedMetadata, memoryContext);

        return collectDecidedRowGroups(decidedRowGroups);
    }

    private static void filterByColumnIndexes(
            ParquetDataSource dataSource,
            List<RowGroupCandidate> pendingCandidates,
            Set<ColumnPath> columnsRead,
            ParquetReaderOptions options,
            Optional<FileDecryptionContext> decryptionContext,
            Optional<PrefetchedSlice> prefetchedMetadata,
            AggregatedMemoryContext memoryContext)
            throws ParquetCorruptionException
    {
        List<RowGroupCandidate> eligibleCandidates = new ArrayList<>();
        List<ColumnIndexRequest> requests = new ArrayList<>();
        for (RowGroupCandidate candidate : pendingCandidates) {
            if (canUseColumnIndexes(candidate.block, columnsRead, candidate.filteredColumns)) {
                eligibleCandidates.add(candidate);
                requests.add(new ColumnIndexRequest(candidate.block, candidate.filteredColumns));
            }
        }
        if (eligibleCandidates.isEmpty()) {
            return;
        }

        List<TrinoColumnIndexStore> stores = loadBatchColumnIndexes(
                dataSource,
                requests,
                columnsRead,
                options,
                decryptionContext,
                prefetchedMetadata,
                memoryContext);

        for (int i = 0; i < eligibleCandidates.size(); i++) {
            RowGroupCandidate candidate = eligibleCandidates.get(i);
            candidate.columnIndexStore = stores.get(i);
            Iterator<DisjunctCandidate> iterator = candidate.disjuncts.iterator();
            while (iterator.hasNext()) {
                if (!iterator.next().indexPredicate.matches(candidate.columnValueCounts, candidate.columnIndexStore, dataSource.getId())) {
                    iterator.remove();
                }
            }
        }
        pendingCandidates.removeIf(candidate -> candidate.disjuncts.isEmpty());
    }

    private static void filterByBloomFilters(
            ParquetDataSource dataSource,
            List<RowGroupCandidate> pendingCandidates,
            int domainCompactionThreshold,
            Optional<FileDecryptionContext> decryptionContext,
            Optional<PrefetchedSlice> prefetchedMetadata,
            AggregatedMemoryContext memoryContext,
            ParquetReaderOptions options)
            throws ParquetCorruptionException
    {
        BloomFilterPredicates predicates = new BloomFilterPredicates(domainCompactionThreshold);
        for (RowGroupCandidate candidate : pendingCandidates) {
            for (DisjunctCandidate disjunct : candidate.disjuncts) {
                disjunct.bloomPredicates = predicates.forRowGroup(disjunct.indexPredicate, column -> hasBloomFilter(candidate.columnsMetadata.getColumnChunkMetaData(column)));
                if (disjunct.hasNoPendingChecks()) {
                    break;
                }
            }
        }

        // One column per round preserves short-circuiting. Prefer prefetched filters to avoid I/O.
        BloomFilterReader reader = new BloomFilterReader(dataSource, decryptionContext, prefetchedMetadata, memoryContext, options);
        while (true) {
            List<SelectedColumn> round = new ArrayList<>();
            for (RowGroupCandidate candidate : pendingCandidates) {
                SelectedColumn next = selectNextColumn(
                        candidate,
                        disjunct -> disjunct.bloomPredicates.keySet(),
                        chunkMetadata -> {
                            var read = reader.plan(chunkMetadata);
                            return new ReadPriority(read.prefetched().isPresent(), read.length(), chunkMetadata.getBloomFilterOffset());
                        });
                if (next != null) {
                    round.add(next);
                }
            }
            if (round.isEmpty()) {
                break;
            }
            reader.readBloomFilters(round, SelectedColumn::metadata, PredicateUtils::applyBloomFilterResult);
        }
    }

    private static void applyBloomFilterResult(SelectedColumn column, Optional<BloomFilter> bloomFilter)
    {
        RowGroupCandidate candidate = column.candidate();
        ColumnDescriptor descriptor = column.descriptor();
        Iterator<DisjunctCandidate> iterator = candidate.disjuncts.iterator();
        while (iterator.hasNext()) {
            DisjunctCandidate disjunct = iterator.next();
            if (disjunct.bloomPredicates.isEmpty()) {
                continue;
            }
            Predicate<BloomFilter> columnPredicate = disjunct.bloomPredicates.remove(descriptor);
            if (columnPredicate == null) {
                continue;
            }
            if (bloomFilter.isPresent() && !columnPredicate.test(bloomFilter.get())) {
                iterator.remove();
            }
        }
    }

    private static void filterByDictionaries(
            ParquetDataSource dataSource,
            List<RowGroupCandidate> pendingCandidates,
            ParquetReaderOptions options,
            Optional<FileDecryptionContext> decryptionContext,
            AggregatedMemoryContext memoryContext)
            throws IOException
    {
        LocalMemoryContext dictionaryMemory = memoryContext.newLocalMemoryContext(PredicateUtils.class.getSimpleName());
        try {
            while (true) {
                List<PlannedDictionaryRead> reads = new ArrayList<>();
                for (RowGroupCandidate candidate : pendingCandidates) {
                    SelectedColumn next = selectNextColumn(
                            candidate,
                            disjunct -> disjunct.pendingDictionaryColumns,
                            chunkMetadata -> new ReadPriority(false, dictionaryReadLength(candidate, chunkMetadata), chunkMetadata.getStartingPos()));
                    if (next != null) {
                        ColumnChunkMetadata chunkMetadata = next.metadata();
                        reads.add(new PlannedDictionaryRead(next, new DiskRange(chunkMetadata.getStartingPos(), dictionaryReadLength(candidate, chunkMetadata))));
                    }
                }
                if (reads.isEmpty()) {
                    return;
                }
                PruningPrefetcher.readInOrder(dataSource, reads, PlannedDictionaryRead::range, memoryContext, DICTIONARY_MERGE_OPTIONS, (entry, stream) -> {
                    Optional<DictionaryPage> dictionary;
                    try {
                        dictionary = readDictionaryPage(dataSource, stream, entry, options, decryptionContext, memoryContext, dictionaryMemory);
                    }
                    catch (UncheckedIOException e) {
                        // ChunkedInputStream wraps transport failures while reading either the header or the payload.
                        throw e.getCause();
                    }
                    applyDictionaryResult(entry.column(), dictionary);
                    dictionaryMemory.setBytes(0);
                });
            }
        }
        finally {
            dictionaryMemory.close();
        }
    }

    @Nullable
    private static SelectedColumn selectNextColumn(
            RowGroupCandidate candidate,
            Function<DisjunctCandidate, Set<ColumnDescriptor>> pendingColumns,
            Function<ColumnChunkMetadata, ReadPriority> priority)
            throws ParquetCorruptionException
    {
        if (candidate.disjuncts.isEmpty()) {
            return null;
        }
        Map<ColumnDescriptor, Integer> counts = null;
        Iterable<ColumnDescriptor> descriptors;
        if (candidate.disjuncts.size() == 1) {
            descriptors = pendingColumns.apply(candidate.disjuncts.getFirst());
        }
        else {
            counts = new HashMap<>();
            for (DisjunctCandidate disjunct : candidate.disjuncts) {
                if (disjunct.hasNoPendingChecks()) {
                    return null;
                }
                for (ColumnDescriptor descriptor : pendingColumns.apply(disjunct)) {
                    counts.merge(descriptor, 1, Integer::sum);
                }
            }
            descriptors = counts.keySet();
        }

        SelectedColumn best = null;
        ReadPriority bestPriority = null;
        int bestCount = 0;
        for (ColumnDescriptor descriptor : descriptors) {
            int count = counts == null ? 1 : counts.get(descriptor);
            ColumnChunkMetadata chunkMetadata = candidate.columnsMetadata.getColumnChunkMetaData(descriptor);
            ReadPriority current = priority.apply(chunkMetadata);
            if (bestPriority == null || current.preferredTo(bestPriority, count, bestCount)) {
                best = new SelectedColumn(candidate, descriptor, chunkMetadata);
                bestPriority = current;
                bestCount = count;
            }
        }
        return best;
    }

    private record ReadPriority(boolean prefetched, long size, long offset)
    {
        // Prefer free reads, then the column shared by the most disjuncts, then the cheapest read.
        public boolean preferredTo(ReadPriority other, int count, int otherCount)
        {
            if (prefetched != other.prefetched) {
                return prefetched;
            }
            if (count != otherCount) {
                return count > otherCount;
            }
            return size < other.size || (size == other.size && offset < other.offset);
        }
    }

    private static void applyDictionaryResult(SelectedColumn selection, Optional<DictionaryPage> dictionaryPage)
    {
        ColumnDescriptor descriptor = selection.descriptor();
        ColumnChunkMetadata chunkMetadata = selection.metadata();
        Statistics<?> columnStatistics = chunkMetadata.getStatistics();
        boolean nullAllowed = columnStatistics == null || columnStatistics.getNumNulls() != 0;
        DictionaryDescriptor dictionaryDescriptor = new DictionaryDescriptor(descriptor, nullAllowed, dictionaryPage);

        Iterator<DisjunctCandidate> iterator = selection.candidate().disjuncts.iterator();
        while (iterator.hasNext()) {
            DisjunctCandidate disjunct = iterator.next();
            if (!disjunct.pendingDictionaryColumns.remove(descriptor)) {
                continue;
            }
            if (!disjunct.indexPredicate.matches(dictionaryDescriptor)) {
                iterator.remove();
            }
        }
    }

    private static List<RowGroupInfo> collectDecidedRowGroups(RowGroupInfo[] decidedRowGroups)
    {
        ImmutableList.Builder<RowGroupInfo> builder = ImmutableList.builder();
        for (RowGroupInfo rowGroupInfo : decidedRowGroups) {
            if (rowGroupInfo != null) {
                builder.add(rowGroupInfo);
            }
        }
        return builder.build();
    }

    private static Set<ColumnPath> getFilteredColumns(List<TupleDomain<ColumnDescriptor>> tupleDomains)
    {
        return tupleDomains.stream()
                .flatMap(domain -> domain.getDomains().stream())
                .flatMap(domains -> domains.keySet().stream())
                .map(column -> ColumnPath.get(column.getPath()))
                .collect(toImmutableSet());
    }

    private static Map<ColumnDescriptor, Statistics<?>> getStatistics(PrunedBlockMetadata columnsMetadata, Map<List<String>, ColumnDescriptor> descriptorsByPath)
            throws ParquetCorruptionException
    {
        ImmutableMap.Builder<ColumnDescriptor, Statistics<?>> statistics = ImmutableMap.builderWithExpectedSize(descriptorsByPath.size());
        for (ColumnDescriptor descriptor : descriptorsByPath.values()) {
            ColumnChunkMetadata chunkMetadata = columnsMetadata.getColumnChunkMetaData(descriptor);
            Statistics<?> columnStatistics = chunkMetadata.getStatistics();
            if (columnStatistics != null) {
                statistics.put(descriptor, columnStatistics);
            }
        }
        return statistics.buildOrThrow();
    }

    private static Map<ColumnDescriptor, Long> getColumnValueCounts(PrunedBlockMetadata columnsMetadata, Map<List<String>, ColumnDescriptor> descriptorsByPath)
            throws ParquetCorruptionException
    {
        ImmutableMap.Builder<ColumnDescriptor, Long> columnValueCounts = ImmutableMap.builderWithExpectedSize(descriptorsByPath.size());
        for (ColumnDescriptor descriptor : descriptorsByPath.values()) {
            ColumnChunkMetadata chunkMetadata = columnsMetadata.getColumnChunkMetaData(descriptor);
            columnValueCounts.put(descriptor, chunkMetadata.getValueCount());
        }
        return columnValueCounts.buildOrThrow();
    }

    private static long dictionaryReadLength(RowGroupCandidate candidate, ColumnChunkMetadata chunkMetadata)
    {
        long explicitSize = chunkMetadata.getFirstDataPageOffset() - chunkMetadata.getStartingPos();
        if (explicitSize > 0) {
            return explicitSize;
        }
        // Pre-PARQUET-1977 files may omit dictionaryPageOffset or point firstDataPageOffset at the dictionary page;
        // derive the dictionary page size from OffsetIndex if available, otherwise fall back to the full column chunk.
        if (candidate.columnIndexStore != null) {
            OffsetIndex offsetIndex = candidate.columnIndexStore.getOffsetIndex(chunkMetadata.getPath());
            if (offsetIndex != null && chunkMetadata.getStartingPos() < offsetIndex.getOffset(0)) {
                return offsetIndex.getOffset(0) - chunkMetadata.getStartingPos();
            }
        }
        return chunkMetadata.getTotalSize();
    }

    private static Optional<DictionaryPage> readDictionaryPage(
            ParquetDataSource dataSource,
            ChunkedInputStream stream,
            PlannedDictionaryRead read,
            ParquetReaderOptions options,
            Optional<FileDecryptionContext> decryptionContext,
            AggregatedMemoryContext memoryContext,
            LocalMemoryContext dictionaryMemory)
            throws IOException
    {
        ColumnChunkMetadata chunkMetadata = read.column().metadata();
        Optional<ColumnDecryptionContext> columnContext = decryptionContext.flatMap(context -> context.getColumnDecryptionContext(chunkMetadata.getPath()));
        Decryptor decryptor = null;
        byte[] headerAad = null;
        if (columnContext.isPresent()) {
            decryptor = columnContext.get().metadataDecryptor();
            headerAad = AesCipherUtils.createModuleAAD(columnContext.get().fileAad(), ModuleType.DictionaryPageHeader, chunkMetadata.getRowGroupOrdinal(), chunkMetadata.getColumnOrdinal(), -1);
        }

        if (read.range().length() > options.getMaxBufferSize().toBytes()) {
            // An oversized range may include data pages after the dictionary. Stop at the dictionary payload.
            stream.disableNextReadPrefetch();
        }
        CountingInputStream input = new CountingInputStream(stream);
        PageHeader pageHeader;
        try {
            pageHeader = readPageHeader(input, decryptor, headerAad);
        }
        catch (InvalidParquetMetadataException e) {
            throw new ParquetCorruptionException(e, dataSource.getId(), "Invalid dictionary header for column %s at offset %s: %s", chunkMetadata.getPath(), read.range().offset(), e.getMessage());
        }
        if (pageHeader.type != PageType.DICTIONARY_PAGE || pageHeader.getDictionary_page_header().getNum_values() > MAX_DICTIONARY_SIZE) {
            return Optional.empty();
        }
        int compressedSize = pageHeader.getCompressed_page_size();
        int uncompressedSize = pageHeader.getUncompressed_page_size();
        long remaining = read.range().length() - input.getCount();
        validateParquet(compressedSize >= 0 && compressedSize <= remaining,
                dataSource.getId(),
                "Invalid compressed dictionary size %s for column %s with %s bytes remaining",
                compressedSize,
                chunkMetadata.getPath(),
                remaining);
        validateParquet(uncompressedSize >= 0 && uncompressedSize <= options.getMaxPageReadSize().toBytes(),
                dataSource.getId(),
                "Invalid uncompressed dictionary size %s for column %s",
                uncompressedSize,
                chunkMetadata.getPath());

        // The range reader already owns the current chunk. Charge only additional buffers through the predicate check.
        CompressionCodec codec = chunkMetadata.getCodec().getParquetCompressionCodec();
        long bytes = 0;
        if (columnContext.isPresent()) {
            // The input copy and the plaintext (at most the ciphertext size) are live together during decryption.
            bytes = 2L * compressedSize;
        }
        else if (compressedSize > stream.available()) {
            bytes = compressedSize;
        }
        if (codec != CompressionCodec.UNCOMPRESSED) {
            bytes += uncompressedSize;
        }
        if (bytes > 0) {
            dataSource.reserveReadMemory(memoryContext, dictionaryMemory, bytes);
        }

        Slice compressedData;
        if (columnContext.isPresent()) {
            byte[] encrypted = new byte[compressedSize];
            ByteStreams.readFully(stream, encrypted);
            byte[] aad = AesCipherUtils.createModuleAAD(
                    columnContext.get().fileAad(),
                    ModuleType.DictionaryPage,
                    chunkMetadata.getRowGroupOrdinal(),
                    chunkMetadata.getColumnOrdinal(),
                    -1);
            compressedData = wrappedBuffer(columnContext.get().dataDecryptor().decrypt(encrypted, aad));
        }
        else {
            compressedData = stream.getSlice(compressedSize);
        }

        DictionaryPageHeader dictionaryHeader = pageHeader.getDictionary_page_header();
        ParquetEncoding encoding = getParquetEncoding(Encoding.valueOf(dictionaryHeader.getEncoding().name()));
        int dictionarySize = dictionaryHeader.getNum_values();
        try {
            Slice data = decompress(dataSource.getId(), codec, compressedData, uncompressedSize);
            return Optional.of(new DictionaryPage(data, dictionarySize, encoding));
        }
        catch (IOException e) {
            throw new ParquetDecodingException("Could not decode the dictionary for " + chunkMetadata.getPath(), e);
        }
    }

    private record PlannedDictionaryRead(SelectedColumn column, DiskRange range) {}

    private record SelectedColumn(RowGroupCandidate candidate, ColumnDescriptor descriptor, ColumnChunkMetadata metadata) {}

    private static final class DisjunctCandidate
    {
        public final TupleDomainParquetPredicate indexPredicate;
        public final List<ColumnDescriptor> candidateColumns;
        public Map<ColumnDescriptor, Predicate<BloomFilter>> bloomPredicates = ImmutableMap.of();
        public final Set<ColumnDescriptor> pendingDictionaryColumns = new HashSet<>();

        public DisjunctCandidate(TupleDomainParquetPredicate indexPredicate, List<ColumnDescriptor> candidateColumns)
        {
            this.indexPredicate = requireNonNull(indexPredicate, "indexPredicate is null");
            this.candidateColumns = requireNonNull(candidateColumns, "candidateColumns is null");
        }

        // Both the Bloom filter predicates and the dictionary columns must be exhausted.
        public boolean hasNoPendingChecks()
        {
            return bloomPredicates.isEmpty() && pendingDictionaryColumns.isEmpty();
        }
    }

    private static final class RowGroupCandidate
    {
        public final int blockIndex;
        public final BlockMetadata block;
        public final PrunedBlockMetadata columnsMetadata;
        public final Map<ColumnDescriptor, Long> columnValueCounts;
        public final Set<ColumnPath> filteredColumns;
        public final List<DisjunctCandidate> disjuncts;
        @Nullable
        public TrinoColumnIndexStore columnIndexStore;

        public RowGroupCandidate(
                int blockIndex,
                BlockMetadata block,
                PrunedBlockMetadata columnsMetadata,
                Map<ColumnDescriptor, Long> columnValueCounts,
                Set<ColumnPath> filteredColumns,
                List<DisjunctCandidate> disjuncts)
        {
            this.blockIndex = blockIndex;
            this.block = block;
            this.columnsMetadata = columnsMetadata;
            this.columnValueCounts = columnValueCounts;
            this.filteredColumns = filteredColumns;
            this.disjuncts = disjuncts;
        }
    }
}
