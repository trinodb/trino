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
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.Slices;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.parquet.BloomFilterReader;
import io.trino.parquet.DictionaryPage;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSourceId;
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
import org.apache.parquet.format.BlockCipher;
import org.apache.parquet.format.DictionaryPageHeader;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.PageType;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.internal.filter2.columnindex.ColumnIndexStore;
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
import static io.trino.parquet.BloomFilterReader.hasBloomFilter;
import static io.trino.parquet.ParquetCompressionUtils.decompress;
import static io.trino.parquet.ParquetReaderUtils.isOnlyDictionaryEncodingPages;
import static io.trino.parquet.ParquetTypeUtils.getParquetEncoding;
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
import static java.lang.Math.toIntExact;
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
                    if (isOnlyDictionaryEncodingPages(candidate.columnsMetadata.getColumnChunkMetaData(column))) {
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

        // Only surviving row groups share the lazy offset index read.
        Map<TrinoColumnIndexStore, BlockMetadata> survivingBlocks = new LinkedHashMap<>();
        for (RowGroupCandidate candidate : pendingCandidates) {
            boolean matches = false;
            for (DisjunctCandidate disjunct : candidate.disjuncts) {
                if (disjunct.hasNoPendingChecks() || dictionaryPredicatesMatch(
                        disjunct.indexPredicate,
                        candidate.columnsMetadata,
                        dataSource,
                        descriptorsByPath,
                        disjunct.pendingDictionaryColumns,
                        Optional.ofNullable(candidate.columnIndexStore),
                        decryptionContext)) {
                    matches = true;
                    break;
                }
            }
            if (!matches) {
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

    private static boolean dictionaryPredicatesMatch(
            TupleDomainParquetPredicate parquetPredicate,
            PrunedBlockMetadata columnsMetadata,
            ParquetDataSource dataSource,
            Map<List<String>, ColumnDescriptor> descriptorsByPath,
            Set<ColumnDescriptor> candidateColumns,
            Optional<ColumnIndexStore> columnIndexStore,
            Optional<FileDecryptionContext> decryptionContext)
            throws IOException
    {
        for (ColumnDescriptor descriptor : descriptorsByPath.values()) {
            ColumnChunkMetadata columnMetaData = columnsMetadata.getColumnChunkMetaData(descriptor);
            if (!candidateColumns.contains(descriptor)) {
                continue;
            }
            if (isOnlyDictionaryEncodingPages(columnMetaData)) {
                Statistics<?> columnStatistics = columnMetaData.getStatistics();
                boolean nullAllowed = columnStatistics == null || columnStatistics.getNumNulls() != 0;
                //  Early abort, predicate already filters block so no more dictionaries need be read
                if (!parquetPredicate.matches(new DictionaryDescriptor(
                        descriptor,
                        nullAllowed,
                        readDictionaryPage(dataSource, columnMetaData, columnIndexStore, decryptionContext)))) {
                    return false;
                }
            }
        }
        return true;
    }

    private static Optional<DictionaryPage> readDictionaryPage(
            ParquetDataSource dataSource,
            ColumnChunkMetadata columnMetaData,
            Optional<ColumnIndexStore> columnIndexStore,
            Optional<FileDecryptionContext> decryptionContext)
            throws IOException
    {
        int dictionaryPageSize;
        if (columnMetaData.getDictionaryPageOffset() == 0 || columnMetaData.getFirstDataPageOffset() <= columnMetaData.getDictionaryPageOffset()) {
            /*
             * See org.apache.parquet.hadoop.Offsets for reference.
             * The offsets might not contain the proper values in the below cases:
             * - The dictionaryPageOffset might not be set; in this case 0 is returned
             *   (0 cannot be a valid offset because of the MAGIC bytes)
             * - The firstDataPageOffset might point to the dictionary page
             *
             * Such parquet files may have been produced by parquet-mr writers before PARQUET-1977.
             * We find the dictionary page size from OffsetIndex if that exists,
             * otherwise fallback to reading the full column chunk.
             */
            dictionaryPageSize = columnIndexStore.flatMap(index -> getDictionaryPageSize(index, columnMetaData))
                    .orElseGet(() -> toIntExact(columnMetaData.getTotalSize()));
        }
        else {
            dictionaryPageSize = toIntExact(columnMetaData.getFirstDataPageOffset() - columnMetaData.getDictionaryPageOffset());
        }
        // Get the dictionary page header and the dictionary in single read
        Slice buffer = dataSource.readFully(columnMetaData.getStartingPos(), dictionaryPageSize);
        return readPageHeaderWithData(buffer.getInput(), columnMetaData, decryptionContext)
                .map(data -> decodeDictionaryPage(dataSource.getId(), data, columnMetaData, decryptionContext));
    }

    private static Optional<Integer> getDictionaryPageSize(ColumnIndexStore columnIndexStore, ColumnChunkMetadata columnMetaData)
    {
        OffsetIndex offsetIndex = columnIndexStore.getOffsetIndex(columnMetaData.getPath());
        if (offsetIndex == null) {
            return Optional.empty();
        }
        long rowGroupOffset = columnMetaData.getStartingPos();
        long firstPageOffset = offsetIndex.getOffset(0);
        if (rowGroupOffset < firstPageOffset) {
            return Optional.of(toIntExact(firstPageOffset - rowGroupOffset));
        }
        return Optional.empty();
    }

    private static Optional<PageHeaderWithData> readPageHeaderWithData(SliceInput inputStream, ColumnChunkMetadata columnMetaData, Optional<FileDecryptionContext> decryptionContext)
    {
        Optional<ColumnDecryptionContext> columnContext = decryptionContext.flatMap(context -> context.getColumnDecryptionContext(columnMetaData.getPath()));
        BlockCipher.Decryptor decryptor = null;
        byte[] headerAad = null;
        if (columnContext.isPresent()) {
            decryptor = columnContext.map(ColumnDecryptionContext::metadataDecryptor).orElse(null);
            byte[] fileAad = decryptionContext.get().getFileAad();
            headerAad = AesCipherUtils.createModuleAAD(fileAad, ModuleType.DictionaryPageHeader, columnMetaData.getRowGroupOrdinal(), columnMetaData.getColumnOrdinal(), -1);
        }

        final PageHeader pageHeader;
        try {
            pageHeader = readPageHeader(inputStream, decryptor, headerAad);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }

        if (pageHeader.type != PageType.DICTIONARY_PAGE) {
            return Optional.empty();
        }
        DictionaryPageHeader dictionaryHeader = pageHeader.getDictionary_page_header();
        if (dictionaryHeader.getNum_values() > MAX_DICTIONARY_SIZE) {
            return Optional.empty();
        }
        return Optional.of(new PageHeaderWithData(
                pageHeader,
                inputStream.readSlice(pageHeader.getCompressed_page_size())));
    }

    private static DictionaryPage decodeDictionaryPage(ParquetDataSourceId dataSourceId, PageHeaderWithData pageHeaderWithData, ColumnChunkMetadata chunkMetaData, Optional<FileDecryptionContext> decryptionContext)
    {
        PageHeader pageHeader = pageHeaderWithData.pageHeader();
        DictionaryPageHeader dicHeader = pageHeader.getDictionary_page_header();
        ParquetEncoding encoding = getParquetEncoding(Encoding.valueOf(dicHeader.getEncoding().name()));
        int dictionarySize = dicHeader.getNum_values();

        Slice compressedData = pageHeaderWithData.compressedData();
        Slice maybeDecrypted = compressedData;
        Optional<ColumnDecryptionContext> columnContext = decryptionContext.flatMap(context -> context.getColumnDecryptionContext(chunkMetaData.getPath()));
        if (columnContext.isPresent()) {
            byte[] aad = AesCipherUtils.createModuleAAD(
                    columnContext.get().fileAad(),
                    ModuleType.DictionaryPage,
                    chunkMetaData.getRowGroupOrdinal(),
                    chunkMetaData.getColumnOrdinal(),
                    -1);
            byte[] plain = columnContext.get().dataDecryptor().decrypt(compressedData.getBytes(), aad);
            maybeDecrypted = Slices.wrappedBuffer(plain);
        }
        try {
            return new DictionaryPage(decompress(dataSourceId, chunkMetaData.getCodec().getParquetCompressionCodec(), maybeDecrypted, pageHeader.getUncompressed_page_size()), dictionarySize, encoding);
        }
        catch (IOException e) {
            throw new ParquetDecodingException("Could not decode the dictionary for " + chunkMetaData.getPath(), e);
        }
    }

    private record PageHeaderWithData(PageHeader pageHeader, Slice compressedData)
    {
        private PageHeaderWithData(PageHeader pageHeader, Slice compressedData)
        {
            this.pageHeader = requireNonNull(pageHeader, "pageHeader is null");
            this.compressedData = requireNonNull(compressedData, "compressedData is null");
        }
    }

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
