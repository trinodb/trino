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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.Slices;
import io.trino.parquet.BloomFilterStore;
import io.trino.parquet.DictionaryPage;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetEncoding;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.crypto.AesCipherUtils;
import io.trino.parquet.crypto.ColumnDecryptionContext;
import io.trino.parquet.crypto.FileDecryptionContext;
import io.trino.parquet.crypto.ModuleType;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.metadata.PrunedBlockMetadata;
import io.trino.parquet.reader.RowGroupInfo;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.statistics.Statistics;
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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.parquet.BloomFilterStore.getBloomFilterStore;
import static io.trino.parquet.ParquetCompressionUtils.decompress;
import static io.trino.parquet.ParquetReaderUtils.isOnlyDictionaryEncodingPages;
import static io.trino.parquet.ParquetTypeUtils.getParquetEncoding;
import static io.trino.parquet.metadata.PrunedBlockMetadata.createPrunedColumnsMetadata;
import static io.trino.parquet.reader.TrinoColumnIndexStore.getColumnIndexStores;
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
        ImmutableList.Builder<ColumnDescriptor> columnReferences = ImmutableList.builder();
        for (String[] paths : requestedSchema.getPaths()) {
            ColumnDescriptor descriptor = descriptorsByPath.get(Arrays.asList(paths));
            if (descriptor != null) {
                columnReferences.add(descriptor);
            }
        }
        return new TupleDomainParquetPredicate(parquetTupleDomain, columnReferences.build(), timeZone);
    }

    private static boolean predicateMatches(
            TupleDomainParquetPredicate indexPredicate,
            List<ColumnDescriptor> candidateColumns,
            Map<ColumnDescriptor, Long> columnValueCounts,
            PrunedBlockMetadata columnsMetadata,
            ParquetDataSource dataSource,
            Map<List<String>, ColumnDescriptor> descriptorsByPath,
            Optional<ColumnIndexStore> columnIndexStore,
            Optional<BloomFilterStore> bloomFilterStore,
            int domainCompactionThreshold,
            Optional<FileDecryptionContext> decryptionContext)
            throws IOException
    {
        // Page stats is finer grained but relatively more expensive, so we do the filtering after above block filtering.
        if (columnIndexStore.isPresent() && !indexPredicate.matches(columnValueCounts, columnIndexStore.get(), dataSource.getId())) {
            return false;
        }

        if (bloomFilterStore.isPresent() && !indexPredicate.matches(bloomFilterStore.get(), domainCompactionThreshold)) {
            return false;
        }

        return dictionaryPredicatesMatch(
                indexPredicate,
                columnsMetadata,
                dataSource,
                descriptorsByPath,
                ImmutableSet.copyOf(candidateColumns),
                columnIndexStore,
                decryptionContext);
    }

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
            ParquetReaderOptions options)
            throws IOException
    {
        Set<ColumnPath> columnsRead = descriptorsByPath.values().stream()
                .map(column -> ColumnPath.get(column.getPath()))
                .collect(toImmutableSet());
        Set<ColumnPath> columnsFiltered = parquetTupleDomains.stream()
                .flatMap(domain -> domain.getDomains().stream())
                .flatMap(domains -> domains.keySet().stream())
                .map(column -> ColumnPath.get(column.getPath()))
                .collect(toImmutableSet());

        List<EvaluatedBlock> evaluatedBlocks = new ArrayList<>();
        List<BlockMetadata> blocksNeedingIndex = new ArrayList<>();
        for (BlockMetadata block : parquetMetadata.getBlocks(splitStart, splitLength)) {
            PrunedBlockMetadata columnsMetadata = createPrunedColumnsMetadata(block, dataSource.getId(), descriptorsByPath);
            if (columnsMetadata.getRowCount() == 0) {
                continue;
            }
            Map<ColumnDescriptor, Statistics<?>> columnStatistics = getStatistics(columnsMetadata, descriptorsByPath);
            Map<ColumnDescriptor, Long> columnValueCounts = getColumnValueCounts(columnsMetadata, descriptorsByPath);

            boolean fullyMatched = false;
            List<CandidateDisjunct> candidateDisjuncts = new ArrayList<>();
            for (int i = 0; i < parquetTupleDomains.size(); i++) {
                Optional<List<ColumnDescriptor>> candidateColumns = parquetPredicates.get(i).getIndexLookupCandidates(columnValueCounts, columnStatistics, dataSource.getId());
                if (candidateColumns.isEmpty()) {
                    continue;
                }
                if (candidateColumns.get().isEmpty()) {
                    // The page index cannot exclude any page when the row group statistics already prove that every row matches,
                    // so the reader is not given the index and does not fetch it
                    fullyMatched = true;
                    break;
                }
                candidateDisjuncts.add(new CandidateDisjunct(parquetTupleDomains.get(i), candidateColumns.get()));
            }
            if (fullyMatched) {
                evaluatedBlocks.add(new EvaluatedBlock(block, columnsMetadata, columnValueCounts, ImmutableList.of(), -1));
            }
            else if (!candidateDisjuncts.isEmpty()) {
                int indexSlot = blocksNeedingIndex.size();
                blocksNeedingIndex.add(block);
                evaluatedBlocks.add(new EvaluatedBlock(block, columnsMetadata, columnValueCounts, candidateDisjuncts, indexSlot));
            }
        }

        // Batch any uncached page-index reads across all candidate row groups in the split into a single planRead.
        List<Optional<ColumnIndexStore>> columnIndexStores = options.isUseColumnIndex()
                ? getColumnIndexStores(
                dataSource,
                blocksNeedingIndex,
                columnsRead,
                columnsFiltered,
                parquetMetadata.getDecryptionContext(),
                parquetMetadata.getPrefetchedPageIndexes())
                : Collections.nCopies(blocksNeedingIndex.size(), Optional.empty());

        ImmutableList.Builder<RowGroupInfo> rowGroupInfoBuilder = ImmutableList.builder();
        for (EvaluatedBlock evaluated : evaluatedBlocks) {
            if (evaluated.indexSlot() < 0) {
                rowGroupInfoBuilder.add(new RowGroupInfo(
                        evaluated.columnsMetadata(),
                        evaluated.block().fileRowCountOffset(),
                        Optional.empty(),
                        parquetMetadata.getPrefetchedPageIndexes()));
                continue;
            }
            Optional<ColumnIndexStore> columnIndex = columnIndexStores.get(evaluated.indexSlot());
            for (CandidateDisjunct disjunct : evaluated.candidateDisjuncts()) {
                // Perform column index, bloom filter checks and dictionary lookups only for the subset of columns where it can be useful.
                // This prevents unnecessary filesystem reads and decoding work when the predicate on a column comes from
                // file-level min/max stats or more generally when the predicate selects a range equal to or wider than row-group min/max.
                TupleDomainParquetPredicate indexPredicate = new TupleDomainParquetPredicate(disjunct.tupleDomain(), disjunct.candidateColumns(), timeZone);
                Optional<BloomFilterStore> bloomFilterStore = getBloomFilterStore(dataSource, evaluated.block(), disjunct.tupleDomain(), options, parquetMetadata.getDecryptionContext());
                if (predicateMatches(
                        indexPredicate,
                        disjunct.candidateColumns(),
                        evaluated.columnValueCounts(),
                        evaluated.columnsMetadata(),
                        dataSource,
                        descriptorsByPath,
                        columnIndex,
                        bloomFilterStore,
                        domainCompactionThreshold,
                        parquetMetadata.getDecryptionContext())) {
                    rowGroupInfoBuilder.add(new RowGroupInfo(
                            evaluated.columnsMetadata(),
                            evaluated.block().fileRowCountOffset(),
                            columnIndex,
                            parquetMetadata.getPrefetchedPageIndexes()));
                    break;
                }
            }
        }
        return rowGroupInfoBuilder.build();
    }

    private static Map<ColumnDescriptor, Statistics<?>> getStatistics(PrunedBlockMetadata columnsMetadata, Map<List<String>, ColumnDescriptor> descriptorsByPath)
            throws ParquetCorruptionException
    {
        ImmutableMap.Builder<ColumnDescriptor, Statistics<?>> statistics = ImmutableMap.builderWithExpectedSize(descriptorsByPath.size());
        for (ColumnDescriptor descriptor : descriptorsByPath.values()) {
            ColumnChunkMetadata columnMetaData = columnsMetadata.getColumnChunkMetaData(descriptor);
            Statistics<?> columnStatistics = columnMetaData.getStatistics();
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
            ColumnChunkMetadata columnMetaData = columnsMetadata.getColumnChunkMetaData(descriptor);
            columnValueCounts.put(descriptor, columnMetaData.getValueCount());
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

    private record CandidateDisjunct(TupleDomain<ColumnDescriptor> tupleDomain, List<ColumnDescriptor> candidateColumns) {}

    private record EvaluatedBlock(
            BlockMetadata block,
            PrunedBlockMetadata columnsMetadata,
            Map<ColumnDescriptor, Long> columnValueCounts,
            List<CandidateDisjunct> candidateDisjuncts,
            int indexSlot) {}

    private record PageHeaderWithData(PageHeader pageHeader, Slice compressedData)
    {
        private PageHeaderWithData(PageHeader pageHeader, Slice compressedData)
        {
            this.pageHeader = requireNonNull(pageHeader, "pageHeader is null");
            this.compressedData = requireNonNull(compressedData, "compressedData is null");
        }
    }
}
