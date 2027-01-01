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

import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import io.airlift.slice.Slice;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.orc.checkpoint.InvalidCheckpointException;
import io.trino.orc.checkpoint.StreamCheckpoint;
import io.trino.orc.metadata.ColumnEncoding;
import io.trino.orc.metadata.ColumnEncoding.ColumnEncodingKind;
import io.trino.orc.metadata.ColumnMetadata;
import io.trino.orc.metadata.MetadataReader;
import io.trino.orc.metadata.OrcColumnId;
import io.trino.orc.metadata.OrcType;
import io.trino.orc.metadata.OrcType.OrcTypeKind;
import io.trino.orc.metadata.PostScript.HiveWriterVersion;
import io.trino.orc.metadata.RowGroupIndex;
import io.trino.orc.metadata.Stream;
import io.trino.orc.metadata.StripeFooter;
import io.trino.orc.metadata.StripeInformation;
import io.trino.orc.metadata.statistics.BloomFilter;
import io.trino.orc.metadata.statistics.ColumnStatistics;
import io.trino.orc.stream.InputStreamSource;
import io.trino.orc.stream.InputStreamSources;
import io.trino.orc.stream.OrcChunkLoader;
import io.trino.orc.stream.OrcDataReader;
import io.trino.orc.stream.OrcInputStream;
import io.trino.orc.stream.ValueInputStream;
import io.trino.orc.stream.ValueInputStreamSource;
import io.trino.orc.stream.ValueStreams;

import java.io.IOException;
import java.io.InputStream;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.orc.checkpoint.Checkpoints.getDictionaryStreamCheckpoint;
import static io.trino.orc.checkpoint.Checkpoints.getStreamCheckpoints;
import static io.trino.orc.metadata.ColumnEncoding.ColumnEncodingKind.DICTIONARY;
import static io.trino.orc.metadata.ColumnEncoding.ColumnEncodingKind.DICTIONARY_V2;
import static io.trino.orc.metadata.Stream.StreamKind.BLOOM_FILTER;
import static io.trino.orc.metadata.Stream.StreamKind.BLOOM_FILTER_UTF8;
import static io.trino.orc.metadata.Stream.StreamKind.DICTIONARY_COUNT;
import static io.trino.orc.metadata.Stream.StreamKind.DICTIONARY_DATA;
import static io.trino.orc.metadata.Stream.StreamKind.LENGTH;
import static io.trino.orc.metadata.Stream.StreamKind.ROW_INDEX;
import static io.trino.orc.stream.CheckpointInputStreamSource.createCheckpointStreamSource;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public class StripeReader
{
    private final OrcDataSource orcDataSource;
    private final ZoneId legacyFileTimeZone;
    private final Optional<OrcDecompressor> decompressor;
    private final ColumnMetadata<OrcType> types;
    private final HiveWriterVersion hiveWriterVersion;
    private final Set<OrcColumnId> includedOrcColumnIds;
    private final OptionalInt rowsInRowGroup;
    private final OrcPredicate predicate;
    private final boolean canPruneRowGroups;
    private final Set<OrcColumnId> predicateColumnIds;
    private final Set<OrcColumnId> bloomFilterColumnIds;
    private final MetadataReader metadataReader;
    private final Optional<OrcWriteValidation> writeValidation;

    public StripeReader(
            OrcDataSource orcDataSource,
            ZoneId legacyFileTimeZone,
            Optional<OrcDecompressor> decompressor,
            ColumnMetadata<OrcType> types,
            Set<OrcColumn> readColumns,
            OptionalInt rowsInRowGroup,
            OrcPredicate predicate,
            HiveWriterVersion hiveWriterVersion,
            MetadataReader metadataReader,
            Optional<OrcWriteValidation> writeValidation)
    {
        this.orcDataSource = requireNonNull(orcDataSource, "orcDataSource is null");
        this.legacyFileTimeZone = requireNonNull(legacyFileTimeZone, "legacyFileTimeZone is null");
        this.decompressor = requireNonNull(decompressor, "decompressor is null");
        this.types = requireNonNull(types, "types is null");
        this.includedOrcColumnIds = getIncludeColumns(requireNonNull(readColumns, "readColumns is null"));
        this.rowsInRowGroup = rowsInRowGroup;
        this.predicate = requireNonNull(predicate, "predicate is null");
        this.hiveWriterVersion = requireNonNull(hiveWriterVersion, "hiveWriterVersion is null");
        this.metadataReader = requireNonNull(metadataReader, "metadataReader is null");
        this.writeValidation = requireNonNull(writeValidation, "writeValidation is null");

        Set<OrcColumnId> predicateColumnIds;
        Set<OrcColumnId> bloomFilterColumnIds;
        if (predicate == OrcPredicate.TRUE) {
            this.canPruneRowGroups = false;
            predicateColumnIds = ImmutableSet.of();
            bloomFilterColumnIds = ImmutableSet.of();
        }
        else if (predicate instanceof TupleDomainOrcPredicate tupleDomainPredicate) {
            predicateColumnIds = tupleDomainPredicate.getPredicateColumns();
            this.canPruneRowGroups = !predicateColumnIds.isEmpty();
            bloomFilterColumnIds = tupleDomainPredicate.getBloomFilterColumns();
        }
        else {
            this.canPruneRowGroups = true;
            predicateColumnIds = includedOrcColumnIds;
            bloomFilterColumnIds = includedOrcColumnIds;
        }
        this.predicateColumnIds = writeValidation.isPresent() ? includedOrcColumnIds : predicateColumnIds;
        this.bloomFilterColumnIds = writeValidation.isPresent() ? includedOrcColumnIds : bloomFilterColumnIds;
    }

    public Stripe readStripe(StripeInformation stripe, AggregatedMemoryContext memoryUsage)
            throws IOException
    {
        try {
            return readStripeInternal(stripe, memoryUsage);
        }
        catch (Throwable t) {
            memoryUsage.close();
            throw t;
        }
    }

    private Stripe readStripeInternal(StripeInformation stripe, AggregatedMemoryContext memoryUsage)
            throws IOException
    {
        // read the stripe footer
        StripeFooter stripeFooter = readStripeFooter(stripe, memoryUsage);
        ColumnMetadata<ColumnEncoding> columnEncodings = stripeFooter.getColumnEncodings();
        if (writeValidation.isPresent()) {
            writeValidation.get().validateTimeZone(orcDataSource.getId(), stripeFooter.getTimeZone());
        }

        // get streams for selected columns
        Map<StreamId, Stream> streams = new HashMap<>();
        for (Stream stream : stripeFooter.getStreams()) {
            if (includedOrcColumnIds.contains(stream.getColumnId()) && shouldReadStream(stream)) {
                streams.put(new StreamId(stream), stream);
            }
        }

        Map<StreamId, DiskRange> ranges = Maps.filterKeys(getDiskRanges(stripeFooter.getStreams()), Predicates.in(streams.keySet()));
        boolean multiRowGroup = rowsInRowGroup.isPresent() && stripe.getNumberOfRows() > rowsInRowGroup.orElseThrow();
        // Write validation must report inconsistent indexes instead of falling back to sequential reads.
        if (multiRowGroup && (writeValidation.isPresent() || hasCompleteRowIndexes(streams, columnEncodings))) {
            int groupsInStripe = ceil(stripe.getNumberOfRows(), rowsInRowGroup.orElseThrow());
            // TODO Consider a single read for small deferred ranges when the extra request costs more than the bytes saved.
            if (canPruneRowGroups) {
                return readFilteredStripe(stripe, stripeFooter, streams, ranges, groupsInStripe, memoryUsage);
            }

            Map<StreamId, OrcChunkLoader> loaders = readDiskRanges(stripe.getOffset(), ranges, memoryUsage);
            ColumnIndexes indexes = readColumnIndexes(loaders, true, groupsInStripe);
            if (writeValidation.isPresent()) {
                writeValidation.get().validateRowGroupStatistics(orcDataSource.getId(), stripe.getOffset(), indexes.columns());
            }
            Set<Integer> selected = indexes.valid() ? selectAllRowGroups(groupsInStripe) : ImmutableSet.of();
            return createStripe(stripe, stripeFooter, streams, loaders, indexes.columns(), selected);
        }

        // Sequential reads only need the row indexes to estimate the average row size.
        Map<StreamId, DiskRange> sequentialRanges = Maps.filterKeys(ranges, id -> id.getStreamKind() == ROW_INDEX || !isIndexStream(streams.get(id)));
        Map<StreamId, OrcChunkLoader> loaders = readDiskRanges(stripe.getOffset(), sequentialRanges, memoryUsage);
        Map<StreamId, List<RowGroupIndex>> columnIndexes = readColumnIndexes(loaders, false, 1).columns();
        if (!multiRowGroup) {
            for (Entry<StreamId, List<RowGroupIndex>> entry : columnIndexes.entrySet()) {
                checkState(entry.getValue().size() == 1, "Expected a single row group for %s, found %s", entry.getKey(), entry.getValue().size());
            }
        }
        return createStripe(stripe, stripeFooter, streams, loaders, columnIndexes, ImmutableSet.of());
    }

    private Stripe readFilteredStripe(
            StripeInformation stripe,
            StripeFooter stripeFooter,
            Map<StreamId, Stream> streams,
            Map<StreamId, DiskRange> ranges,
            int groupsInStripe,
            AggregatedMemoryContext memoryUsage)
            throws IOException
    {
        // Read predicate indexes first so fully pruned stripes request no data streams.
        ImmutableMap.Builder<StreamId, DiskRange> predicateIndexRanges = ImmutableMap.builder();
        ImmutableMap.Builder<StreamId, DiskRange> remainingRanges = ImmutableMap.builder();
        for (Entry<StreamId, DiskRange> entry : ranges.entrySet()) {
            StreamId id = entry.getKey();
            if (isIndexStream(streams.get(id)) && predicateColumnIds.contains(id.getColumnId())) {
                predicateIndexRanges.put(entry);
            }
            else {
                remainingRanges.put(entry);
            }
        }

        ColumnIndexes predicateIndexes = readPredicateIndexes(stripe.getOffset(), predicateIndexRanges.buildOrThrow(), groupsInStripe, memoryUsage);
        if (writeValidation.isPresent()) {
            writeValidation.get().validateRowGroupStatistics(orcDataSource.getId(), stripe.getOffset(), predicateIndexes.columns());
        }
        Set<Integer> selected = ImmutableSet.of();
        if (predicateIndexes.valid()) {
            if (predicateIndexes.columns().isEmpty() && predicate instanceof TupleDomainOrcPredicate) {
                selected = selectAllRowGroups(groupsInStripe);
            }
            else {
                selected = selectRowGroups(stripe, predicateIndexes.columns());
            }
            if (selected.isEmpty()) {
                memoryUsage.close();
                return null;
            }
        }

        Map<StreamId, OrcChunkLoader> remainingStreamLoaders = readDiskRanges(stripe.getOffset(), remainingRanges.buildOrThrow(), memoryUsage);
        ColumnIndexes remainingIndexes = readColumnIndexes(remainingStreamLoaders, false, groupsInStripe);
        return createStripe(stripe, stripeFooter, streams, remainingStreamLoaders, predicateIndexes.merge(remainingIndexes), remainingIndexes.valid() ? selected : ImmutableSet.of());
    }

    private ColumnIndexes readPredicateIndexes(long offset, Map<StreamId, DiskRange> ranges, int groupsInStripe, AggregatedMemoryContext memoryUsage)
            throws IOException
    {
        if (ranges.isEmpty()) {
            return new ColumnIndexes(ImmutableMap.of(), true);
        }
        AggregatedMemoryContext indexMemoryUsage = memoryUsage.newAggregatedMemoryContext();
        try {
            return readColumnIndexes(readDiskRanges(offset, ranges, indexMemoryUsage), true, groupsInStripe);
        }
        finally {
            indexMemoryUsage.close();
        }
    }

    private Stripe createStripe(
            StripeInformation stripe,
            StripeFooter stripeFooter,
            Map<StreamId, Stream> streams,
            Map<StreamId, OrcChunkLoader> loaders,
            Map<StreamId, List<RowGroupIndex>> columnIndexes,
            Set<Integer> selectedRowGroups)
    {
        ColumnMetadata<ColumnEncoding> columnEncodings = stripeFooter.getColumnEncodings();
        Map<StreamId, ValueInputStream<?>> valueStreams = createValueStreams(streams, loaders, columnEncodings);
        InputStreamSources dictionaryStreamSources = createDictionaryStreamSources(streams, valueStreams, columnEncodings);

        if (!selectedRowGroups.isEmpty()) {
            try {
                List<RowGroup> rowGroups = createRowGroups(stripe.getNumberOfRows(), streams, valueStreams, columnIndexes, selectedRowGroups, columnEncodings);
                return new Stripe(stripe.getNumberOfRows(), stripeFooter.getTimeZone(), columnEncodings, rowGroups, dictionaryStreamSources);
            }
            catch (InvalidCheckpointException _) {
                // Corrupt row index checkpoint positions. Read sequentially using the same streams.
            }
        }
        return createSingleRowGroupStripe(stripe.getNumberOfRows(), stripeFooter.getTimeZone(), columnEncodings, valueStreams, dictionaryStreamSources, columnIndexes);
    }

    private static boolean hasCompleteRowIndexes(Map<StreamId, Stream> streams, ColumnMetadata<ColumnEncoding> columnEncodings)
    {
        for (Stream stream : streams.values()) {
            if (stream.getStreamKind() == ROW_INDEX && stream.getLength() == 0) {
                return false;
            }
            if (isIndexStream(stream) || stream.getLength() == 0) {
                continue;
            }
            ColumnEncodingKind columnEncoding = columnEncodings.get(stream.getColumnId()).getColumnEncodingKind();
            // Dictionary checkpoints are stripe-wide.
            if (isDictionary(stream, columnEncoding)) {
                continue;
            }
            if (!streams.containsKey(new StreamId(stream.getColumnId(), ROW_INDEX))) {
                return false;
            }
        }
        return true;
    }

    private static Set<Integer> selectAllRowGroups(int groupsInStripe)
    {
        ImmutableSet.Builder<Integer> selectedRowGroups = ImmutableSet.builderWithExpectedSize(groupsInStripe);
        for (int rowGroup = 0; rowGroup < groupsInStripe; ++rowGroup) {
            selectedRowGroups.add(rowGroup);
        }
        return selectedRowGroups.build();
    }

    private static Stripe createSingleRowGroupStripe(
            long rowsInStripe,
            ZoneId fileTimeZone,
            ColumnMetadata<ColumnEncoding> columnEncodings,
            Map<StreamId, ValueInputStream<?>> valueStreams,
            InputStreamSources dictionaryStreamSources,
            Map<StreamId, List<RowGroupIndex>> columnIndexes)
    {
        ImmutableMap.Builder<StreamId, InputStreamSource<?>> builder = ImmutableMap.builder();
        for (Entry<StreamId, ValueInputStream<?>> entry : valueStreams.entrySet()) {
            builder.put(entry.getKey(), new ValueInputStreamSource<>(entry.getValue()));
        }
        RowGroup rowGroup = new RowGroup(0, 0, rowsInStripe, computeMinAverageRowBytes(columnIndexes), new InputStreamSources(builder.buildOrThrow()));
        return new Stripe(rowsInStripe, fileTimeZone, columnEncodings, ImmutableList.of(rowGroup), dictionaryStreamSources);
    }

    private static long computeMinAverageRowBytes(Map<StreamId, List<RowGroupIndex>> columnIndexes)
    {
        long minAverageRowBytes = 0;
        for (List<RowGroupIndex> rowGroupIndexes : columnIndexes.values()) {
            long totalBytes = 0;
            long totalRows = 0;
            for (RowGroupIndex rowGroupIndex : rowGroupIndexes) {
                ColumnStatistics columnStatistics = rowGroupIndex.getColumnStatistics();
                if (columnStatistics.hasMinAverageValueSizeInBytes()) {
                    totalBytes += columnStatistics.getMinAverageValueSizeInBytes() * columnStatistics.getNumberOfValues();
                    totalRows += columnStatistics.getNumberOfValues();
                }
            }
            if (totalRows > 0) {
                minAverageRowBytes += totalBytes / totalRows;
            }
        }
        return minAverageRowBytes;
    }

    private boolean shouldReadStream(Stream stream)
    {
        OrcColumnId columnId = stream.getColumnId();
        return switch (stream.getStreamKind()) {
            case DICTIONARY_COUNT -> false;
            case BLOOM_FILTER -> bloomFilterColumnIds.contains(columnId) && switch (types.get(columnId).getOrcTypeKind()) {
                case STRING, VARCHAR, CHAR, TIMESTAMP, TIMESTAMP_INSTANT -> false;
                default -> true;
            };
            // CHAR requires padding that the Bloom filter reader does not support.
            case BLOOM_FILTER_UTF8 -> bloomFilterColumnIds.contains(columnId) && types.get(columnId).getOrcTypeKind() != OrcTypeKind.CHAR;
            case PRESENT, DATA, LENGTH, DICTIONARY_DATA, SECONDARY, ROW_INDEX -> true;
        };
    }

    private Map<StreamId, OrcChunkLoader> readDiskRanges(long stripeOffset, Map<StreamId, DiskRange> diskRanges, AggregatedMemoryContext memoryUsage)
            throws IOException
    {
        if (diskRanges.isEmpty()) {
            return ImmutableMap.of();
        }

        //
        // Note: this code does not use the stream APIs to avoid any extra object allocation
        //

        // transform ranges to have an absolute offset in file
        ImmutableMap.Builder<StreamId, DiskRange> diskRangesBuilder = ImmutableMap.builder();
        for (Entry<StreamId, DiskRange> entry : diskRanges.entrySet()) {
            DiskRange diskRange = entry.getValue();
            diskRangesBuilder.put(entry.getKey(), new DiskRange(stripeOffset + diskRange.offset(), diskRange.length()));
        }
        diskRanges = diskRangesBuilder.buildOrThrow();

        // read ranges
        Map<StreamId, OrcDataReader> streamsData = orcDataSource.readFully(diskRanges);

        // transform streams to OrcInputStream
        ImmutableMap.Builder<StreamId, OrcChunkLoader> dataBuilder = ImmutableMap.builder();
        for (Entry<StreamId, OrcDataReader> entry : streamsData.entrySet()) {
            dataBuilder.put(entry.getKey(), OrcChunkLoader.create(entry.getValue(), decompressor, memoryUsage));
        }
        return dataBuilder.buildOrThrow();
    }

    private Map<StreamId, ValueInputStream<?>> createValueStreams(Map<StreamId, Stream> streams, Map<StreamId, OrcChunkLoader> streamsData, ColumnMetadata<ColumnEncoding> columnEncodings)
    {
        ImmutableMap.Builder<StreamId, ValueInputStream<?>> valueStreams = ImmutableMap.builder();
        for (Entry<StreamId, Stream> entry : streams.entrySet()) {
            StreamId streamId = entry.getKey();
            Stream stream = entry.getValue();
            ColumnEncodingKind columnEncoding = columnEncodings.get(stream.getColumnId()).getColumnEncodingKind();

            // skip index and empty streams
            if (isIndexStream(stream) || stream.getLength() == 0) {
                continue;
            }

            OrcChunkLoader chunkLoader = streamsData.get(streamId);
            OrcTypeKind columnType = types.get(stream.getColumnId()).getOrcTypeKind();

            valueStreams.put(streamId, ValueStreams.createValueStreams(streamId, chunkLoader, columnType, columnEncoding));
        }
        return valueStreams.buildOrThrow();
    }

    private InputStreamSources createDictionaryStreamSources(Map<StreamId, Stream> streams, Map<StreamId, ValueInputStream<?>> valueStreams, ColumnMetadata<ColumnEncoding> columnEncodings)
    {
        ImmutableMap.Builder<StreamId, InputStreamSource<?>> dictionaryStreamBuilder = ImmutableMap.builder();
        for (Entry<StreamId, Stream> entry : streams.entrySet()) {
            StreamId streamId = entry.getKey();
            Stream stream = entry.getValue();
            OrcColumnId column = stream.getColumnId();

            // only process dictionary streams
            ColumnEncodingKind columnEncoding = columnEncodings.get(column).getColumnEncodingKind();
            if (!isDictionary(stream, columnEncoding)) {
                continue;
            }

            // skip streams without data
            ValueInputStream<?> valueStream = valueStreams.get(streamId);
            if (valueStream == null) {
                continue;
            }

            OrcTypeKind columnType = types.get(stream.getColumnId()).getOrcTypeKind();
            StreamCheckpoint streamCheckpoint = getDictionaryStreamCheckpoint(streamId, columnType, columnEncoding);

            InputStreamSource<?> streamSource = createCheckpointStreamSource(valueStream, streamCheckpoint);
            dictionaryStreamBuilder.put(streamId, streamSource);
        }
        return new InputStreamSources(dictionaryStreamBuilder.buildOrThrow());
    }

    private List<RowGroup> createRowGroups(
            long rowsInStripe,
            Map<StreamId, Stream> streams,
            Map<StreamId, ValueInputStream<?>> valueStreams,
            Map<StreamId, List<RowGroupIndex>> columnIndexes,
            Set<Integer> selectedRowGroups,
            ColumnMetadata<ColumnEncoding> encodings)
            throws InvalidCheckpointException
    {
        int rowsInRowGroup = this.rowsInRowGroup.orElseThrow(() -> new IllegalStateException("Cannot create row groups if row group info is missing"));
        ImmutableList.Builder<RowGroup> rowGroupBuilder = ImmutableList.builder();

        for (int rowGroupId : selectedRowGroups) {
            Map<StreamId, StreamCheckpoint> checkpoints = getStreamCheckpoints(includedOrcColumnIds, types, decompressor.isPresent(), rowGroupId, encodings, streams, columnIndexes);
            int rowOffset = rowGroupId * rowsInRowGroup;
            long rowsInGroup = Math.min(rowsInStripe - rowOffset, rowsInRowGroup);
            long minAverageRowBytes = 0;
            for (List<RowGroupIndex> rowGroupIndexes : columnIndexes.values()) {
                minAverageRowBytes += rowGroupIndexes.get(rowGroupId).getColumnStatistics().getMinAverageValueSizeInBytes();
            }
            rowGroupBuilder.add(createRowGroup(rowGroupId, rowOffset, rowsInGroup, minAverageRowBytes, valueStreams, checkpoints));
        }

        return rowGroupBuilder.build();
    }

    private static RowGroup createRowGroup(int groupId, int rowOffset, long rowCount, long minAverageRowBytes, Map<StreamId, ValueInputStream<?>> valueStreams, Map<StreamId, StreamCheckpoint> checkpoints)
    {
        ImmutableMap.Builder<StreamId, InputStreamSource<?>> builder = ImmutableMap.builder();
        for (Entry<StreamId, StreamCheckpoint> entry : checkpoints.entrySet()) {
            StreamId streamId = entry.getKey();
            StreamCheckpoint checkpoint = entry.getValue();

            // skip streams without data
            ValueInputStream<?> valueStream = valueStreams.get(streamId);
            if (valueStream == null) {
                continue;
            }

            builder.put(streamId, createCheckpointStreamSource(valueStream, checkpoint));
        }
        InputStreamSources rowGroupStreams = new InputStreamSources(builder.buildOrThrow());
        return new RowGroup(groupId, rowOffset, rowCount, minAverageRowBytes, rowGroupStreams);
    }

    private StripeFooter readStripeFooter(StripeInformation stripe, AggregatedMemoryContext memoryUsage)
            throws IOException
    {
        long offset = stripe.getOffset() + stripe.getIndexLength() + stripe.getDataLength();
        int tailLength = toIntExact(stripe.getFooterLength());

        // read the footer
        Slice tailBuffer = orcDataSource.readFully(offset, tailLength);
        try (InputStream inputStream = new OrcInputStream(OrcChunkLoader.create(orcDataSource.getId(), tailBuffer, decompressor, memoryUsage))) {
            return metadataReader.readStripeFooter(types, inputStream, legacyFileTimeZone);
        }
    }

    static boolean isIndexStream(Stream stream)
    {
        return stream.getStreamKind() == ROW_INDEX || stream.getStreamKind() == DICTIONARY_COUNT || stream.getStreamKind() == BLOOM_FILTER || stream.getStreamKind() == BLOOM_FILTER_UTF8;
    }

    private Map<OrcColumnId, List<BloomFilter>> readBloomFilterIndexes(Map<StreamId, OrcChunkLoader> streamsData)
            throws IOException
    {
        if (bloomFilterColumnIds.isEmpty()) {
            return ImmutableMap.of();
        }
        Map<OrcColumnId, List<BloomFilter>> bloomFilters = new HashMap<>();
        for (Entry<StreamId, OrcChunkLoader> entry : streamsData.entrySet()) {
            StreamId streamId = entry.getKey();
            if (streamId.getStreamKind() == BLOOM_FILTER_UTF8 || (streamId.getStreamKind() == BLOOM_FILTER && !bloomFilters.containsKey(streamId.getColumnId()))) {
                OrcInputStream inputStream = new OrcInputStream(entry.getValue());
                bloomFilters.put(streamId.getColumnId(), metadataReader.readBloomFilterIndexes(inputStream));
            }
        }
        return ImmutableMap.copyOf(bloomFilters);
    }

    private record ColumnIndexes(Map<StreamId, List<RowGroupIndex>> columns, boolean valid)
    {
        Map<StreamId, List<RowGroupIndex>> merge(ColumnIndexes other)
        {
            if (columns.isEmpty()) {
                return other.columns();
            }
            if (other.columns().isEmpty()) {
                return columns;
            }
            return ImmutableMap.<StreamId, List<RowGroupIndex>>builderWithExpectedSize(columns.size() + other.columns().size())
                    .putAll(columns)
                    .putAll(other.columns())
                    .buildOrThrow();
        }
    }

    private ColumnIndexes readColumnIndexes(Map<StreamId, OrcChunkLoader> streamsData, boolean readBloomFilters, int expectedRowGroups)
            throws IOException
    {
        boolean valid = true;
        Map<OrcColumnId, List<BloomFilter>> bloomFilterIndexes = readBloomFilters ? readBloomFilterIndexes(streamsData) : ImmutableMap.of();
        ImmutableMap.Builder<StreamId, List<RowGroupIndex>> columnIndexes = ImmutableMap.builder();
        for (Entry<StreamId, OrcChunkLoader> entry : streamsData.entrySet()) {
            StreamId streamId = entry.getKey();
            if (streamId.getStreamKind() == ROW_INDEX) {
                OrcInputStream inputStream = new OrcInputStream(entry.getValue());
                List<BloomFilter> bloomFilters = bloomFilterIndexes.get(streamId.getColumnId());
                List<RowGroupIndex> rowGroupIndexes = metadataReader.readRowIndexes(hiveWriterVersion, inputStream);
                if (rowGroupIndexes.size() != expectedRowGroups) {
                    valid = false;
                }
                else if (bloomFilters != null && bloomFilters.size() != rowGroupIndexes.size()) {
                    if (writeValidation.isPresent()) {
                        throw new OrcCorruptionException(
                                orcDataSource.getId(),
                                "Bloom filter count (%s) does not match row group index count (%s) for column %s",
                                bloomFilters.size(),
                                rowGroupIndexes.size(),
                                streamId.getColumnId());
                    }
                    valid = false;
                }
                else if (bloomFilters != null) {
                    ImmutableList.Builder<RowGroupIndex> newRowGroupIndexes = ImmutableList.builder();
                    for (int i = 0; i < rowGroupIndexes.size(); i++) {
                        RowGroupIndex rowGroupIndex = rowGroupIndexes.get(i);
                        ColumnStatistics columnStatistics = rowGroupIndex.getColumnStatistics()
                                .withBloomFilter(bloomFilters.get(i));
                        newRowGroupIndexes.add(new RowGroupIndex(rowGroupIndex.getPositions(), columnStatistics));
                    }
                    rowGroupIndexes = newRowGroupIndexes.build();
                }
                columnIndexes.put(streamId, rowGroupIndexes);
            }
        }
        return new ColumnIndexes(columnIndexes.buildOrThrow(), valid);
    }

    private Set<Integer> selectRowGroups(StripeInformation stripe, Map<StreamId, List<RowGroupIndex>> columnIndexes)
    {
        int rowsInRowGroup = this.rowsInRowGroup.orElseThrow(() -> new IllegalStateException("Cannot create row groups if row group info is missing"));

        long rowsInStripe = stripe.getNumberOfRows();
        int groupsInStripe = ceil(rowsInStripe, rowsInRowGroup);

        List<ColumnRowGroupIndexes> rowGroupIndexesByColumn = new ArrayList<>(columnIndexes.size());
        for (Entry<StreamId, List<RowGroupIndex>> entry : columnIndexes.entrySet()) {
            rowGroupIndexesByColumn.add(new ColumnRowGroupIndexes(entry.getKey().getColumnId().getId(), entry.getValue()));
        }

        ColumnStatistics[] rowGroupStatistics = new ColumnStatistics[types.size()];
        List<ColumnStatistics> rowGroupStatisticsList = Arrays.asList(rowGroupStatistics);
        ImmutableSet.Builder<Integer> selectedRowGroups = ImmutableSet.builder();
        long remainingRows = rowsInStripe;
        for (int rowGroup = 0; rowGroup < groupsInStripe; ++rowGroup) {
            long rows = Math.min(remainingRows, rowsInRowGroup);
            for (ColumnRowGroupIndexes entry : rowGroupIndexesByColumn) {
                rowGroupStatistics[entry.columnId()] = entry.rowGroupIndexes().get(rowGroup).getColumnStatistics();
            }
            if (predicate.matches(rows, new ColumnMetadata<>(rowGroupStatisticsList))) {
                selectedRowGroups.add(rowGroup);
            }
            remainingRows -= rows;
        }
        return selectedRowGroups.build();
    }

    private record ColumnRowGroupIndexes(int columnId, List<RowGroupIndex> rowGroupIndexes) {}

    private static boolean isDictionary(Stream stream, ColumnEncodingKind columnEncoding)
    {
        return stream.getStreamKind() == DICTIONARY_DATA || (stream.getStreamKind() == LENGTH && (columnEncoding == DICTIONARY || columnEncoding == DICTIONARY_V2));
    }

    private static Map<StreamId, DiskRange> getDiskRanges(List<Stream> streams)
    {
        ImmutableMap.Builder<StreamId, DiskRange> streamDiskRanges = ImmutableMap.builder();
        long stripeOffset = 0;
        for (Stream stream : streams) {
            int streamLength = stream.getLength();
            // ignore zero byte streams
            if (streamLength > 0) {
                streamDiskRanges.put(new StreamId(stream), new DiskRange(stripeOffset, streamLength));
            }
            stripeOffset += streamLength;
        }
        return streamDiskRanges.buildOrThrow();
    }

    private static Set<OrcColumnId> getIncludeColumns(Set<OrcColumn> includedColumns)
    {
        Set<OrcColumnId> result = new LinkedHashSet<>();
        includeColumnsRecursive(result, includedColumns);
        return result;
    }

    private static void includeColumnsRecursive(Set<OrcColumnId> result, Collection<OrcColumn> readColumns)
    {
        for (OrcColumn column : readColumns) {
            result.add(column.getColumnId());
            includeColumnsRecursive(result, column.getNestedColumns());
        }
    }

    /**
     * Ceiling of integer division
     */
    private static int ceil(long dividend, int divisor)
    {
        return toIntExact(ceilDiv(dividend, divisor));
    }
}
