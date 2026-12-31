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
package io.trino.execution.v2.join;

import io.trino.execution.v2.spill.SlabRunReader;
import io.trino.execution.v2.spill.SlabRunWriter;
import io.trino.operator.FixedSizeRecords;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Objects;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.execution.v2.join.JoinVariableWidthData.MAX_PACKED_CHUNKS;
import static io.trino.execution.v2.join.UnchainedJoinTable.MAX_CHUNK_SIZE;
import static io.trino.execution.v2.join.UnchainedJoinTable.NO_SORT_CHANNEL;
import static io.trino.execution.v2.join.UnchainedJoinTable.recordsBytes;
import static io.trino.execution.v2.join.UnchainedJoinTable.variableDataBytes;
import static java.lang.Math.addExact;
import static java.lang.Math.min;
import static java.lang.Math.multiplyExact;
import static java.util.Objects.requireNonNull;

/**
 * Join table segments in {@link SlabRunWriter} runs. A run holds one or more segments, each a header page, then the
 * fixed-record slabs, then the variable-width chunks. A staging segment holds a {@link UnchainedJoinTable.Builder}'s
 * rows in arrival order; a finalized one holds a table's records in slot order, reloaded through
 * {@link UnchainedJoinTable#fromRecords}. Match marks are not written.
 * <p>
 * The header carries the exact bytes a reload materializes, object arrays included, so the caller can reserve
 * {@link Header#allocatedBytes()} before anything is read. It also carries a fingerprint of the record layout, and
 * reading with a different format fails. High hash bits are not written; Pass 2 derives them from the keys.
 */
public final class JoinSlabRunCodec
{
    public static final int MAGIC = 0x3254_4A56;
    public static final int VERSION = 1;
    public static final int HEADER_INTS = 19;

    private static final int FLAG_WIDE_POINTER = 1;
    private static final int FLAG_DUPLICATES = 1 << 1;

    private JoinSlabRunCodec() {}

    public enum Kind
    {
        STAGING,
        FINALIZED,
    }

    /**
     * @param sortChannel the build channel that orders rows with equal keys, or {@link UnchainedJoinTable#NO_SORT_CHANNEL}
     * @param filterBytes for a staging segment, the variable-width bytes of the filter columns, from which finalizing bounds
     *         its filter pages; for a finalized one, the exact bytes of the filter pages a reload builds again. A reload of a
     *         finalized segment reserves {@link UnchainedJoinTable#fromRecordsAdditionalBytes(Header, boolean, boolean)}, which
     *         counts them, on top of {@link #allocatedBytes()}.
     */
    public record Header(
            Kind kind,
            boolean widePointer,
            boolean hasDuplicates,
            int fingerprint,
            int recordSize,
            int rowCount,
            int nullKeyRowCount,
            int indexCapacity,
            int sortChannel,
            int slabCount,
            int chunkCount,
            int openChunkOffset,
            long recordBytes,
            long chunkBytes,
            long filterBytes)
    {
        public Header
        {
            requireNonNull(kind, "kind is null");
            checkArgument(rowCount >= 0, "rowCount is negative");
            checkArgument(nullKeyRowCount >= 0 && nullKeyRowCount <= rowCount, "invalid nullKeyRowCount %s for %s rows", nullKeyRowCount, rowCount);
            checkArgument(slabCount >= 0, "slabCount is negative");
            checkArgument(chunkCount >= 0, "chunkCount is negative");
            checkArgument(openChunkOffset >= 0, "openChunkOffset is negative");
            checkArgument(recordBytes >= 0, "recordBytes is negative");
            checkArgument(chunkBytes >= 0, "chunkBytes is negative");
            checkArgument(filterBytes >= 0, "filterBytes is negative");
        }

        /**
         * Exact bytes of the arrays this segment is read into: the records and the variable-width data.
         */
        public long allocatedBytes()
        {
            return addExact(recordBytes, chunkBytes);
        }

        public int nonNullRowCount()
        {
            return rowCount - nullKeyRowCount;
        }

        private int[] toInts()
        {
            int flags = (widePointer ? FLAG_WIDE_POINTER : 0) | (hasDuplicates ? FLAG_DUPLICATES : 0);
            // a staging header counts the NULL-key rows, a finalized one the rows before its NULL-key region
            int keyRowCount = kind == Kind.STAGING ? nullKeyRowCount : nonNullRowCount();
            return new int[] {
                    MAGIC, VERSION, kind.ordinal(), flags, fingerprint, recordSize, rowCount, keyRowCount, indexCapacity,
                    sortChannel, slabCount, chunkCount, openChunkOffset,
                    (int) recordBytes, (int) (recordBytes >>> 32),
                    (int) chunkBytes, (int) (chunkBytes >>> 32),
                    (int) filterBytes, (int) (filterBytes >>> 32),
            };
        }

        // TODO: test headers and segments no writer produces: a bad magic, version or kind, a truncated run, wrong byte counts
        private static Header fromInts(int[] ints)
        {
            checkState(ints.length == HEADER_INTS, "Expected %s join segment header ints, got %s", HEADER_INTS, ints.length);
            checkState(ints[0] == MAGIC, "Not a join segment header: magic %s", Integer.toHexString(ints[0]));
            checkState(ints[1] == VERSION, "Unsupported join segment version %s", ints[1]);
            checkState(ints[2] >= 0 && ints[2] < Kind.values().length, "Unknown join segment kind %s", ints[2]);
            Kind kind = Kind.values()[ints[2]];
            int rowCount = ints[6];
            int nullKeyRowCount = kind == Kind.STAGING ? ints[7] : rowCount - ints[7];
            return new Header(
                    kind,
                    (ints[3] & FLAG_WIDE_POINTER) != 0,
                    (ints[3] & FLAG_DUPLICATES) != 0,
                    ints[4],
                    ints[5],
                    rowCount,
                    nullKeyRowCount,
                    ints[8],
                    ints[9],
                    ints[10],
                    ints[11],
                    ints[12],
                    toLong(ints[13], ints[14]),
                    toLong(ints[15], ints[16]),
                    toLong(ints[17], ints[18]));
        }

        private static long toLong(int low, int high)
        {
            return ((long) high << 32) | (low & 0xFFFF_FFFFL);
        }
    }

    /**
     * Hash of the record layout a segment was written with: sizes, column types and roles, overflow and pointer width.
     */
    public static int fingerprint(JoinRowFormat format)
    {
        return Objects.hash(
                format.recordSize(),
                format.headerSize(),
                format.overflow(),
                format.variableWidth(),
                format.widePointer(),
                format.bigintKey(),
                format.buildChannelCount(),
                format.storedColumnCount(),
                format.inlineColumnCount(),
                format.buildTypes().stream().map(Type::getTypeId).toList(),
                format.keyChannels(),
                format.filterChannels(),
                format.outputChannels());
    }

    /**
     * Writes rows a builder detached as one staging segment and returns its header. After a switch to wide pointers
     * the records are copied through one scratch slab. The rows stay the caller's, who releases them once the run is
     * sealed, since the writer may hold their arrays until then.
     */
    public static Header writeStaging(SlabRunWriter writer, UnchainedJoinTable.StagedRows staged)
    {
        checkArgument(staged.rowCount() > 0, "no staged rows to write");
        return writeStaging(writer, staged.segments());
    }

    /**
     * Writes a builder's staged records, which share one set of chunks, as one staging segment and returns its header.
     * A single record store goes into the run as it is, without a copy. After a switch to wide pointers, every record is
     * written wide through one scratch slab.
     */
    static Header writeStaging(SlabRunWriter writer, List<UnchainedJoinTable.Segment> staged)
    {
        JoinVariableWidthData variableData = staged.getFirst().variableData();
        int rowCount = 0;
        int nullKeyRowCount = 0;
        long filterVariableBytes = 0;
        for (UnchainedJoinTable.Segment segment : staged) {
            checkArgument(segment.variableData() == variableData, "staged segments do not share their chunks");
            rowCount = addExact(rowCount, segment.rowCount());
            nullKeyRowCount += segment.nullKeyRowCount();
            filterVariableBytes = addExact(filterVariableBytes, segment.filterVariableBytes());
        }
        // after a switch to wide pointers the last record store is the wide one
        JoinRowFormat format = staged.getLast().format();
        if (staged.size() == 1) {
            FixedSizeRecords records = staged.getFirst().records();
            Header header = header(Kind.STAGING, format, false, rowCount, nullKeyRowCount, 0, NO_SORT_CHANNEL, records.slabCount(), arrayBytes(records.slabs(), records.slabCount()), variableData, filterVariableBytes);
            writer.writeHeader(header.toInts());
            for (int slabIndex = 0; slabIndex < records.slabCount(); slabIndex++) {
                byte[] slab = records.slabs()[slabIndex];
                writer.appendSlab(slab, 0, records.usedBytes(slabIndex), slab.length);
            }
            writeChunks(writer, variableData);
            return header;
        }

        // Lay the rows out as slabs of wide records: every slab full size, or one slab of exactly the rows.
        int recordSize = format.recordSize();
        FixedSizeRecords layout = new FixedSizeRecords(recordSize, rowCount);
        int slabCount = (int) ((rowCount + (long) layout.mask()) >>> layout.shift());
        int slabLength = slabCount == 1 ? multiplyExact(rowCount, recordSize) : multiplyExact(layout.rowsPerSlab(), recordSize);
        long recordBytes = slabCount == 0 ? 0 : sizeOfObjectArray(slabCount) + slabCount * sizeOfByteArray(slabLength);

        Header header = header(Kind.STAGING, format, false, rowCount, nullKeyRowCount, 0, NO_SORT_CHANNEL, slabCount, recordBytes, variableData, filterVariableBytes);
        byte[] scratch = new byte[slabLength];
        writer.writeHeader(header.toInts());
        int segmentIndex = 0;
        int localRow = 0;
        for (int slabIndex = 0; slabIndex < slabCount; slabIndex++) {
            int slabRows = min(layout.rowsPerSlab(), rowCount - (slabIndex << layout.shift()));
            for (int row = 0; row < slabRows; row++) {
                while (localRow == staged.get(segmentIndex).rowCount()) {
                    segmentIndex++;
                    localRow = 0;
                }
                UnchainedJoinTable.Segment segment = staged.get(segmentIndex);
                FixedSizeRecords records = segment.records();
                format.copyRecord(segment.format(), records.slab(localRow), records.offset(localRow), scratch, row * recordSize, 0);
                localRow++;
            }
            writer.appendSlab(scratch, 0, slabRows * recordSize, slabLength);
        }
        writeChunks(writer, variableData);
        return header;
    }

    /**
     * Writes a finalized table's records and chunks as one finalized segment, without a copy.
     */
    public static void writeFinalized(SlabRunWriter writer, UnchainedJoinTable table)
    {
        table.checkNotReleased();
        FixedSizeRecords records = table.records();
        JoinVariableWidthData variableData = table.variableData();
        Header header = header(
                Kind.FINALIZED,
                table.format(),
                table.hasDuplicates(),
                table.rowCount(),
                table.rowCount() - table.nonNullRowCount(),
                table.indexCapacity(),
                table.sortChannel(),
                records.slabCount(),
                arrayBytes(records.slabs(), records.slabCount()),
                variableData,
                table.filterPagesRetainedSizeInBytes());
        writer.writeHeader(header.toInts());
        for (int slabIndex = 0; slabIndex < records.slabCount(); slabIndex++) {
            byte[] slab = records.slabs()[slabIndex];
            writer.appendSlab(slab, 0, records.usedBytes(slabIndex), slab.length);
        }
        writeChunks(writer, variableData);
    }

    /**
     * Reads the next segment header, or returns null at the end of the run or range.
     */
    @Nullable
    public static Header readHeader(SlabRunReader reader)
    {
        int[] ints = reader.readHeader();
        if (ints == null) {
            return null;
        }
        return Header.fromInts(ints);
    }

    /**
     * Reads the staging segment {@code header} describes, for {@link UnchainedJoinTable.Builder#build(List, JoinRowFormat, int, int, boolean)}.
     * It retains {@link Header#allocatedBytes()}.
     */
    public static UnchainedJoinTable.StagedRows readStaging(SlabRunReader reader, Header header, JoinRowFormat format)
    {
        checkArgument(header.kind() == Kind.STAGING, "Not a staging segment: %s", header.kind());
        JoinRowFormat segmentFormat = checkFormat(header, format);
        LoadedArrays arrays = readArrays(reader, header);
        return UnchainedJoinTable.StagedRows.reloaded(segmentFormat, arrays.records(), arrays.variableData(), header.nullKeyRowCount(), header.filterBytes());
    }

    /**
     * Reads the finalized segment {@code header} describes and rebuilds its table, with fresh {@link MatchedRows} when
     * {@code trackMatches}. The records and chunks it reads retain {@link Header#allocatedBytes()}.
     */
    public static UnchainedJoinTable readFinalized(SlabRunReader reader, Header header, JoinRowFormat format, int routeBits, boolean trackMatches)
    {
        return readFinalized(reader, header, format, routeBits, trackMatches, NO_SORT_CHANNEL, null);
    }

    public static UnchainedJoinTable readFinalized(
            SlabRunReader reader,
            Header header,
            JoinRowFormat format,
            int routeBits,
            boolean trackMatches,
            int sortChannel,
            @Nullable TypeOperators typeOperators)
    {
        checkArgument(header.kind() == Kind.FINALIZED, "Not a finalized segment: %s", header.kind());
        // the stored row order and duplicate links follow the sort channel, so a reload cannot change it
        checkArgument(header.sortChannel() == sortChannel, "Join segment is sorted on channel %s, not %s", header.sortChannel(), sortChannel);
        JoinRowFormat tableFormat = checkFormat(header, format);
        LoadedArrays arrays = readArrays(reader, header);
        try {
            return UnchainedJoinTable.fromRecords(tableFormat, arrays.records(), arrays.variableData(), header.indexCapacity(), routeBits, trackMatches, sortChannel, typeOperators);
        }
        catch (Throwable t) {
            arrays.records().release();
            arrays.variableData().release();
            throw t;
        }
    }

    private static JoinRowFormat checkFormat(Header header, JoinRowFormat format)
    {
        JoinRowFormat segmentFormat = format.withWidePointer(header.widePointer());
        checkArgument(
                fingerprint(segmentFormat) == header.fingerprint() && segmentFormat.recordSize() == header.recordSize(),
                "Join segment was written with a different row format: fingerprint %s, record size %s; expected fingerprint %s, record size %s",
                header.fingerprint(),
                header.recordSize(),
                fingerprint(segmentFormat),
                segmentFormat.recordSize());
        return segmentFormat;
    }

    private static Header header(
            Kind kind,
            JoinRowFormat format,
            boolean hasDuplicates,
            int rowCount,
            int nullKeyRowCount,
            int indexCapacity,
            int sortChannel,
            int slabCount,
            long recordBytes,
            JoinVariableWidthData variableData,
            long filterBytes)
    {
        int chunkCount = variableData.chunkCount();
        return new Header(
                kind,
                format.widePointer(),
                hasDuplicates,
                fingerprint(format),
                format.recordSize(),
                rowCount,
                nullKeyRowCount,
                indexCapacity,
                sortChannel,
                slabCount,
                chunkCount,
                chunkCount == 0 ? 0 : variableData.usedBytes(chunkCount - 1),
                recordBytes,
                arrayBytes(variableData.chunks(), chunkCount),
                filterBytes);
    }

    private record LoadedArrays(FixedSizeRecords records, JoinVariableWidthData variableData) {}

    private static LoadedArrays readArrays(SlabRunReader reader, Header header)
    {
        byte[][] slabs = readSlabs(reader, header.slabCount());
        byte[][] chunks = readSlabs(reader, header.chunkCount());
        FixedSizeRecords records = FixedSizeRecords.fromSlabs(header.recordSize(), slabs, header.rowCount());
        JoinVariableWidthData variableData = JoinVariableWidthData.fromChunks(chunks, header.openChunkOffset(), MAX_CHUNK_SIZE, MAX_PACKED_CHUNKS);
        checkState(
                recordsBytes(records) == header.recordBytes() && variableDataBytes(variableData) == header.chunkBytes(),
                "Join segment retains %s record and %s chunk bytes, header says %s and %s",
                recordsBytes(records),
                variableDataBytes(variableData),
                header.recordBytes(),
                header.chunkBytes());
        return new LoadedArrays(records, variableData);
    }

    private static byte[][] readSlabs(SlabRunReader reader, int count)
    {
        byte[][] slabs = new byte[count][];
        for (int i = 0; i < count; i++) {
            slabs[i] = reader.readSlab();
            checkState(slabs[i] != null, "Unexpected end of join segment after %s of %s arrays", i, count);
        }
        return slabs;
    }

    private static void writeChunks(SlabRunWriter writer, JoinVariableWidthData variableData)
    {
        for (int chunkIndex = 0; chunkIndex < variableData.chunkCount(); chunkIndex++) {
            byte[] chunk = variableData.chunks()[chunkIndex];
            writer.appendSlab(chunk, 0, variableData.usedBytes(chunkIndex), chunk.length);
        }
    }

    /**
     * Bytes the first {@code count} arrays retain once adopted, with an object array of exactly {@code count}.
     */
    private static long arrayBytes(byte[][] arrays, int count)
    {
        if (count == 0) {
            return 0;
        }
        long bytes = sizeOfObjectArray(count);
        for (int i = 0; i < count; i++) {
            bytes = addExact(bytes, sizeOfByteArray(arrays[i].length));
        }
        return bytes;
    }
}
