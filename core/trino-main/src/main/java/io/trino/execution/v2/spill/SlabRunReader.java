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
package io.trino.execution.v2.spill;

import com.google.common.annotations.VisibleForTesting;
import io.airlift.slice.Slice;
import io.trino.execution.v2.ExecutionContext;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariableWidthBlock;
import jakarta.annotation.Nullable;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.trino.execution.v2.spill.SlabRunWriter.HEADER_MARKER;
import static io.trino.execution.v2.spill.SlabRunWriter.TYPES;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.util.Objects.requireNonNull;

/// Reads slab headers and raw byte slabs written by [SlabRunWriter] over either
/// a full spill run or a byte range via [SpillStorage#openRunRange].
///
/// Full slabs (`usedLength == allocatedLength`) return the deserialized
/// [VariableWidthBlock] backing array directly without an extra copy or
/// per-page scratch allocation; partial slabs copy only the `usedLength` prefix
/// into a fresh `byte[allocatedLength]`.
public final class SlabRunReader
        implements UncheckedCloseable
{
    private final SpillRunReader reader;
    private int lastSlabUsedLength = -1;

    public static SlabRunReader open(SpillStorage storage, SpillRunHandle handle, long bufferBytes, ExecutionContext context)
    {
        return new SlabRunReader(requireNonNull(storage, "storage is null").openRun(handle, TYPES, bufferBytes, context));
    }

    public static SlabRunReader openRange(
            SpillStorage storage,
            SpillRunHandle handle,
            long offset,
            long length,
            long bufferBytes,
            ExecutionContext context)
    {
        return new SlabRunReader(requireNonNull(storage, "storage is null").openRunRange(handle, TYPES, offset, length, bufferBytes, context));
    }

    public SlabRunReader(SpillRunReader reader)
    {
        this.reader = requireNonNull(reader, "reader is null");
    }

    /// Read the next header page, or return `null` at the end of the run or range.
    @Nullable
    public int[] readHeader()
    {
        Page page = reader.nextPage();
        if (page == null) {
            return null;
        }
        validatePage(page);
        int marker = INTEGER.getInt(page.getBlock(0), 0);
        checkState(marker == HEADER_MARKER, "Expected slab header page, got slab with allocatedLength %s", marker);
        Block payloadBlock = page.getBlock(1);
        VariableWidthBlock payload = (VariableWidthBlock) payloadBlock.getUnderlyingValueBlock();
        int valuePosition = payloadBlock.getUnderlyingValuePosition(0);
        int sliceOffset = payload.getRawSliceOffset(valuePosition);
        int byteLength = payload.getSliceLength(valuePosition);
        checkState(byteLength % Integer.BYTES == 0, "Invalid slab header byte length: %s", byteLength);
        int intCount = byteLength / Integer.BYTES;
        int[] header = new int[intCount];
        Slice rawSlice = payload.getRawSlice();
        for (int i = 0; i < intCount; i++) {
            header[i] = rawSlice.getInt(sliceOffset + i * Integer.BYTES);
        }
        return header;
    }

    /// Read the next header page and require exactly `expectedIntCount` integers.
    public int[] readHeader(int expectedIntCount)
    {
        checkArgument(expectedIntCount >= 0, "expectedIntCount is negative: %s", expectedIntCount);
        int[] header = readHeader();
        checkState(header != null, "Unexpected end of slab run while reading header");
        checkState(header.length == expectedIntCount, "Expected %s header ints, got %s", expectedIntCount, header.length);
        return header;
    }

    /// Read the next slab page into an exact `byte[allocatedLength]`, or return `null` at EOF.
    @Nullable
    public byte[] readSlab()
    {
        Page page = reader.nextPage();
        if (page == null) {
            return null;
        }
        validatePage(page);
        int allocatedLength = INTEGER.getInt(page.getBlock(0), 0);
        checkState(allocatedLength >= 0, "Expected slab page, got header marker %s", allocatedLength);
        Block payloadBlock = page.getBlock(1);
        VariableWidthBlock payload = (VariableWidthBlock) payloadBlock.getUnderlyingValueBlock();
        int valuePosition = payloadBlock.getUnderlyingValuePosition(0);
        int sliceOffset = payload.getRawSliceOffset(valuePosition);
        int usedLength = payload.getSliceLength(valuePosition);
        checkState(usedLength >= 0 && usedLength <= allocatedLength, "Slab usedLength %s exceeds allocatedLength %s", usedLength, allocatedLength);
        lastSlabUsedLength = usedLength;

        Slice rawSlice = payload.getRawSlice();
        if (usedLength == allocatedLength
                && allocatedLength > 0
                && rawSlice.byteArrayOffset() == 0
                && sliceOffset == 0
                && rawSlice.byteArray().length == allocatedLength) {
            return rawSlice.byteArray();
        }
        byte[] result = new byte[allocatedLength];
        if (usedLength > 0) {
            rawSlice.getBytes(sliceOffset, result, 0, usedLength);
        }
        return result;
    }

    /// Used byte count of the most recently read slab, or `-1` before the first [#readSlab].
    @VisibleForTesting
    int lastSlabUsedLength()
    {
        return lastSlabUsedLength;
    }

    public long readDiskBytes()
    {
        return reader.readDiskBytes();
    }

    @Override
    public void close()
    {
        reader.close();
    }

    private static void validatePage(Page page)
    {
        checkState(page.getChannelCount() == 2, "Expected 2 channels in slab run page, got %s", page.getChannelCount());
        checkState(page.getPositionCount() == 1, "Expected 1 position in slab run page, got %s", page.getPositionCount());
    }
}
