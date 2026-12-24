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

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.execution.v2.ExecutionContext;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

/// Writes raw byte slabs and integer headers into one spill run using the
/// existing [SpillStorage] page API, inheriting compression, per-run AES
/// encryption, disk accounting, range offsets, and task teardown cleanup.
///
/// Each header or slab is encoded as a single-position page with schema
/// `(INTEGER, VARBINARY)`: headers carry `HEADER_MARKER` (`-1`) plus
/// little-endian ints, and slabs carry `allocatedLength >= 0` plus the
/// `usedLength` raw bytes.
public final class SlabRunWriter
        implements UncheckedCloseable
{
    static final List<Type> TYPES = ImmutableList.of(INTEGER, VARBINARY);
    static final int HEADER_MARKER = -1;

    private final SpillRunWriter writer;

    public static SlabRunWriter create(SpillStorage storage, QueryId queryId, long bufferBytes, ExecutionContext context)
    {
        return new SlabRunWriter(requireNonNull(storage, "storage is null").createRun(queryId, TYPES, bufferBytes, context));
    }

    public SlabRunWriter(SpillRunWriter writer)
    {
        this.writer = requireNonNull(writer, "writer is null");
    }

    /// Write a run or segment header page carrying little-endian integer metadata.
    public void writeHeader(int... headerInts)
    {
        requireNonNull(headerInts, "headerInts is null");
        Slice payload;
        if (headerInts.length == 0) {
            payload = Slices.EMPTY_SLICE;
        }
        else {
            payload = Slices.allocate(Math.multiplyExact(headerInts.length, Integer.BYTES));
            for (int i = 0; i < headerInts.length; i++) {
                payload.setInt(i * Integer.BYTES, headerInts[i]);
            }
        }
        appendPage(HEADER_MARKER, payload, payload.length());
    }

    /// Append one slab using `data.length` as `allocatedLength`.
    public void appendSlab(byte[] data, int usedLength)
    {
        requireNonNull(data, "data is null");
        appendSlab(data, 0, usedLength, data.length);
    }

    /// Append one slab page without copying `data`: only `[offset, offset + usedLength)`
    /// is serialized, paired with `allocatedLength` so reload restores the exact array size.
    public void appendSlab(byte[] data, int offset, int usedLength, int allocatedLength)
    {
        requireNonNull(data, "data is null");
        checkArgument(allocatedLength >= 0, "allocatedLength is negative: %s", allocatedLength);
        checkArgument(usedLength >= 0 && usedLength <= allocatedLength, "usedLength %s must be in [0, %s]", usedLength, allocatedLength);
        checkFromIndexSize(offset, usedLength, data.length);
        Slice payload = usedLength == 0 ? Slices.EMPTY_SLICE : Slices.wrappedBuffer(data, offset, usedLength);
        appendPage(allocatedLength, payload, usedLength);
    }

    /// Serialized disk bytes written so far; record between segments for [SlabRunReader#openRange].
    public long writtenDiskBytes()
    {
        return writer.writtenDiskBytes();
    }

    public SpillRunHandle seal()
    {
        return writer.seal();
    }

    @Override
    public void close()
    {
        writer.close();
    }

    private void appendPage(int lengthOrMarker, Slice payload, int usedLength)
    {
        Page page = new Page(
                1,
                new IntArrayBlock(1, Optional.empty(), new int[] {lengthOrMarker}),
                new VariableWidthBlock(1, payload, new int[] {0, usedLength}, Optional.empty()));
        writer.append(page);
    }
}
