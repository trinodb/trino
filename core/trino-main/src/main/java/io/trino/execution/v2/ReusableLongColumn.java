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
package io.trino.execution.v2;

import io.trino.spi.Page;
import io.trino.spi.block.LongArrayBlock;
import jakarta.annotation.Nullable;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfLongArray;

/// The values of a BIGINT column that an operator appends to each batch. The
/// operator reuses them for the next batch once its consumer returns, and
/// memory pressure drops them between batches.
final class ReusableLongColumn
{
    private static final int BLOCK_SIZE = instanceSize(LongArrayBlock.class);

    private final OperatorMemory.Allocation buffer;
    @Nullable
    private long[] values;
    private boolean inUse;

    ReusableLongColumn(OperatorMemory memory, String tag)
    {
        buffer = memory.allocate(tag);
        memory.onPressure(() -> {
            // A later operator can request memory while reading our buffer.
            if (!inUse && values != null) {
                discard();
            }
        });
    }

    /// Values for at least `rows` rows, charged with their block. The consumer
    /// of a stable page may keep the appended column after return, so that
    /// column gets new values, charged with the page of `channelCount` input
    /// columns that holds it. Call `release()` in a finally block.
    long[] acquire(int rows, boolean stable, int channelCount)
    {
        if (values != null && (stable || values.length < rows)) {
            discard();
        }
        inUse = true;
        long bytes = BLOCK_SIZE + sizeOfLongArray(values == null ? rows : values.length);
        if (stable) {
            bytes += Page.getInstanceSizeInBytes(channelCount + 1);
        }
        buffer.reserve(bytes);
        if (values == null) {
            values = new long[rows];
        }
        return values;
    }

    /// Keep the values for the next batch when the consumer returned them.
    void release(boolean reuse)
    {
        inUse = false;
        if (reuse) {
            buffer.set(sizeOf(values));
        }
        else {
            discard();
        }
    }

    void discard()
    {
        values = null;
        buffer.release();
    }

    /// Drop the values. The operator's memory releases their allocation when it closes.
    void close()
    {
        values = null;
    }
}
