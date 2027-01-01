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
package io.trino.execution.executor.dedicated;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static java.lang.Math.max;
import static java.lang.Math.min;

/// Decides which storage reads lend the scheduler slot of their split to another split.
///
/// Another split helps only while both the processors and the network have room. Enough bytes in flight
/// keep the network busy, and more of them would only hold memory. Scans of large column chunks reach
/// that size with the splits that have slots, while scans of small ones need many more reads.
final class StorageReadTracker
{
    // Splits that run or read at the same time. This stays well below the default connection limit of the S3 client.
    private static final int MAX_ACTIVE_SPLITS_PER_PROCESSOR = 8;
    private static final int MAX_ACTIVE_SPLITS = 256;

    private final int processors;
    private final int totalSlots;
    private final int maxLentReads;
    private final long maxBytes;
    private final AtomicInteger lentReads = new AtomicInteger();
    private final AtomicInteger readsHoldingSlot = new AtomicInteger();
    private final AtomicLong readBytes = new AtomicLong();

    public StorageReadTracker(int processors, int totalSlots, long maxBytes)
    {
        checkArgument(processors > 0, "processors is not positive");
        checkArgument(totalSlots > 0, "totalSlots is not positive");
        checkArgument(maxBytes >= 0, "maxBytes is negative");
        this.processors = processors;
        this.totalSlots = totalSlots;
        // Every slot can have a split of its own, which may read too
        this.maxLentReads = max(0, min(processors * MAX_ACTIVE_SPLITS_PER_PROCESSOR, MAX_ACTIVE_SPLITS) - totalSlots);
        this.maxBytes = maxBytes;
    }

    public boolean isEnabled()
    {
        return maxBytes > 0;
    }

    /// Returns whether the read lends its slot, which it never does unless its caller expects more reads to help. The counters are read one by one, so the limits are approximate.
    public boolean start(long bytes, boolean moreReadsHelp, int availableSlots)
    {
        int otherSplitsComputing = totalSlots - availableSlots - readsHoldingSlot.get() - 1;
        boolean lend = readBytes.addAndGet(bytes) <= maxBytes && moreReadsHelp && otherSplitsComputing < processors;
        if (lend) {
            if (lentReads.incrementAndGet() <= maxLentReads) {
                return true;
            }
            lentReads.decrementAndGet();
        }
        readsHoldingSlot.incrementAndGet();
        return false;
    }

    public void finish(long bytes, boolean lent)
    {
        if (lent) {
            lentReads.decrementAndGet();
        }
        else {
            readsHoldingSlot.decrementAndGet();
        }
        readBytes.addAndGet(-bytes);
    }

    public int reads()
    {
        return lentReads.get() + readsHoldingSlot.get();
    }

    public int readsHoldingSlot()
    {
        return readsHoldingSlot.get();
    }

    public long readBytes()
    {
        return readBytes.get();
    }
}
