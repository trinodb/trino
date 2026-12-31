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
package io.trino.disk;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;

import static com.google.common.base.MoreObjects.toStringHelper;

/**
 * Device whose used bytes are the foreign bytes plus the tracked bytes.
 */
public final class TestingDiskDevice
        implements DiskDevice
{
    private final Object key;
    private final List<LongSupplier> tracked = new ArrayList<>();
    private long total;
    private long foreign;
    private boolean unreadable;
    private Runnable afterRead = () -> {};
    private long readCount;

    public TestingDiskDevice(long total)
    {
        this(total, 0);
    }

    public TestingDiskDevice(long total, long foreign)
    {
        this(new Object(), total, foreign);
    }

    public TestingDiskDevice(Object key, long total, long foreign)
    {
        this.key = key;
        this.total = total;
        this.foreign = foreign;
    }

    public void setTotal(long total)
    {
        this.total = total;
    }

    public void setForeign(long foreign)
    {
        this.foreign = foreign;
    }

    public void setUnreadable(boolean unreadable)
    {
        this.unreadable = unreadable;
    }

    public void track(LongSupplier usedBytes)
    {
        tracked.add(usedBytes);
    }

    @Override
    public Object key()
    {
        return key;
    }

    @Override
    public long totalBytes()
            throws IOException
    {
        checkReadable();
        return total;
    }

    @Override
    public long usableBytes()
            throws IOException
    {
        checkReadable();
        readCount++;
        long used = foreign;
        for (LongSupplier usedBytes : tracked) {
            used += usedBytes.getAsLong();
        }
        Runnable afterRead = this.afterRead;
        this.afterRead = () -> {};
        afterRead.run();
        return total - used;
    }

    /**
     * Returns how many times the usable bytes were sampled.
     */
    public long readCount()
    {
        return readCount;
    }

    /**
     * Runs the action once, immediately after the next usable-space sample.
     */
    public void afterNextRead(Runnable action)
    {
        this.afterRead = action;
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("total", total)
                .toString();
    }

    private void checkReadable()
            throws IOException
    {
        if (unreadable) {
            throw new IOException("Unreadable device");
        }
    }
}
