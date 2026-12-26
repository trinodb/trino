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
package io.trino.plugin.base.disk;

import io.trino.spi.disk.DiskSpaceReservationAccount;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;

/**
 * Device whose used bytes are the foreign bytes plus what the tracked accounts hold.
 */
public final class TestingDiskDevice
        implements DiskDevice
{
    private final Object key;
    private final List<LongSupplier> tracked = new ArrayList<>();
    private long total;
    private long foreign;
    private boolean unreadable;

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

    public void track(DiskSpaceReservationAccount... accounts)
    {
        for (DiskSpaceReservationAccount account : accounts) {
            tracked.add(account::getReservedBytes);
        }
    }

    public void track(LongSupplier usedBytes)
    {
        tracked.add(usedBytes);
    }

    @Override
    public Object getKey()
    {
        return key;
    }

    @Override
    public long getTotalBytes()
            throws IOException
    {
        checkReadable();
        return total;
    }

    @Override
    public long getUsedBytes()
            throws IOException
    {
        checkReadable();
        long used = foreign;
        for (LongSupplier usedBytes : tracked) {
            used += usedBytes.getAsLong();
        }
        return used;
    }

    private void checkReadable()
            throws IOException
    {
        if (unreadable) {
            throw new IOException("Unreadable device");
        }
    }
}
