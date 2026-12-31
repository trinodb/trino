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
package io.trino.sql.planner.runtimeconstraint;

import com.google.common.annotations.VisibleForTesting;
import com.google.errorprone.annotations.ThreadSafe;

import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;

/// The bytes the coordinator holds for the runtime constraints of all its queries. The hubs of every query reserve from
/// one limit, so together they cannot take the coordinator past it, however many queries run.
@ThreadSafe
public final class RuntimeConstraintMemoryLimit
{
    private final long maxBytes;
    private final AtomicLong reservedBytes = new AtomicLong();

    public RuntimeConstraintMemoryLimit(long maxBytes)
    {
        checkArgument(maxBytes >= 0, "maxBytes is negative");
        this.maxBytes = maxBytes;
    }

    /// Reserves `bytes`, unless that would take the reservations past the limit.
    public boolean tryReserve(long bytes)
    {
        checkArgument(bytes >= 0, "bytes is negative");
        if (bytes == 0) {
            return true;
        }
        while (true) {
            long current = reservedBytes.get();
            if (bytes > maxBytes - current) {
                return false;
            }
            if (reservedBytes.compareAndSet(current, current + bytes)) {
                return true;
            }
        }
    }

    public void free(long bytes)
    {
        checkArgument(bytes >= 0, "bytes is negative");
        if (bytes == 0) {
            return;
        }
        checkState(reservedBytes.addAndGet(-bytes) >= 0, "freed more bytes than were reserved");
    }

    @VisibleForTesting
    long getReservedBytes()
    {
        return reservedBytes.get();
    }
}
