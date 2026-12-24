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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.execution.SplitRunner.BlockedReason;
import jakarta.annotation.Nullable;

import static java.util.Objects.requireNonNull;

/// Why a driver is blocked, or null while it runs. A wait clears only its own record, because the
/// clear can run after the driver has already blocked again.
public final class TestingBlockedReason
{
    @GuardedBy("this")
    @Nullable
    private BlockedReason reason;
    @GuardedBy("this")
    private long lastWait;

    public synchronized Runnable block(BlockedReason reason)
    {
        this.reason = requireNonNull(reason, "reason is null");
        lastWait++;
        long wait = lastWait;
        return () -> clear(wait);
    }

    private synchronized void clear(long wait)
    {
        if (wait == lastWait) {
            reason = null;
        }
    }

    @Nullable
    public synchronized BlockedReason get()
    {
        return reason;
    }
}
