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

import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import jakarta.annotation.Nullable;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

/// An object in remote storage, and what the runs of this worker that refer to
/// it share: the duty to delete the object, and its charge. Both go at once.
/// Either the last run lets go of an object this worker owns, which deletes it,
/// or the object is handed over with a descriptor, and then this worker never
/// deletes it.
///
/// Every sealed or attached run that has the object holds one reference, and
/// releases it once. Until the last one does, the [RemoteBlockCache] may keep
/// blocks of the object.
@ThreadSafe
final class RemoteObject
{
    private final String key;
    private final long length;
    private final boolean bundled;
    private final SpillObjectDeleter deleter;
    private final RemoteBlockCache blockCache;

    @GuardedBy("this")
    private int references;
    @GuardedBy("this")
    private boolean owned;
    @GuardedBy("this")
    @Nullable
    private RemoteSpillTracker.Charge charge;

    private RemoteObject(String key, long length, boolean bundled, SpillObjectDeleter deleter, RemoteBlockCache blockCache, int references, boolean owned, @Nullable RemoteSpillTracker.Charge charge)
    {
        this.key = requireNonNull(key, "key is null");
        this.length = length;
        this.bundled = bundled;
        this.deleter = requireNonNull(deleter, "deleter is null");
        this.blockCache = requireNonNull(blockCache, "blockCache is null");
        checkArgument(references > 0, "references must be positive: %s", references);
        this.references = references;
        this.owned = owned;
        this.charge = charge;
        blockCache.retainObject(key);
    }

    /// An object this worker wrote for a number of runs, which each hold a reference.
    static RemoteObject written(String key, long length, int runs, RemoteSpillTracker.Charge charge, SpillObjectDeleter deleter, RemoteBlockCache blockCache)
    {
        requireNonNull(charge, "charge is null");
        return new RemoteObject(key, length, runs > 1, deleter, blockCache, runs, true, charge);
    }

    /// An object that came with the descriptor of one run. An object with
    /// several runs is never the worker's to delete, because it cannot see who
    /// has the others.
    static RemoteObject attached(String key, long length, boolean bundled, boolean exclusive, SpillObjectDeleter deleter, RemoteBlockCache blockCache)
    {
        return new RemoteObject(key, length, bundled, deleter, blockCache, 1, exclusive && !bundled, null);
    }

    String key()
    {
        return key;
    }

    long length()
    {
        return length;
    }

    /// Whether the object holds several runs.
    boolean bundled()
    {
        return bundled;
    }

    /// Leave the object to whoever gets its descriptor. Runs here may still read
    /// it. Returns false when the last run has let go of it already, because
    /// then it may be gone.
    boolean handOver()
    {
        RemoteSpillTracker.Charge released;
        synchronized (this) {
            if (references == 0) {
                return false;
            }
            owned = false;
            released = charge;
            charge = null;
        }
        if (released != null) {
            released.close();
        }
        return true;
    }

    /// Drop the reference of one run.
    void release()
    {
        boolean delete;
        RemoteSpillTracker.Charge released;
        synchronized (this) {
            checkState(references > 0, "Object has no references");
            references--;
            if (references > 0) {
                return;
            }
            delete = owned;
            released = charge;
            charge = null;
        }
        blockCache.releaseObject(key);
        if (delete) {
            deleter.delete(key, released);
        }
    }
}
