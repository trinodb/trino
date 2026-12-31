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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

/// An object in remote storage, and what the runs of this worker that refer to
/// it share: the duty to delete the object, and its charge. Every sealed run
/// that has the object holds one reference, and releases it once. The last one
/// deletes the object.
@ThreadSafe
final class RemoteObject
{
    private final String key;
    private final long length;
    private final SpillObjectDeleter deleter;
    private final RemoteSpillTracker.Charge charge;

    @GuardedBy("this")
    private int references;

    private RemoteObject(String key, long length, SpillObjectDeleter deleter, int references, RemoteSpillTracker.Charge charge)
    {
        this.key = requireNonNull(key, "key is null");
        this.length = length;
        this.deleter = requireNonNull(deleter, "deleter is null");
        checkArgument(references > 0, "references must be positive: %s", references);
        this.references = references;
        this.charge = requireNonNull(charge, "charge is null");
    }

    /// An object this worker wrote for a number of runs, which each hold a reference.
    static RemoteObject written(String key, long length, int runs, RemoteSpillTracker.Charge charge, SpillObjectDeleter deleter)
    {
        return new RemoteObject(key, length, deleter, runs, charge);
    }

    String key()
    {
        return key;
    }

    long length()
    {
        return length;
    }

    /// Drop the reference of one run.
    void release()
    {
        synchronized (this) {
            checkState(references > 0, "Object has no references");
            references--;
            if (references > 0) {
                return;
            }
        }
        deleter.delete(key, charge);
    }
}
