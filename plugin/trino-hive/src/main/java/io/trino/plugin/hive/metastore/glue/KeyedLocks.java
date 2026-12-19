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
package io.trino.plugin.hive.metastore.glue;

import com.google.common.annotations.VisibleForTesting;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

final class KeyedLocks<K>
{
    private final Map<K, CountedLock> locks = new ConcurrentHashMap<>();
    private final Comparator<K> lockOrder;

    KeyedLocks(Comparator<K> lockOrder)
    {
        this.lockOrder = requireNonNull(lockOrder, "lockOrder is null");
    }

    /**
     * Runs the action while holding the lock of every key. Keys are locked in a consistent order,
     * so calls with overlapping keys cannot deadlock.
     */
    public void withLocks(Collection<K> keys, Runnable action)
    {
        List<K> orderedKeys = keys.stream()
                .distinct()
                .sorted(lockOrder)
                .collect(toImmutableList());
        List<K> lockedKeys = new ArrayList<>(orderedKeys.size());
        try {
            for (K key : orderedKeys) {
                lock(key);
                lockedKeys.add(key);
            }
            action.run();
        }
        finally {
            for (K key : lockedKeys.reversed()) {
                unlock(key);
            }
        }
    }

    @VisibleForTesting
    int size()
    {
        return locks.size();
    }

    private void lock(K key)
    {
        // the holder count is updated inside compute, so an entry is never removed while a thread is about to lock it
        CountedLock lock = locks.compute(key, (_, existing) -> {
            CountedLock counted = existing;
            if (counted == null) {
                counted = new CountedLock();
            }
            counted.holders++;
            return counted;
        });
        lock.lock.lock();
    }

    private void unlock(K key)
    {
        locks.computeIfPresent(key, (_, counted) -> {
            counted.lock.unlock();
            counted.holders--;
            if (counted.holders == 0) {
                return null;
            }
            return counted;
        });
    }

    private static final class CountedLock
    {
        private final ReentrantLock lock = new ReentrantLock();
        private int holders;
    }
}
