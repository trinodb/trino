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
package io.trino.server.ha;

import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.trino.memory.ClusterMemoryManager;
import io.trino.spi.memory.ClusterMemoryPoolManager;
import io.trino.spi.memory.MemoryPoolInfo;

import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

/**
 * Tells the resource groups how much memory the workers of all cohorts have. A coordinator sees only the memory
 * of its own cohort, but the resource groups of the admission owner apply to the queries of all cohorts, and a limit
 * can be a percentage of the memory.
 */
@ThreadSafe
public class CohortMemoryPools
        implements ClusterMemoryPoolManager
{
    private final List<Consumer<MemoryPoolInfo>> listeners = new CopyOnWriteArrayList<>();

    @GuardedBy("this")
    private MemoryPoolInfo localPool;
    @GuardedBy("this")
    private OptionalLong bytesOfAllCohorts = OptionalLong.empty();

    @Inject
    public CohortMemoryPools(ClusterMemoryManager clusterMemoryManager)
    {
        requireNonNull(clusterMemoryManager, "clusterMemoryManager is null").addChangeListener(this::updateLocalPool);
    }

    @Override
    public void addChangeListener(Consumer<MemoryPoolInfo> listener)
    {
        listeners.add(requireNonNull(listener, "listener is null"));
    }

    /**
     * Returns the memory of the cohort of this coordinator.
     */
    public synchronized long getLocalBytes()
    {
        if (localPool == null) {
            return 0;
        }
        return localPool.getMaxBytes();
    }

    void setBytesOfAllCohorts(long bytes)
    {
        synchronized (this) {
            if (bytesOfAllCohorts.isPresent() && bytesOfAllCohorts.orElseThrow() == bytes) {
                return;
            }
            bytesOfAllCohorts = OptionalLong.of(bytes);
        }
        notifyListeners();
    }

    private void updateLocalPool(MemoryPoolInfo pool)
    {
        synchronized (this) {
            localPool = pool;
        }
        notifyListeners();
    }

    private void notifyListeners()
    {
        MemoryPoolInfo pool;
        synchronized (this) {
            if (localPool == null) {
                return;
            }
            pool = new MemoryPoolInfo(
                    bytesOfAllCohorts.orElse(localPool.getMaxBytes()),
                    localPool.getReservedBytes(),
                    localPool.getReservedRevocableBytes(),
                    localPool.getQueryMemoryReservations(),
                    localPool.getQueryMemoryAllocations(),
                    localPool.getTaskMemoryReservations(),
                    localPool.getTaskMemoryRevocableReservations());
        }
        listeners.forEach(listener -> listener.accept(pool));
    }
}
