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
package io.trino.parquet;

import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Limits the prefetches running at the same time, across all the data sources sharing the limiter.
 * A prefetch over the limit is not queued, so a data source never waits for the prefetches of another one.
 */
public final class ParquetPrefetchLimiter
{
    // Prefetches mostly wait for the storage, so there can be more of them than processors
    private static final int MAX_RUNNING_PREFETCHES = 4 * Runtime.getRuntime().availableProcessors();

    private final Executor executor;
    private final Semaphore permits;

    public ParquetPrefetchLimiter(Executor executor)
    {
        this(executor, MAX_RUNNING_PREFETCHES);
    }

    /**
     * Creates a limiter which runs its prefetches on the given executor
     *
     * @param executor starts every task it accepts right away. It must not queue them, as a data source waits for its prefetches to end when it is closed.
     * @param maxRunningPrefetches the number of prefetches that can run at the same time, over all data sources which share the limiter
     */
    public ParquetPrefetchLimiter(Executor executor, int maxRunningPrefetches)
    {
        this.executor = requireNonNull(executor, "executor is null");
        checkArgument(maxRunningPrefetches > 0, "maxRunningPrefetches must be positive");
        this.permits = new Semaphore(maxRunningPrefetches);
    }

    boolean tryAcquire()
    {
        return permits.tryAcquire();
    }

    void release()
    {
        permits.release();
    }

    /**
     * Starts a prefetch that holds a permit. The prefetch releases the permit when it ends, unless this method throws.
     */
    void execute(Runnable prefetch)
            throws RejectedExecutionException
    {
        executor.execute(prefetch);
    }
}
