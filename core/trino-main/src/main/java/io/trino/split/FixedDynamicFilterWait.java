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
package io.trino.split;

import com.google.common.base.Stopwatch;
import com.google.common.base.Ticker;
import io.trino.annotation.NotThreadSafe;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.metrics.Metrics;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Waits for the dynamic filters of a table scan for the time its connector requests, from split source creation,
 * or until they are complete.
 */
@NotThreadSafe
final class FixedDynamicFilterWait
        implements DynamicFilterWait
{
    private final DynamicFilter dynamicFilter;
    private final long budgetMillis;
    private final Stopwatch stopwatch;

    FixedDynamicFilterWait(DynamicFilter dynamicFilter, long budgetMillis, Ticker ticker)
    {
        this.dynamicFilter = requireNonNull(dynamicFilter, "dynamicFilter is null");
        this.budgetMillis = budgetMillis;
        this.stopwatch = Stopwatch.createStarted(ticker);
    }

    @Override
    public Optional<CompletableFuture<Void>> nextWait()
    {
        long timeLeft = budgetMillis - stopwatch.elapsed(MILLISECONDS);
        if (dynamicFilter.isAwaitable() && timeLeft > 0) {
            // a dependent future, so that the timeout cannot complete the future of the dynamic filter
            CompletableFuture<Void> wait = dynamicFilter.isBlocked().thenApply(_ -> null);
            return Optional.of(wait.completeOnTimeout(null, timeLeft, MILLISECONDS));
        }
        return Optional.empty();
    }

    @Override
    public void close() {}

    @Override
    public Metrics getMetrics()
    {
        return Metrics.EMPTY;
    }
}
