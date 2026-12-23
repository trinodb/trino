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

import com.google.common.base.Ticker;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.metrics.Metrics;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Decides whether a table scan waits for its dynamic filters before its next split request.
 */
interface DynamicFilterWait
{
    /**
     * Returns the wait of the table scan: the adaptive wait for the coordinator dynamic filter of the adaptive wait
     * policy, and otherwise the fixed wait for the time the connector requests.
     *
     * @param budgetMillis the time the connector requests to wait for dynamic filters
     */
    static DynamicFilterWait create(DynamicFilter dynamicFilter, long budgetMillis, Ticker ticker, String sourceDescription)
    {
        if (dynamicFilter instanceof AdaptiveDynamicFilter adaptiveDynamicFilter) {
            return new AdaptiveDynamicFilterWait(adaptiveDynamicFilter, budgetMillis, ticker, sourceDescription);
        }
        return new FixedDynamicFilterWait(dynamicFilter, budgetMillis, ticker);
    }

    /**
     * Returns the future to wait for before the next split request, or empty once the scan should request splits.
     */
    Optional<CompletableFuture<Void>> nextWait();

    /**
     * Stops waiting once the split source closes.
     */
    void close();

    Metrics getMetrics();
}
