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
package io.trino.exchange;

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.trino.operator.OperatorInfo;
import io.trino.spi.metrics.Metrics;

import java.io.Closeable;
import java.util.Optional;

public interface ExchangeDataSource
        extends Closeable
{
    Slice pollPage();

    boolean isFinished();

    /**
     * Surface a stored exchange failure even when the next page is no longer needed.
     */
    default void throwIfFailed() {}

    /**
     * An added page may complete only one of the pending futures, so a caller must keep its future
     * until it is done, instead of asking for another one.
     */
    ListenableFuture<Void> isBlocked();

    void addInput(ExchangeInput input);

    void noMoreInputs();

    OperatorInfo getInfo();

    default Optional<Metrics> getMetrics()
    {
        return Optional.empty();
    }

    boolean usesExternalStorage();

    @Override
    void close();
}
