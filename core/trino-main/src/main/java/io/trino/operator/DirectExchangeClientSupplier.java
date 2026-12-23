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
package io.trino.operator;

import io.opentelemetry.api.trace.Span;
import io.trino.execution.TaskFailureListener;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.spi.QueryId;
import io.trino.spi.exchange.ExchangeId;

import java.util.Optional;

public interface DirectExchangeClientSupplier
{
    DirectExchangeClient get(
            QueryId queryId,
            ExchangeId exchangeId,
            Span parentSpan,
            LocalMemoryContext memoryContext,
            TaskFailureListener taskFailureListener,
            RetryPolicy retryPolicy);

    /**
     * Creates the credit controller that the clients of all sources of one merge share, when
     * clients stream pages, so the merge has one memory budget rather than one per source.
     */
    default Optional<ExchangeCreditController> createMergeCreditController()
    {
        return Optional.empty();
    }

    /**
     * Creates a client for one source of a merge, which takes its credit from the controller
     * shared by the merge, if any. A client that pulls pages ignores the controller.
     */
    default DirectExchangeClient get(
            QueryId queryId,
            ExchangeId exchangeId,
            Span parentSpan,
            LocalMemoryContext memoryContext,
            TaskFailureListener taskFailureListener,
            RetryPolicy retryPolicy,
            Optional<ExchangeCreditController> mergeCreditController)
    {
        return get(queryId, exchangeId, parentSpan, memoryContext, taskFailureListener, retryPolicy);
    }
}
