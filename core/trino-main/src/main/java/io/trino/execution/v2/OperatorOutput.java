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

import io.trino.spi.Page;

/// Synchronous on the driver thread. False stops production, including any flush at EOF.
@FunctionalInterface
public interface OperatorOutput
{
    /// The publisher keeps the batch and its storage valid and charged through return.
    boolean emit(Batch batch);

    /// The producer will not read this input or its backing again. Only
    /// this handoff allows a downstream selection to narrow the reader.
    default boolean emitFinal(Batch batch)
    {
        return emit(batch);
    }

    /// An already charged, stable page. Receivers can keep its blocks after return.
    default boolean emitPage(Page page)
    {
        return emit(Batch.stable(page));
    }

    /// Remaining downstream rows, or unbounded. A hint only, never permission to discard input.
    default long demand()
    {
        return Long.MAX_VALUE;
    }

    /// A source about to wait can make already delivered rows visible at the sink.
    default void flush() {}

    /// A producer about to read or build output can wait until the sink can accept output.
    default void awaitCapacity(Runnable beforeWait) {}
}
