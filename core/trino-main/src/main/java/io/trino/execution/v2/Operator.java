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

import io.trino.plugin.base.util.UncheckedCloseable;

/**
 * One driver owns an operator and calls it synchronously. Input batches,
 * views, slots and blocks are borrowed until return. To keep values across
 * calls, take a copy and account for the detached storage as operator state.
 * <p>
 * Use {@link ExecutionContext} for waits and checkpoints so the driver can
 * unwind process or finish. Let exceptions propagate and release temporary
 * resources in finally or try-with-resources. Every bound operator is closed
 * once and must be closable after partial work.
 */
@FunctionalInterface
public interface Operator
        extends UncheckedCloseable
{
    /**
     * Checked once before reading the source. An operator such as LIMIT 0
     * can stop the pipeline prefix without processing or flushing any input.
     */
    default boolean isInitiallyFinished()
    {
        return false;
    }

    /**
     * Emit zero or more batches. Return false to stop receiving input, including
     * when emit returns false. Send any outstanding rows before stopping.
     * Only operators downstream of the stop will still receive finish.
     */
    boolean process(Batch input, OperatorOutput output);

    /// Map a downstream hint to this operator's input. Blocking operators
    /// generally need the entire stream and should return Long.MAX_VALUE.
    default long inputDemand(long downstream)
    {
        return downstream;
    }

    /// Whether this operator passes batches straight through without buffering
    /// across calls. A non-source producer awaits sink capacity only when every
    /// operator downstream of it returns true, so buffering operators can keep
    /// absorbing input while the sink is full.
    default boolean isPassThrough()
    {
        return false;
    }

    /**
     * Flush once on successful end of input. Stop immediately on a false emit.
     */
    default void finish(OperatorOutput output) {}

    /**
     * Release resources on every exit, including cancellation and failure.
     */
    @Override
    default void close() {}
}
