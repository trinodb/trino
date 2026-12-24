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
package io.trino.memory.context;

import io.trino.spi.connector.MemoryContext;

public interface AggregatedMemoryContext
{
    static AggregatedMemoryContext newSimpleAggregatedMemoryContext()
    {
        return new SimpleAggregatedMemoryContext();
    }

    static AggregatedMemoryContext newAggregatedMemoryContext(MemoryContext memoryContext)
    {
        return newRootAggregatedMemoryContext(new MemoryContextReservationHandler(memoryContext), 0);
    }

    static AggregatedMemoryContext newRootAggregatedMemoryContext(MemoryReservationHandler reservationHandler, long guaranteedMemoryInBytes)
    {
        return new RootAggregatedMemoryContext(reservationHandler, guaranteedMemoryInBytes);
    }

    AggregatedMemoryContext newAggregatedMemoryContext();

    LocalMemoryContext newLocalMemoryContext(String allocationTag);

    long getBytes();

    /// Waits until the engine can grant the memory reported so far, if the
    /// engine supports waiting. See [MemoryContext#waitForMemory()].
    default void waitForMemory() {}

    void close();
}
