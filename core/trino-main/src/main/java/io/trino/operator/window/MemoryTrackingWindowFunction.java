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
package io.trino.operator.window;

import io.trino.spi.function.WindowFunction;

/**
 * A window function that reports the memory of the state it keeps between rows.
 */
public interface MemoryTrackingWindowFunction
        extends WindowFunction
{
    /**
     * Returns the size of the state that the function keeps between rows of the current index.
     */
    long getEstimatedSize();

    /**
     * Releases the state of the function. This is called after the last partition of an index.
     */
    void release();

    /**
     * Sets the callback to run when the estimated size may have changed. It can be called while a frame is being accumulated.
     */
    default void setMemoryUpdater(Runnable memoryUpdater) {}
}
