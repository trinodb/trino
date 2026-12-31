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

import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.WindowFunction;

/**
 * A window function that can process rows with the same frame together.
 */
public interface SharedFrameWindowFunction
        extends WindowFunction
{
    /**
     * Processes the next {@code rowCount} rows, which are in the same peer group and have the same frame.
     * This is the same as calling {@link #processRow} for each of the rows.
     */
    void processRows(BlockBuilder output, int rowCount, int peerGroupStart, int peerGroupEnd, int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow);
}
