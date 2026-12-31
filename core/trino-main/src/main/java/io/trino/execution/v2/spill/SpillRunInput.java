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
package io.trino.execution.v2.spill;

import io.trino.spi.UncheckedCloseable;

import java.nio.ByteBuffer;

/// Where a [BufferedRunReader] gets the bytes of one run. Its calls never
/// overlap, and no read is in flight when it is closed.
interface SpillRunInput
        extends UncheckedCloseable
{
    /// Read at least one byte at `runOffset` into the remaining space of
    /// `destination`, advance its position past them, and return how many. Runs
    /// on the IO executor.
    int read(long runOffset, ByteBuffer destination);
}
