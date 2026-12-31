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

import com.google.common.util.concurrent.ListeningExecutorService;

import java.nio.ByteBuffer;

/// Where a [BufferedRunWriter] puts the bytes of one run. A `write` may run
/// while the driver calls `charge`. No other calls overlap, and each sees the
/// effects of the ones before.
interface SpillRunOutput
{
    /// Charge bytes the run is about to write, or throw when they pass a spill
    /// limit. Runs on the driver thread.
    void charge(long bytes);

    /// Get ready for the next buffer of the run, and return the executor to
    /// write it on. Runs on the driver thread, once the previous buffer is
    /// written, so an output can change where the bytes go here.
    ListeningExecutorService prepareWrite();

    /// Write some or all of the remaining bytes of `source`. Runs on the
    /// executor that [#prepareWrite] returned, and bytes arrive in run order.
    /// The writer calls again until it is closed or no bytes remain, so an
    /// output that has other work to do first does one step of it per call, and
    /// may leave `source` as it is.
    void write(ByteBuffer source);

    /// Commit the run once all of its bytes are written, and return its
    /// handle. Runs on the driver thread.
    SpillRunHandle seal(long rowCount, long uncompressedBytes, long diskBytes, int maxFrameBytes);

    /// Delete the partial run and release its charge. Must not wait through
    /// the driver, which cannot wait once it is canceled.
    void abort();
}
