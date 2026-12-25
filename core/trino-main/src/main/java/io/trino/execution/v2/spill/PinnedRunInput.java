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

import io.trino.plugin.base.util.UncheckedCloser;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.Optional;

import static java.nio.file.StandardOpenOption.READ;
import static java.util.Objects.requireNonNull;

/// Reads the local file of a run, which stays pinned until this is closed.
final class PinnedRunInput
        implements SpillRunInput
{
    private final TieredRun run;
    private final LocalSpillFile file;
    private final FileChannel channel;
    private final long endOffset;

    private PinnedRunInput(TieredRun run, LocalSpillFile file, FileChannel channel, long endOffset)
    {
        this.run = requireNonNull(run, "run is null");
        this.file = requireNonNull(file, "file is null");
        this.channel = requireNonNull(channel, "channel is null");
        this.endOffset = endOffset;
    }

    /// Pin and open the local file of a run. Empty when it has none. Reads end at `endOffset`.
    static Optional<PinnedRunInput> open(TieredRun run, long endOffset)
    {
        Optional<LocalSpillFile> file = run.pinLocalFile();
        if (file.isEmpty()) {
            return Optional.empty();
        }
        try {
            return Optional.of(new PinnedRunInput(run, file.get(), file.get().open(READ), endOffset));
        }
        catch (Throwable failure) {
            run.unpinLocalFile();
            throw failure;
        }
    }

    @Override
    public int read(long runOffset, ByteBuffer destination)
    {
        return file.read(channel, runOffset, endOffset, destination);
    }

    @Override
    public void close()
    {
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(run::unpinLocalFile);
            closer.register(() -> file.close(channel));
        }
    }
}
