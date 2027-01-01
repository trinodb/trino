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

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.ImmutableLongArray;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import io.airlift.concurrent.MoreFutures;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.trino.execution.TaskId;
import io.trino.execution.v2.spill.SpillFrameCodec.Framer;
import io.trino.execution.v2.spill.SpillSegmentStore.SpilledSegment;
import io.trino.operator.SpillContext;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.TrinoException;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPageUncompressedSizeInBytes;
import static io.trino.execution.v2.spill.DiskTier.MULTI_CONSUMER_BUFFER;
import static io.trino.execution.v2.spill.LocalSpillStorage.MAX_BUFFER_BYTES;
import static io.trino.execution.v2.spill.SpillRunHints.ReadPattern.MULTI_READ;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.spi.StandardErrorCode.SERVER_SHUTTING_DOWN;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.UUID.randomUUID;

/// What every [SpillSegmentStore] does the same way with a segment. A segment is
/// a [TieredRun], also where it can only be on local disk.
final class SpillSegments
{
    private static final Logger log = Logger.get(SpillSegments.class);

    private SpillSegments() {}

    /// The storage neither knows the types of the pages nor compresses them.
    static RunIdentity newIdentity(TaskId taskId)
    {
        return new RunIdentity(randomUUID().toString(), taskId, ImmutableList.of(), NONE, createRandomAesEncryptionKey(), MULTI_READ, MULTI_CONSUMER_BUFFER);
    }

    /// Where each page will be. The frames are not needed for that, so the whole
    /// segment can be charged before anything is written.
    static SpilledSegment layOut(RunIdentity identity, List<Slice> pages)
    {
        checkArgument(!pages.isEmpty(), "pages is empty");
        ImmutableLongArray.Builder offsets = ImmutableLongArray.builder(pages.size() + 1);
        long offset = 0;
        long rowCount = 0;
        long uncompressedBytes = 0;
        int maxFrameBytes = 0;
        for (Slice page : pages) {
            offsets.add(offset);
            int frameBytes = SpillFrameCodec.frameLength(page);
            offset += frameBytes;
            maxFrameBytes = max(maxFrameBytes, frameBytes);
            rowCount += getSerializedPagePositionCount(page);
            uncompressedBytes += getSerializedPageUncompressedSizeInBytes(page);
        }
        offsets.add(offset);
        return new SpilledSegment(new SpillRunHandle(identity.runId(), rowCount, uncompressedBytes, offset, maxFrameBytes), offsets.build());
    }

    /// Writes the segment to a new local file, which the caller owns. Waits for
    /// disk space, so this must not run on `ioExecutor`, which only writes the file.
    static LocalSpillFile createLocalFile(RunIdentity identity, SpilledSegment segment, Supplier<List<Slice>> pages, SpillDisks disks, SpillContext spillContext, ListeningExecutorService ioExecutor)
    {
        Path path = disks.nextPath();
        LocalRunSpace space = new LocalRunSpace(disks.openAccount(path), spillContext);
        LocalSpillFile file = disks.createFile(path, identity.queryId(), space);
        try {
            space.reserveOrThrow(segment.handle().diskBytes(), MoreFutures::getFutureValue);
            getFutureValue(submit(ioExecutor, () -> {
                writeLocalFile(identity, segment, pages.get(), file, space::addWrittenBytes);
                return null;
            }));
            space.releaseUnused();
            return file;
        }
        catch (Throwable failure) {
            closeAllSuppress(failure, file::delete);
            throw failure;
        }
    }

    /// Hands the frames of the pages to `writer` in chunks. A chunk has an array,
    /// which is used again for the next one.
    static void writeFrames(RunIdentity identity, SpilledSegment segment, List<Slice> pages, Consumer<ByteBuffer> writer)
    {
        Framer framer = frameCodec(identity).createFramer();
        ByteBuffer chunk = ByteBuffer.allocate(toIntExact(min(MAX_BUFFER_BYTES, segment.handle().diskBytes())));
        for (int i = 0; i < pages.size(); i++) {
            Slice frame = framer.frame(pages.get(i), segment.pageOffsets().get(i));
            int position = 0;
            while (position < frame.length()) {
                int length = min(chunk.remaining(), frame.length() - position);
                chunk.put(frame.byteArray(), frame.byteArrayOffset() + position, length);
                position += length;
                if (!chunk.hasRemaining()) {
                    writer.accept(chunk.flip());
                    chunk.clear();
                }
            }
        }
        if (chunk.position() > 0) {
            writer.accept(chunk.flip());
        }
    }

    /// Write a segment to a new local file, and charge the file for it. This runs
    /// on a local IO thread and waits for nothing else, so whoever reserves disk
    /// space does that before. The caller deletes the file when this fails.
    ///
    /// @param writtenBytes gets the size of each write after it
    static void writeLocalFile(RunIdentity identity, SpilledSegment segment, List<Slice> pages, LocalSpillFile file, LongConsumer writtenBytes)
    {
        file.charge(segment.handle().diskBytes());
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            FileChannel channel = file.open(WRITE);
            closer.register(() -> file.close(channel));
            writeFrames(identity, segment, pages, chunk -> {
                int length = chunk.remaining();
                while (chunk.hasRemaining()) {
                    file.write(channel, chunk);
                }
                writtenBytes.accept(length);
            });
        }
    }

    /// Empty when the segment has no local file.
    static Optional<List<Slice>> readLocalFile(TieredRun run, long offset, int length)
    {
        Optional<PinnedRunInput> localInput = PinnedRunInput.open(run, offset + length);
        if (localInput.isEmpty()) {
            return Optional.empty();
        }
        try (PinnedRunInput input = localInput.get()) {
            return Optional.of(readPages(run, input, offset, length, length));
        }
    }

    /// @param maxReadBytes the most to ask `input` for at a time
    static List<Slice> readPages(TieredRun run, SpillRunInput input, long offset, int length, int maxReadBytes)
    {
        ByteBuffer frames = ByteBuffer.allocate(length);
        while (frames.position() < length) {
            frames.limit(frames.position() + min(length - frames.position(), maxReadBytes));
            input.read(offset + frames.position(), frames);
        }
        return frameCodec(run.identity()).readSerializedPages(frames.array(), offset, run.handle().maxFrameBytes());
    }

    static SpillFrameCodec frameCodec(RunIdentity identity)
    {
        return new SpillFrameCodec(identity.runId(), identity.encryptionKey());
    }

    /// Run a task that canceling the future does not stop. The future fails when
    /// the executor is shut down.
    static <T> ListenableFuture<T> submit(ListeningExecutorService executor, Callable<T> task)
    {
        try {
            return nonCancellationPropagating(executor.submit(task));
        }
        catch (RejectedExecutionException e) {
            return immediateFailedFuture(new TrinoException(SERVER_SHUTTING_DOWN, "Spill storage is shut down", e));
        }
    }

    static void deleteInBackground(TieredRun run, Executor executor)
    {
        Runnable delete = () -> {
            try {
                run.delete();
            }
            catch (RuntimeException e) {
                log.warn(e, "Failed to delete spill segment %s", run.handle().id());
            }
        };
        try {
            executor.execute(delete);
        }
        catch (RejectedExecutionException _) {
            // Shutting down, and nobody else would delete it.
            delete.run();
        }
    }
}
