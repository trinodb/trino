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

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.TrinoException;
import jakarta.annotation.Nullable;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.SERVER_SHUTTING_DOWN;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.nio.file.StandardOpenOption.READ;
import static java.util.Objects.requireNonNull;

/// Copies sealed runs from local disk to remote storage, a fixed number of
/// objects at a time. An upload writes one object from its members, and every run
/// gets an upload of its own.
///
/// An upload never waits for memory: each worker uses one copy buffer and one
/// open output, so together the uploads take at most
/// `maxConcurrentUploads * (outputBufferBytes + COPY_BUFFER_BYTES)`.
///
/// Uploads that someone waits for and uploads that only free local disk take
/// turns, or a stream of the first would let the disk fill up. The second are
/// often large, so while others wait, a worker takes another one only while fewer
/// than half of the workers, or none at all, are busy with them. When nothing else
/// waits, they may take all workers.
///
/// Every member ends in one place. Either its run takes a reference to the
/// object, or the member gives up what it holds. A member that is deleted before
/// it is copied gives everything up at once.
///
/// The lock guards the queues, and which member is being copied. It is never held
/// together with the lock of a run.
@ThreadSafe
final class RunUploader
{
    private static final Logger log = Logger.get(RunUploader.class);

    private static final int COPY_BUFFER_BYTES = 1024 * 1024;

    private final RemoteObjectWriter.Factory objects;
    private final RemoteSpillTracker tracker;
    private final int maxConcurrentUploads;
    private final Executor executor;
    private final Ticker ticker;
    private final TieredSpillStats stats;

    // Someone waits for these.
    @GuardedBy("this")
    private final Queue<Upload> awaited = new ArrayDeque<>();
    @GuardedBy("this")
    private final Queue<Upload> background = new ArrayDeque<>();
    // Background uploads that a worker has taken and not ended.
    @GuardedBy("this")
    private int runningBackground;
    @GuardedBy("this")
    private boolean lastTakenIsBackground;
    @GuardedBy("this")
    private int workers;
    private volatile boolean stopped;

    /// Uploads block the threads of `executor`.
    RunUploader(RemoteObjectWriter.Factory objects, RemoteSpillTracker tracker, int maxConcurrentUploads, Executor executor, Ticker ticker, TieredSpillStats stats)
    {
        this.objects = requireNonNull(objects, "objects is null");
        this.tracker = requireNonNull(tracker, "tracker is null");
        checkArgument(maxConcurrentUploads > 0, "maxConcurrentUploads must be positive: %s", maxConcurrentUploads);
        this.maxConcurrentUploads = maxConcurrentUploads;
        this.executor = requireNonNull(executor, "executor is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.stats = requireNonNull(stats, "stats is null");
    }

    /// Upload runs that nobody waits for, in order until they add up to
    /// `targetBytes`, and return how many bytes that is. Skips a run that is not
    /// local anymore, is being uploaded, or would pass a remote spill limit.
    long uploadInBackground(Iterable<TieredRun> runs, long targetBytes)
    {
        List<Member> started = new ArrayList<>();
        long startedBytes = 0;
        TrinoException overLimit = null;
        try {
            for (TieredRun run : runs) {
                if (startedBytes >= targetBytes) {
                    break;
                }
                Member member = new Member(run);
                if (!run.startUpload(member)) {
                    continue;
                }
                started.add(member);
                if (!member.charge.tryAdd(run.diskBytes())) {
                    if (overLimit == null) {
                        // At the limit this happens to many runs in every pass, so they share the exception.
                        overLimit = new TrinoException(GENERIC_INTERNAL_ERROR, "Spill upload skipped, because it would pass the remote spill limit");
                    }
                    run.skipUpload(member, ticker.read());
                    end(member, overLimit);
                    started.removeLast();
                    stats.recordSkippedUpload();
                    continue;
                }
                startedBytes += run.diskBytes();
            }
        }
        catch (Throwable e) {
            started.forEach(member -> cancelUnstarted(member, e));
            throw e;
        }
        enqueue(started, false);
        return startedBytes;
    }

    /// Upload runs that the caller is about to wait for, or join the uploads
    /// under way. Returns nothing for a run that changed meanwhile, so look at it
    /// again. Throws when the runs would pass a remote spill limit, and then
    /// starts none of them.
    List<Member> uploadNow(Collection<TieredRun> runs)
    {
        ImmutableList.Builder<Member> members = ImmutableList.builder();
        List<Member> started = new ArrayList<>();
        try {
            for (TieredRun run : runs) {
                Optional<Member> current = run.upload();
                if (current.isPresent()) {
                    members.add(current.get());
                    continue;
                }
                Member member = new Member(run);
                // Register with the run before charging, so that two callers never charge for the same run.
                if (run.startUpload(member)) {
                    started.add(member);
                    members.add(member);
                    member.charge.add(run.diskBytes());
                }
            }
        }
        catch (Throwable e) {
            started.forEach(member -> cancelUnstarted(member, e));
            throw e;
        }
        enqueue(started, true);
        List<Member> joined = members.build();
        joined.forEach(this::expedite);
        return joined;
    }

    /// Someone waits for the upload, so do not leave it in the background.
    private void expedite(Member member)
    {
        synchronized (this) {
            member.isAwaited = true;
            // Whoever started the upload may not have queued it yet.
            if (member.upload != null && background.remove(member.upload)) {
                awaited.add(member.upload);
            }
        }
    }

    /// Fail uploads that no worker has taken, and have running ones stop at their next chunk.
    void stop()
    {
        ImmutableList.Builder<Member> unstarted = ImmutableList.builder();
        synchronized (this) {
            stopped = true;
            for (Collection<Upload> uploads : ImmutableList.<Collection<Upload>>of(awaited, background)) {
                uploads.forEach(upload -> unstarted.addAll(upload.members));
                uploads.clear();
            }
        }
        unstarted.build().forEach(member -> cancelUnstarted(member, shuttingDown()));
    }

    private void enqueue(List<Member> members, boolean isAwaited)
    {
        ImmutableList.Builder<Member> rejected = ImmutableList.builder();
        int newWorkers = 0;
        synchronized (this) {
            for (Member member : members) {
                // The run may have been deleted since it accepted the upload. From here on, that finds the upload.
                if (stopped || member.canceled) {
                    rejected.add(member);
                    continue;
                }
                member.isAwaited |= isAwaited;
                Upload upload = new Upload();
                upload.add(member);
                newWorkers += enqueue(upload);
            }
        }
        rejected.build().forEach(member -> cancelUnstarted(member, notUploading(member)));
        startWorkers(newWorkers);
    }

    /// Returns the number of workers to start after leaving the lock.
    @GuardedBy("this")
    private int enqueue(Upload upload)
    {
        if (upload.members.stream().anyMatch(member -> member.isAwaited)) {
            awaited.add(upload);
        }
        else {
            background.add(upload);
        }
        if (workers == maxConcurrentUploads) {
            return 0;
        }
        workers++;
        return 1;
    }

    private void startWorkers(int count)
    {
        try {
            for (int i = 0; i < count; i++) {
                executor.execute(this::runUploads);
            }
        }
        catch (RejectedExecutionException _) {
            // The executor is shut down, so no upload can run anymore.
            stop();
        }
    }

    private void cancel(Member member)
    {
        boolean unused;
        synchronized (this) {
            member.canceled = true;
            // Whoever started the upload but did not queue it yet, or is copying the run, finds out next.
            unused = member.upload != null && !member.isCopying;
            if (member.upload != null) {
                Upload upload = member.upload;
                upload.remove(member);
                if (upload.members.isEmpty()) {
                    awaited.remove(upload);
                    background.remove(upload);
                }
            }
        }
        if (unused) {
            end(member, notUploading(member));
        }
    }

    private void runUploads()
    {
        for (Optional<TakenUpload> upload = nextUpload(); upload.isPresent(); upload = nextUpload()) {
            try {
                upload(upload.get().members());
            }
            finally {
                if (upload.get().isBackground()) {
                    synchronized (this) {
                        runningBackground--;
                    }
                }
            }
        }
    }

    /// Empty when the worker should end.
    private synchronized Optional<TakenUpload> nextUpload()
    {
        boolean isBackground = awaited.isEmpty()
                || (!background.isEmpty() && !lastTakenIsBackground && runningBackground < max(1, maxConcurrentUploads / 2));
        Upload upload = isBackground ? background.poll() : awaited.poll();
        if (upload == null) {
            workers--;
            return Optional.empty();
        }
        lastTakenIsBackground = isBackground;
        if (isBackground) {
            runningBackground++;
        }
        return Optional.of(new TakenUpload(ImmutableList.copyOf(upload.members), isBackground));
    }

    /// Write one object.
    private void upload(List<Member> members)
    {
        TieredRun first = members.getFirst().run;
        RemoteObjectWriter writer = objects.create(first.identity().queryId(), first.nextObjectId());
        List<Member> remaining = new ArrayList<>(members);
        Map<Member, Long> offsets = new LinkedHashMap<>();
        RemoteObject object;
        try {
            for (Member member : members) {
                long offset = writer.writtenBytes();
                if (copy(member, writer)) {
                    offsets.put(member, offset);
                }
                else {
                    remaining.remove(member);
                }
            }
            // Those that are deleted by now need no reference.
            offsets.keySet().removeIf(member -> member.canceled);
            if (offsets.isEmpty()) {
                writer.abandon();
                return;
            }
            checkNotStopped();
            object = writer.commit(offsets.size());
        }
        catch (Throwable e) {
            writer.abandon();
            if (!stopped) {
                log.warn(e, "Failed to upload spill runs %s", remaining);
            }
            remaining.forEach(member -> fail(member, e));
            return;
        }
        offsets.forEach((member, offset) -> {
            if (member.run.finishUpload(member, new RemoteLocation(object, offset))) {
                end(member, null);
            }
            else {
                object.release();
                end(member, notUploading(member));
            }
        });
    }

    /// Returns false when the member drops out, because its run was deleted or its file cannot be read.
    private boolean copy(Member member, RemoteObjectWriter writer)
    {
        synchronized (this) {
            if (member.canceled) {
                return false;
            }
            member.isCopying = true;
        }
        try {
            return copyLocalFile(member, writer);
        }
        finally {
            boolean canceled;
            synchronized (this) {
                member.isCopying = false;
                canceled = member.canceled;
            }
            if (canceled) {
                end(member, notUploading(member));
            }
        }
    }

    private boolean copyLocalFile(Member member, RemoteObjectWriter writer)
    {
        long size = member.run.diskBytes();
        byte[] buffer = new byte[toIntExact(min(COPY_BUFFER_BYTES, size))];
        long position = 0;
        while (position < size) {
            checkNotStopped();
            int length = toIntExact(min(buffer.length, size - position));
            try {
                if (!readLocalFile(member, position, ByteBuffer.wrap(buffer, 0, length))) {
                    return false;
                }
            }
            catch (RuntimeException e) {
                log.warn(e, "Failed to read spill run %s to upload it", member);
                fail(member, e);
                return false;
            }
            write(member, writer, buffer, length);
            position += length;
        }
        return true;
    }

    /// Opens the file for each chunk, so a run deleted while the upload waits
    /// for the network gives up its disk space at once. Returns false when the
    /// run is deleted.
    private static boolean readLocalFile(Member member, long position, ByteBuffer destination)
    {
        Optional<LocalSpillFile> file = member.run.pinLocalFile();
        if (file.isEmpty()) {
            return false;
        }
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(member.run::unpinLocalFile);
            FileChannel channel = file.get().open(READ);
            closer.register(() -> file.get().close(channel));
            file.get().readFully(channel, position, destination);
        }
        return true;
    }

    private static void write(Member member, RemoteObjectWriter writer, byte[] bytes, int length)
    {
        member.charge.moveTo(writer.charge(), length);
        writer.write(bytes, 0, length);
    }

    private void checkNotStopped()
    {
        if (stopped) {
            throw shuttingDown();
        }
    }

    /// End an upload that no worker has seen.
    private void cancelUnstarted(Member member, Throwable reason)
    {
        member.run.cancelUpload(member);
        end(member, reason);
    }

    private void fail(Member member, Throwable failure)
    {
        member.run.failUpload(member, ticker.read());
        end(member, failure);
    }

    /// Give up all that the member still holds. Not while it is being copied,
    /// but whoever deletes the run and the worker may both get here.
    private void end(Member member, @Nullable Throwable failure)
    {
        member.charge.close();
        if (failure == null) {
            member.done.set(null);
        }
        else {
            member.done.setException(failure);
        }
    }

    private TrinoException notUploading(Member member)
    {
        if (stopped) {
            return shuttingDown();
        }
        return new TrinoException(GENERIC_INTERNAL_ERROR, "Spill run %s was deleted during its upload".formatted(member));
    }

    private static TrinoException shuttingDown()
    {
        return new TrinoException(SERVER_SHUTTING_DOWN, "Spill storage is shut down");
    }

    /// An upload that no worker has taken yet. After that the worker has its own
    /// list of the members.
    private static final class Upload
    {
        private final List<Member> members = new ArrayList<>();

        private void add(Member member)
        {
            member.upload = this;
            members.add(member);
        }

        private void remove(Member member)
        {
            members.remove(member);
        }
    }

    private record TakenUpload(List<Member> members, boolean isBackground) {}

    /// The upload of one run.
    final class Member
    {
        private final TieredRun run;
        private final RemoteSpillTracker.Charge charge;
        private final SettableFuture<Void> done = SettableFuture.create();
        // Null until the member is in a queue.
        @GuardedBy("RunUploader.this")
        @Nullable
        private Upload upload;
        @GuardedBy("RunUploader.this")
        private boolean isAwaited;
        // While this is set, only the worker uses the bytes and the charge.
        @GuardedBy("RunUploader.this")
        private boolean isCopying;
        private volatile boolean canceled;

        private Member(TieredRun run)
        {
            this.run = requireNonNull(run, "run is null");
            this.charge = tracker.newCharge(run.identity().queryId());
        }

        /// Completes once the run has the object, or the member has given up everything.
        ListenableFuture<Void> done()
        {
            return done;
        }

        /// The run was deleted. Never waits for a running upload.
        void cancel()
        {
            RunUploader.this.cancel(this);
        }

        @Override
        public String toString()
        {
            return run.handle().id();
        }
    }
}
