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

import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.spi.ErrorCodeSupplier;
import io.trino.spi.TrinoException;
import jakarta.annotation.Nullable;

import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/// A sealed run, and where its bytes are now:
///
/// - local: a file, and no object
/// - uploading: a file, and an upload that is queued or running. A failed
///   upload makes the run local again.
/// - pending: neither a file nor an object, but an upload that has the bytes in
///   memory. Small runs that are written remotely start here. The upload may
///   wait for other runs, until someone needs this one.
/// - tiered: a file and an object with the same bytes
/// - remote: only an object. Large runs that are written remotely and attached
///   runs start here. Evicting the file of a tiered run leads here, and so does
///   the upload of a pending one.
/// - lost: nothing, because the upload of a pending run failed for good. Every
///   use of the run fails with the cause.
/// - deleted, from any of the others
///
/// So a run never loses its file while it has no object. A local reader and
/// each step of an upload pin the file while they have it open. A pinned file is
/// not evicted, and if the run is deleted meanwhile, whoever drops the last pin
/// deletes the file. Someone who cannot pin the file anymore reads the object.
///
/// A run with an object holds one reference to it, which it releases when it is
/// deleted. The [RemoteObject] knows whether this worker owns the object, holds
/// its charge, and is shared by all runs whose bytes it has. An upload keeps
/// what it needs for a run itself, until the run takes the reference, and gives
/// it up when the run is deleted first.
///
/// The lock guards these states only. Each transition takes what has to be
/// deleted, released, or canceled out of the run under the lock, so only one
/// caller gets it, and acts on it after leaving the lock. No IO, no other lock,
/// and no spill context is ever used under the lock.
@ThreadSafe
final class TieredRun
{
    private static final long SKIPPED_UPLOAD_DELAY_NANOS = SECONDS.toNanos(1);

    private final RunIdentity identity;
    private final SpillRunHandle handle;
    private final long sealedNanos;

    @GuardedBy("this")
    private int objectIds;
    @GuardedBy("this")
    @Nullable
    private LocalSpillFile localFile;
    @GuardedBy("this")
    private int localPins;
    @GuardedBy("this")
    @Nullable
    private RunUploader.Member upload;
    @GuardedBy("this")
    private int uploadFailures;
    @GuardedBy("this")
    private long nextUploadNanos;
    @GuardedBy("this")
    @Nullable
    private RemoteLocation remote;
    @GuardedBy("this")
    @Nullable
    private Throwable lostCause;
    @GuardedBy("this")
    private boolean deleted;

    private TieredRun(RunIdentity identity, SpillRunHandle handle, long sealedNanos, @Nullable LocalSpillFile localFile, @Nullable RemoteLocation remote)
    {
        this.identity = requireNonNull(identity, "identity is null");
        this.handle = requireNonNull(handle, "handle is null");
        this.sealedNanos = sealedNanos;
        this.nextUploadNanos = sealedNanos;
        this.localFile = localFile;
        this.remote = remote;
    }

    static TieredRun local(RunIdentity identity, SpillRunHandle handle, long sealedNanos, LocalSpillFile localFile)
    {
        requireNonNull(localFile, "localFile is null");
        return new TieredRun(identity, handle, sealedNanos, localFile, null);
    }

    /// A run whose bytes are in memory. It must get its upload before anyone else sees it.
    static TieredRun pending(RunIdentity identity, SpillRunHandle handle, long sealedNanos)
    {
        return new TieredRun(identity, handle, sealedNanos, null, null);
    }

    /// Takes over a reference to the object.
    static TieredRun remote(RunIdentity identity, SpillRunHandle handle, long sealedNanos, RemoteLocation remote)
    {
        requireNonNull(remote, "remote is null");
        return new TieredRun(identity, handle, sealedNanos, null, remote);
    }

    RunIdentity identity()
    {
        return identity;
    }

    SpillRunHandle handle()
    {
        return handle;
    }

    long diskBytes()
    {
        return handle.diskBytes();
    }

    long sealedNanos()
    {
        return sealedNanos;
    }

    /// An id for the next object this run writes. Retries use new objects, so
    /// the deletion of a failed one cannot hit its successor.
    synchronized String nextObjectId()
    {
        int previous = objectIds++;
        if (previous == 0) {
            return identity.runId();
        }
        return identity.runId() + "-" + previous;
    }

    /// Keep the local file until [#unpinLocalFile]. Empty when there is none.
    synchronized Optional<LocalSpillFile> pinLocalFile()
    {
        if (deleted || localFile == null) {
            return Optional.empty();
        }
        localPins++;
        return Optional.of(localFile);
    }

    void unpinLocalFile()
    {
        LocalSpillFile unused = null;
        synchronized (this) {
            checkState(localPins > 0, "Local file is not pinned");
            localPins--;
            if (deleted && localPins == 0) {
                unused = localFile;
                localFile = null;
            }
        }
        if (unused != null) {
            unused.deleteQuietly();
        }
    }

    /// Empty while the run has no object. A run that has no local file either
    /// then has an upload to wait for. Throws when the run is deleted or lost.
    synchronized Optional<RemoteLocation> remoteLocation()
    {
        checkArgument(!deleted, "Spill run %s does not exist", handle.id());
        if (lostCause != null) {
            ErrorCodeSupplier errorCode = lostCause instanceof TrinoException failure ? failure::getErrorCode : GENERIC_INTERNAL_ERROR;
            throw new TrinoException(errorCode, "Spill run %s was lost, because it could not be written to remote storage".formatted(handle.id()), lostCause);
        }
        return Optional.ofNullable(remote);
    }

    synchronized boolean isRemote()
    {
        return localFile == null;
    }

    /// Whether the run is only on local disk, nobody reads it, and no recent
    /// upload of it failed or was skipped.
    synchronized boolean isWaitingForUpload(long nowNanos)
    {
        return !deleted && localFile != null && localPins == 0 && remote == null && upload == null && nowNanos - nextUploadNanos >= 0;
    }

    /// Whether the local file is on its way out.
    synchronized boolean isLocalFileUploading()
    {
        return localFile != null && upload != null;
    }

    synchronized boolean isTiered()
    {
        return !deleted && localFile != null && remote != null;
    }

    synchronized boolean isEvictable()
    {
        return isTiered() && localPins == 0;
    }

    synchronized Optional<RunUploader.Member> upload()
    {
        return Optional.ofNullable(upload);
    }

    /// Returns false when the run has an object already, or an upload, or nothing to upload anymore.
    synchronized boolean startUpload(RunUploader.Member upload)
    {
        if (deleted || lostCause != null || remote != null || this.upload != null) {
            return false;
        }
        this.upload = upload;
        return true;
    }

    /// Hand a reference to the committed object to the run. Returns false when
    /// the run was deleted, and the reference is still the caller's.
    synchronized boolean finishUpload(RunUploader.Member upload, RemoteLocation remote)
    {
        if (deleted) {
            return false;
        }
        verify(this.upload == upload, "Spill run has another upload");
        this.upload = null;
        this.remote = remote;
        return true;
    }

    /// End an upload that did not start copying.
    synchronized void cancelUpload(RunUploader.Member upload, Throwable cause)
    {
        if (this.upload == upload) {
            this.upload = null;
            if (localFile == null) {
                lostCause = cause;
            }
        }
    }

    /// End the upload of a local run that a remote spill limit has no room for.
    /// Whether there is room soon does not depend on how often this happens, so
    /// the wait stays short.
    synchronized void skipUpload(RunUploader.Member upload, long nowNanos)
    {
        if (this.upload == upload) {
            this.upload = null;
            nextUploadNanos = nowNanos + SKIPPED_UPLOAD_DELAY_NANOS;
        }
    }

    synchronized void failUpload(RunUploader.Member upload, Throwable cause, long nowNanos)
    {
        cancelUpload(upload, cause);
        uploadFailures++;
        nextUploadNanos = nowNanos + MILLISECONDS.toNanos(SpillObjectDeleter.retryDelayMillis(uploadFailures));
    }

    /// Delete the local file of a tiered run that nobody reads. Returns whether it did.
    boolean evict()
    {
        LocalSpillFile evicted;
        synchronized (this) {
            if (!isEvictable()) {
                return false;
            }
            evicted = localFile;
            localFile = null;
        }
        evicted.deleteQuietly();
        return true;
    }

    /// Leave the object, which the run must have, to the holder of the returned descriptor.
    SpillRunDescriptor publish()
    {
        RemoteLocation location = remoteLocation().orElseThrow(() -> new IllegalStateException("Spill run has no object"));
        RemoteObject object = location.object();
        // The run may have been deleted since, and its object with it.
        checkArgument(object.handOver(), "Spill run %s does not exist", handle.id());
        return new SpillRunDescriptor(
                identity.runId(),
                object.key(),
                location.offset(),
                object.length(),
                object.bundled(),
                handle.rowCount(),
                handle.uncompressedBytes(),
                handle.diskBytes(),
                handle.maxFrameBytes(),
                identity.compressionCodec(),
                wrappedBuffer(identity.encryptionKey().getEncoded()));
    }

    /// Never waits for the network: a running upload stops by itself, and the
    /// object is deleted in the background. Throws when the local file cannot
    /// be deleted, after everything is released.
    void delete()
    {
        LocalSpillFile file = null;
        RunUploader.Member canceled;
        RemoteLocation released;
        synchronized (this) {
            if (deleted) {
                return;
            }
            deleted = true;
            if (localPins == 0) {
                file = localFile;
                localFile = null;
            }
            canceled = upload;
            upload = null;
            released = remote;
            remote = null;
        }
        if (canceled != null) {
            canceled.cancel();
        }
        if (released != null) {
            released.object().release();
        }
        if (file != null) {
            file.delete();
        }
    }
}
