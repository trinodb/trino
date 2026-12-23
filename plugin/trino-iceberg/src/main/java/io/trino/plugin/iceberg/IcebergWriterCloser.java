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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.trino.plugin.hive.RollbackAction;
import io.trino.plugin.iceberg.IcebergPageSink.CommittedWriter;
import io.trino.plugin.iceberg.IcebergPageSink.WriteContext;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.util.concurrent.Uninterruptibles.getUninterruptibly;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;

/**
 * Owns writer close execution, cancellation, and rollback lifecycle for {@link IcebergPageSink}.
 *
 * <p>Ownership and locking protocol:
 * <ul>
 *   <li>All transitions between {@link #activeClosingWriters}, {@link #rollbackActions}, and
 *       {@link #sinkAborted} happen under {@link #rollbackLock}.</li>
 *   <li>Each asynchronous close starts unclaimed as a {@link ClosingWriter} holding a pending
 *       {@link WriteContext} and an initial rollback action of {@code writeContext::rollback}.
 *       It is registered in {@link #activeClosingWriters} under {@link #rollbackLock} before
 *       submission, unless {@link #sinkAborted} or {@link #aborted} is already set.</li>
 *   <li>At most one side claims the pending writer:
 *     <ul>
 *       <li>The close task claims it via {@link ClosingWriter#claimForClose()}, clearing the
 *           pending {@code WriteContext} reference immediately. Once {@code writerCommitter}
 *           succeeds (commit, metrics, validation, and commit-task creation), the task installs
 *           the lightweight post-commit rollback action via
 *           {@link ClosingWriter#setCommittedRollback(RollbackAction)}. If any step fails, the
 *           full {@code writeContext::rollback} remains installed.</li>
 *       <li>{@link #abort(List)} or a failing sibling close claims unstarted writers via
 *           {@link ClosingWriter#claimForAbort()}, clearing references held by queued runnables
 *           and completing their futures immediately without waiting for the executor queue.</li>
 *     </ul>
 *   </li>
 *   <li>When a claimed close finishes (successfully or with an error), it removes itself from
 *       {@link #activeClosingWriters} and takes its rollback action under {@link #rollbackLock}.
 *       If {@link #sinkAborted} is false, the action moves to {@link #rollbackActions}; if
 *       {@link #abort(List)} already set {@link #sinkAborted} (and returned without waiting),
 *       the close task runs the rollback itself.</li>
 * </ul>
 */
final class IcebergWriterCloser
{
    private static final Logger LOG = Logger.get(IcebergWriterCloser.class);

    private final Executor writerCloseExecutor;
    private final Function<WriteContext, CommittedWriter> writerCommitter;
    private final Object rollbackLock = new Object();
    @GuardedBy("rollbackLock")
    private final List<RollbackAction> rollbackActions = new ArrayList<>();
    @GuardedBy("rollbackLock")
    private final List<ClosingWriter> activeClosingWriters = new ArrayList<>();
    @GuardedBy("rollbackLock")
    private boolean sinkAborted;
    private final AtomicBoolean aborted = new AtomicBoolean();

    IcebergWriterCloser(Executor writerCloseExecutor, Function<WriteContext, CommittedWriter> writerCommitter)
    {
        this.writerCloseExecutor = requireNonNull(writerCloseExecutor, "writerCloseExecutor is null");
        this.writerCommitter = requireNonNull(writerCommitter, "writerCommitter is null");
    }

    Slice closeSynchronously(WriteContext writeContext)
    {
        RollbackAction deferredRollback = null;
        try {
            CommittedWriter committed = writerCommitter.apply(writeContext);
            synchronized (rollbackLock) {
                if (sinkAborted) {
                    deferredRollback = committed.rollbackAction();
                }
                else {
                    rollbackActions.add(committed.rollbackAction());
                }
            }
            if (deferredRollback != null) {
                runRollbackQuietly(deferredRollback);
            }
            return committed.commitTask();
        }
        catch (Throwable t) {
            synchronized (rollbackLock) {
                if (sinkAborted) {
                    deferredRollback = writeContext::rollback;
                }
                else {
                    rollbackActions.add(writeContext::rollback);
                }
            }
            if (deferredRollback != null) {
                runRollbackQuietly(deferredRollback);
            }
            throw t;
        }
    }

    CompletableFuture<Collection<Slice>> finish(Collection<Slice> alreadyCommittedTasks, List<WriteContext> openWriters)
    {
        if (aborted.get()) {
            List<RollbackAction> deferredRollbacks = new ArrayList<>();
            synchronized (rollbackLock) {
                for (WriteContext writeContext : openWriters) {
                    if (sinkAborted) {
                        deferredRollbacks.add(writeContext::rollback);
                    }
                    else {
                        rollbackActions.add(writeContext::rollback);
                    }
                }
            }
            deferredRollbacks.forEach(IcebergWriterCloser::runRollbackQuietly);
            return failedFuture(new CompletionException(new CancellationException("Page sink aborted")));
        }

        List<ClosingWriter> closingWriters = new ArrayList<>(openWriters.size());
        for (WriteContext writeContext : openWriters) {
            closingWriters.add(startClose(writeContext));
        }

        ImmutableList.Builder<Slice> allTasks = ImmutableList.builderWithExpectedSize(alreadyCommittedTasks.size() + closingWriters.size());
        allTasks.addAll(alreadyCommittedTasks);
        if (closingWriters.isEmpty()) {
            return completedFuture(allTasks.build());
        }

        return CompletableFuture.allOf(toFutureArray(closingWriters)).handle((_, _) -> {
            drainClosingWriters(closingWriters, allTasks::add);
            if (aborted.get()) {
                throw new CancellationException("Page sink aborted");
            }
            return allTasks.build();
        });
    }

    void abort(List<WriteContext> openWriters)
    {
        aborted.set(true);

        List<RollbackAction> actions = new ArrayList<>();
        synchronized (rollbackLock) {
            sinkAborted = true;
            for (ClosingWriter closingWriter : activeClosingWriters) {
                RollbackAction rollbackAction = closingWriter.claimForAbort();
                if (rollbackAction != null) {
                    actions.add(rollbackAction);
                }
                else {
                    // Already claimed by a close task; unblock finish() immediately while
                    // the close task runs its own rollback once it sees sinkAborted.
                    closingWriter.future().complete(null);
                }
            }
            activeClosingWriters.clear();
            actions.addAll(rollbackActions);
            rollbackActions.clear();
        }

        for (WriteContext writeContext : openWriters) {
            actions.add(writeContext::rollback);
        }

        RuntimeException error = null;
        for (RollbackAction rollbackAction : actions) {
            try {
                rollbackAction.run();
            }
            catch (Throwable t) {
                if (error == null) {
                    error = new RuntimeException("Exception during rollback");
                }
                error.addSuppressed(t);
            }
        }
        if (error != null) {
            throw error;
        }
    }

    private ClosingWriter startClose(WriteContext writeContext)
    {
        ClosingWriter closingWriter = new ClosingWriter(writeContext);
        RollbackAction immediateRollback = null;
        boolean skipSubmit = false;
        synchronized (rollbackLock) {
            if (sinkAborted) {
                immediateRollback = closingWriter.claimForAbort();
                skipSubmit = true;
            }
            else if (aborted.get()) {
                RollbackAction rollbackAction = closingWriter.claimForAbort();
                if (rollbackAction != null) {
                    rollbackActions.add(rollbackAction);
                }
                skipSubmit = true;
            }
            else {
                activeClosingWriters.add(closingWriter);
            }
        }
        if (immediateRollback != null) {
            runRollbackQuietly(immediateRollback);
        }
        if (skipSubmit) {
            return closingWriter;
        }

        try {
            writerCloseExecutor.execute(() -> runClose(closingWriter));
        }
        catch (Throwable t) {
            aborted.set(true);
            finishFailedClose(closingWriter).forEach(IcebergWriterCloser::runRollbackQuietly);
            closingWriter.future().completeExceptionally(t);
        }
        return closingWriter;
    }

    private void runClose(ClosingWriter closingWriter)
    {
        if (aborted.get()) {
            RollbackAction deferredRollback = null;
            synchronized (rollbackLock) {
                RollbackAction claimedRollback = closingWriter.claimForAbort();
                if (claimedRollback != null) {
                    activeClosingWriters.remove(closingWriter);
                    if (sinkAborted) {
                        deferredRollback = claimedRollback;
                    }
                    else {
                        rollbackActions.add(claimedRollback);
                    }
                }
            }
            if (deferredRollback != null) {
                runRollbackQuietly(deferredRollback);
            }
            closingWriter.future().complete(null);
            return;
        }

        WriteContext claimed = closingWriter.claimForClose();
        if (claimed == null) {
            closingWriter.future().complete(null);
            return;
        }

        try {
            CommittedWriter committed = writerCommitter.apply(claimed);
            closingWriter.setCommittedRollback(committed.rollbackAction());
            RollbackAction deferredRollback = finishClose(closingWriter);
            if (deferredRollback != null) {
                runRollbackQuietly(deferredRollback);
                closingWriter.future().complete(null);
                return;
            }
            closingWriter.future().complete(committed.commitTask());
        }
        catch (Throwable t) {
            aborted.set(true);
            finishFailedClose(closingWriter).forEach(IcebergWriterCloser::runRollbackQuietly);
            closingWriter.future().completeExceptionally(t);
        }
    }

    @Nullable
    private RollbackAction finishClose(ClosingWriter closingWriter)
    {
        synchronized (rollbackLock) {
            activeClosingWriters.remove(closingWriter);
            RollbackAction rollbackAction = closingWriter.takeRollbackAction();
            if (rollbackAction == null) {
                return null;
            }
            if (sinkAborted) {
                return rollbackAction;
            }
            rollbackActions.add(rollbackAction);
            return null;
        }
    }

    private List<RollbackAction> finishFailedClose(ClosingWriter closingWriter)
    {
        List<RollbackAction> deferredRollbacks = new ArrayList<>();
        synchronized (rollbackLock) {
            aborted.set(true);
            activeClosingWriters.remove(closingWriter);
            RollbackAction ownRollback = closingWriter.takeRollbackAction();
            if (ownRollback != null) {
                if (sinkAborted) {
                    deferredRollbacks.add(ownRollback);
                }
                else {
                    rollbackActions.add(ownRollback);
                }
            }
            Iterator<ClosingWriter> iterator = activeClosingWriters.iterator();
            while (iterator.hasNext()) {
                ClosingWriter pending = iterator.next();
                RollbackAction pendingRollback = pending.claimForAbort();
                if (pendingRollback != null) {
                    iterator.remove();
                    if (sinkAborted) {
                        deferredRollbacks.add(pendingRollback);
                    }
                    else {
                        rollbackActions.add(pendingRollback);
                    }
                }
            }
        }
        return deferredRollbacks;
    }

    private static void drainClosingWriters(List<ClosingWriter> closingWriters, Consumer<Slice> taskConsumer)
    {
        Throwable failure = null;
        for (ClosingWriter closingWriter : closingWriters) {
            try {
                Slice task = getUninterruptibly(closingWriter.future());
                if (task != null) {
                    taskConsumer.accept(task);
                }
            }
            catch (ExecutionException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                failure = combineThrowable(failure, cause);
            }
            catch (CancellationException e) {
                failure = combineThrowable(failure, e);
            }
        }
        if (failure != null) {
            throwIfUnchecked(failure);
            throw new RuntimeException(failure);
        }
    }

    private static CompletableFuture<?>[] toFutureArray(List<ClosingWriter> closingWriters)
    {
        return closingWriters.stream()
                .map(ClosingWriter::future)
                .toArray(CompletableFuture[]::new);
    }

    private static void runRollbackQuietly(RollbackAction rollbackAction)
    {
        try {
            rollbackAction.run();
        }
        catch (Throwable t) {
            LOG.warn(t, "Error rolling back writer after sink abort");
        }
    }

    private static Throwable combineThrowable(@Nullable Throwable existing, Throwable next)
    {
        if (existing == null) {
            return next;
        }
        existing.addSuppressed(next);
        return existing;
    }

    private static final class ClosingWriter
    {
        private final CompletableFuture<Slice> future = new CompletableFuture<>();
        private final AtomicReference<WriteContext> pendingWriteContext;
        private final AtomicReference<RollbackAction> rollbackAction;

        private ClosingWriter(WriteContext writeContext)
        {
            requireNonNull(writeContext, "writeContext is null");
            this.pendingWriteContext = new AtomicReference<>(writeContext);
            this.rollbackAction = new AtomicReference<>(writeContext::rollback);
        }

        CompletableFuture<Slice> future()
        {
            return future;
        }

        @Nullable
        WriteContext claimForClose()
        {
            return pendingWriteContext.getAndSet(null);
        }

        @Nullable
        RollbackAction claimForAbort()
        {
            WriteContext writeContext = pendingWriteContext.getAndSet(null);
            if (writeContext == null) {
                return null;
            }
            rollbackAction.set(null);
            future.complete(null);
            return writeContext::rollback;
        }

        void setCommittedRollback(RollbackAction committedRollback)
        {
            rollbackAction.set(requireNonNull(committedRollback, "committedRollback is null"));
        }

        @Nullable
        RollbackAction takeRollbackAction()
        {
            pendingWriteContext.set(null);
            return rollbackAction.getAndSet(null);
        }
    }
}
