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
package io.trino.util;

import com.google.common.util.concurrent.ListeningExecutorService;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.trino.spi.VersionEmbedder;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletionService;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.concurrent.Threads.virtualThreadsNamed;
import static java.util.concurrent.Executors.newThreadPerTaskExecutor;

public final class Executors
{
    private static final ThreadFactory CONCURRENT_TASK_THREAD_FACTORY = virtualThreadsNamed("concurrent-task#v%s");

    private Executors() {}

    /**
     * Run the tasks on virtual threads, at most {@code maxConcurrency} at a time, and return once
     * every task has finished. Each task runs in the OpenTelemetry context of the caller.
     * <p>
     * If a task fails, the tasks that have not started are skipped, the running tasks are
     * interrupted, and the failure is rethrown once they all have stopped. If the calling thread is
     * interrupted, the tasks are stopped the same way and the interruption is rethrown. No task
     * outlives the call either way.
     */
    // Replace with StructuredTaskScope once it is no longer a preview API
    public static void runConcurrently(Collection<? extends Runnable> tasks, int maxConcurrency)
    {
        checkArgument(maxConcurrency > 0, "maxConcurrency must be positive");
        Context context = Context.current();
        Semaphore permits = new Semaphore(maxConcurrency);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        InterruptedException interrupted = null;
        try (ExecutorService executor = newThreadPerTaskExecutor(CONCURRENT_TASK_THREAD_FACTORY)) {
            for (Runnable task : tasks) {
                try {
                    permits.acquire();
                }
                catch (InterruptedException e) {
                    interrupted = e;
                    executor.shutdownNow();
                    break;
                }
                if (failure.get() != null) {
                    // the failed task has already stopped the other tasks
                    break;
                }
                try {
                    executor.execute(() -> {
                        try (Scope _ = context.makeCurrent()) {
                            task.run();
                        }
                        catch (Throwable t) {
                            if (failure.compareAndSet(null, t)) {
                                executor.shutdownNow();
                            }
                        }
                        finally {
                            permits.release();
                        }
                    });
                }
                catch (RejectedExecutionException _) {
                    // a task failed and shut down the executor after the check above
                    break;
                }
            }
            // closing the executor waits for the running tasks, and interrupts them if this thread is interrupted while waiting
        }

        if (interrupted != null || Thread.currentThread().isInterrupted()) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted", interrupted);
        }
        Throwable throwable = failure.get();
        if (throwable != null) {
            throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    /**
     * Run all tasks on executor returning as soon as all complete or any task fails.
     * Upon task execution failure, other tasks are cancelled and interrupted, but not waited
     * for.
     */
    public static <T> void executeUntilFailure(Executor executor, Collection<Callable<T>> tasks)
    {
        CompletionService<T> completionService = new ExecutorCompletionService<>(executor);
        List<Future<T>> futures = new ArrayList<>(tasks.size());
        for (Callable<T> task : tasks) {
            futures.add(completionService.submit(task));
        }
        try {
            for (int i = 0; i < futures.size(); i++) {
                getDone(take(completionService));
            }
        }
        catch (Exception failure) {
            try {
                futures.forEach(future -> future.cancel(true));
            }
            catch (RuntimeException e) {
                failure.addSuppressed(e);
            }
            throw failure;
        }
    }

    private static <T> Future<T> take(CompletionService<T> completionService)
    {
        try {
            return completionService.take();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted", e);
        }
    }

    public static ListeningExecutorService decorateWithVersion(ExecutorService executorService, VersionEmbedder versionEmbedder)
    {
        return decorateWithVersion(listeningDecorator(executorService), versionEmbedder);
    }

    public static ListeningExecutorService decorateWithVersion(ListeningExecutorService executorService, VersionEmbedder versionEmbedder)
    {
        return new DecoratingListeningExecutorService(
                executorService,
                new DecoratingListeningExecutorService.TaskDecorator()
                {
                    @Override
                    public Runnable decorate(Runnable command)
                    {
                        return versionEmbedder.embedVersion(command);
                    }

                    @Override
                    public <T> Callable<T> decorate(Callable<T> task)
                    {
                        return versionEmbedder.embedVersion(task);
                    }
                });
    }
}
