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
package io.trino.operator;

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.trino.execution.TaskId;

import java.io.Closeable;
import java.util.List;

public interface DirectExchangeBuffer
        extends Closeable
{
    /**
     * This method may be called by multiple independent client concurrently.
     * Implementations must ensure the cancellation of a future by one of the clients
     * doesn't cancel futures obtained by other clients.
     * An added page may complete only one of the pending futures, so a client must keep its future
     * until it is done, instead of asking for another one.
     */
    ListenableFuture<Void> isBlocked();

    Slice pollPage();

    /**
     * @return true if adding the task dropped buffered pages, changing the retained size
     */
    boolean addTask(TaskId taskId);

    void addPages(TaskId taskId, List<Slice> pages);

    void taskFinished(TaskId taskId);

    void taskFailed(TaskId taskId, Throwable t);

    void noMoreTasks();

    boolean isFinished();

    boolean isFailed();

    /**
     * Throw the stored poll failure without consuming a page or registering a waiter.
     */
    void throwIfFailed();

    long getRemainingCapacityInBytes();

    long getRetainedSizeInBytes();

    long getMaxRetainedSizeInBytes();

    int getBufferedPageCount();

    long getSpilledBytes();

    int getSpilledPageCount();

    @Override
    void close();
}
