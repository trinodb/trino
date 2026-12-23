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
package io.trino.execution.buffer;

import com.google.common.util.concurrent.ForwardingListenableFuture.SimpleForwardingListenableFuture;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.buffer.ExchangeStreamProducer.TaskOutput;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Serves exchange streams from a client buffer of an output buffer, for a task that can be failed.
 */
public final class TestingTaskOutput
        implements TaskOutput
{
    private final OutputBuffer buffer;
    private final OutputBufferId bufferId;
    private final AtomicBoolean failed = new AtomicBoolean();
    private final List<Runnable> listeners = new CopyOnWriteArrayList<>();
    private final AtomicBoolean holdNextFailureCheck = new AtomicBoolean();
    private final AtomicBoolean failAfterNextFailureCheck = new AtomicBoolean();
    private final AtomicBoolean cancelNextReadAfterSecondLook = new AtomicBoolean();
    private final CountDownLatch failureCheckHeld = new CountDownLatch(1);
    private final CountDownLatch failureCheckReleased = new CountDownLatch(1);

    public TestingTaskOutput(OutputBuffer buffer, OutputBufferId bufferId)
    {
        this.buffer = requireNonNull(buffer, "buffer is null");
        this.bufferId = requireNonNull(bufferId, "bufferId is null");
    }

    @Override
    public ListenableFuture<BufferResult> readAhead(long readerId, long sequenceId, long maxBytes)
    {
        ListenableFuture<BufferResult> read = buffer.readAhead(bufferId, readerId, sequenceId, maxBytes);
        if (cancelNextReadAfterSecondLook.compareAndSet(true, false)) {
            return new CancelledAfterSecondLook(read);
        }
        return read;
    }

    @Override
    public void acknowledge(long sequenceId)
    {
        buffer.acknowledge(bufferId, sequenceId);
    }

    @Override
    public void destroy()
    {
        buffer.destroy(bufferId);
    }

    @Override
    public boolean isTaskFailedOrFailing()
    {
        if (holdNextFailureCheck.compareAndSet(true, false)) {
            failureCheckHeld.countDown();
            awaitUninterruptibly(failureCheckReleased);
        }
        if (failAfterNextFailureCheck.compareAndSet(true, false)) {
            fail();
            buffer.setNoMorePages();
            return false;
        }
        return failed.get();
    }

    @Override
    public void addTaskStateChangeListener(Runnable listener)
    {
        listeners.add(listener);
    }

    void stateChanged()
    {
        listeners.forEach(Runnable::run);
    }

    public void fail()
    {
        failed.set(true);
        stateChanged();
    }

    /**
     * Holds the next check of the task state until {@link #releaseFailureCheck}, which holds the
     * writer of a stream after it saw the client's state, and before it acts on the task's.
     */
    void holdNextFailureCheck()
    {
        holdNextFailureCheck.set(true);
    }

    /**
     * Fails the task, and completes its buffer, right after the next check of the task state
     * finds it running, as when the last driver of a task fails while the task completes.
     */
    void failAfterNextFailureCheck()
    {
        failAfterNextFailureCheck.set(true);
    }

    /**
     * Cancels the next read right after the stream's second look at its state, as a newer stream
     * of the client would between two checks of the read; the first look, as the read is issued,
     * checks whether it is done at once, and the second is the stream's check of the read before
     * it takes the result.
     */
    void cancelNextReadAfterSecondLook()
    {
        cancelNextReadAfterSecondLook.set(true);
    }

    void awaitFailureCheckHeld()
            throws InterruptedException
    {
        assertThat(failureCheckHeld.await(10, SECONDS)).describedAs("failure check held").isTrue();
    }

    void releaseFailureCheck()
    {
        failureCheckReleased.countDown();
    }

    private static final class CancelledAfterSecondLook
            extends SimpleForwardingListenableFuture<BufferResult>
    {
        private final AtomicInteger looks = new AtomicInteger();

        private CancelledAfterSecondLook(ListenableFuture<BufferResult> read)
        {
            super(read);
        }

        @Override
        public boolean isDone()
        {
            return look(super.isDone());
        }

        @Override
        public boolean isCancelled()
        {
            return look(super.isCancelled());
        }

        // the look reports the state from before the cancel
        private boolean look(boolean state)
        {
            if (looks.incrementAndGet() == 2) {
                cancel(false);
            }
            return state;
        }
    }
}
