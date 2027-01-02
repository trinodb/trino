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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.spi.spill.SpillObjectInput;
import io.trino.spi.spill.SpillObjectOutput;
import io.trino.spi.spill.SpillObjectStore;

import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/// An object store in memory that holds or fails operations on request, and
/// rejects what the engine must never do: read an object that is not committed
/// or was deleted, use a key twice, or write to a closed output.
public final class TestingSpillObjectStore
        implements SpillObjectStore
{
    public enum Operation
    {
        CREATE,
        WRITE,
        COMMIT,
        /// After the object exists, but before the engine knows.
        COMMITTED,
        ABORT,
        READ,
        CLOSE_INPUT,
        DELETE,
    }

    record Read(String key, long offset, int length) {}

    private volatile boolean loaded = true;
    private volatile Runnable onShutdown = () -> {};
    private volatile long outputBufferBytes;
    private volatile int inputBufferFactor;

    @GuardedBy("this")
    private final Map<String, byte[]> objects = new HashMap<>();
    @GuardedBy("this")
    private final Set<String> usedKeys = new LinkedHashSet<>();
    @GuardedBy("this")
    private final Set<String> openOutputs = new HashSet<>();
    @GuardedBy("this")
    private final List<Read> reads = new ArrayList<>();
    @GuardedBy("this")
    private final Set<String> deletedKeys = new HashSet<>();
    @GuardedBy("this")
    private final List<Integer> deleteRequests = new ArrayList<>();
    @GuardedBy("this")
    private final Map<Operation, Integer> failures = new EnumMap<>(Operation.class);
    @GuardedBy("this")
    private final Map<Operation, Hold> holds = new EnumMap<>(Operation.class);

    public TestingSpillObjectStore(long outputBufferBytes)
    {
        this.outputBufferBytes = outputBufferBytes;
    }

    /// Until the store is loaded, the engine must not call it.
    void setLoaded(boolean loaded)
    {
        this.loaded = loaded;
    }

    void setOutputBufferBytes(long outputBufferBytes)
    {
        this.outputBufferBytes = outputBufferBytes;
    }

    void setInputBufferFactor(int inputBufferFactor)
    {
        this.inputBufferFactor = inputBufferFactor;
    }

    /// Run this when the store is shut down.
    void onShutdown(Runnable onShutdown)
    {
        this.onShutdown = onShutdown;
    }

    /// Fail this many of the next calls.
    synchronized void fail(Operation operation, int calls)
    {
        failures.put(operation, calls);
    }

    /// Hold calls of the operation until released.
    public synchronized Hold hold(Operation operation)
    {
        return holdAfter(operation, 0);
    }

    /// Let this many calls of the operation pass, and hold the later ones until released.
    public synchronized Hold holdAfter(Operation operation, int calls)
    {
        return hold(new Hold(operation, calls, false));
    }

    /// Hold only the next call of the operation until released.
    synchronized Hold holdNext(Operation operation)
    {
        return hold(new Hold(operation, 0, true));
    }

    @GuardedBy("this")
    private Hold hold(Hold hold)
    {
        checkState(holds.putIfAbsent(hold.operation, hold) == null, "%s is already held", hold.operation);
        return hold;
    }

    public synchronized Map<String, byte[]> objects()
    {
        return ImmutableMap.copyOf(objects);
    }

    /// Change one byte of an object.
    synchronized void damage(String key, int position)
    {
        byte[] object = objects.get(key).clone();
        object[position]++;
        objects.put(key, object);
    }

    /// Outputs that were neither committed nor aborted.
    synchronized Set<String> openOutputs()
    {
        return ImmutableSet.copyOf(openOutputs);
    }

    /// Every key ever used, in order.
    public synchronized Set<String> usedKeys()
    {
        return ImmutableSet.copyOf(usedKeys);
    }

    synchronized List<Read> reads()
    {
        return ImmutableList.copyOf(reads);
    }

    /// Every key whose deletion was asked for, whether it existed or not.
    synchronized Set<String> deletedKeys()
    {
        return ImmutableSet.copyOf(deletedKeys);
    }

    /// The number of keys in each delete request so far.
    synchronized List<Integer> deleteRequests()
    {
        return ImmutableList.copyOf(deleteRequests);
    }

    @Override
    public SpillObjectOutput createObject(String key)
            throws IOException
    {
        start(Operation.CREATE);
        synchronized (this) {
            checkState(usedKeys.add(key), "Key %s was used before", key);
            openOutputs.add(key);
        }
        return new TestingOutput(key);
    }

    @Override
    public SpillObjectInput openObject(String key, long length)
    {
        return new SpillObjectInput()
        {
            private boolean closed;

            @Override
            public void readFully(long position, byte[] buffer, int offset, int readLength)
                    throws IOException
            {
                checkState(!closed, "Input is closed");
                synchronized (TestingSpillObjectStore.this) {
                    reads.add(new Read(key, position, readLength));
                }
                start(Operation.READ);
                byte[] object = findObject(key);
                assertThat(length).describedAs("length of %s", key).isEqualTo(object.length);
                assertThat(position + readLength).describedAs("end of read").isLessThanOrEqualTo(length);
                System.arraycopy(object, toIntExact(position), buffer, offset, readLength);
            }

            @Override
            public void close()
                    throws IOException
            {
                closed = true;
                failOnRequest(Operation.CLOSE_INPUT);
            }
        };
    }

    @Override
    public void deleteObjects(Collection<String> keys)
            throws IOException
    {
        synchronized (this) {
            deleteRequests.add(keys.size());
        }
        start(Operation.DELETE);
        synchronized (this) {
            for (String key : keys) {
                checkState(!openOutputs.contains(key), "Object %s is deleted while it is written", key);
                objects.remove(key);
                deletedKeys.add(key);
            }
        }
    }

    @Override
    public long outputBufferBytes()
    {
        checkState(loaded, "Store is not loaded");
        return outputBufferBytes;
    }

    @Override
    public int inputBufferFactor()
    {
        checkState(loaded, "Store is not loaded");
        return inputBufferFactor;
    }

    @Override
    public void shutdown()
    {
        onShutdown.run();
    }

    private synchronized byte[] findObject(String key)
            throws IOException
    {
        byte[] object = objects.get(key);
        if (object == null) {
            throw new FileNotFoundException("Object %s is not committed, or was deleted".formatted(key));
        }
        return object;
    }

    private void start(Operation operation)
            throws IOException
    {
        checkState(loaded, "Store is not loaded");
        // Tests run only remote IO on virtual threads.
        checkState(Thread.currentThread().isVirtual(), "%s blocks a thread that is not for remote IO", operation);
        Hold hold;
        synchronized (this) {
            hold = holds.get(operation);
            if (hold != null && hold.passingCalls > 0) {
                hold.passingCalls--;
                hold = null;
            }
            if (hold != null && hold.once) {
                holds.remove(operation);
            }
        }
        if (hold != null) {
            hold.reached.countDown();
            awaitUninterruptibly(hold.released);
        }
        failOnRequest(operation);
    }

    private synchronized void failOnRequest(Operation operation)
            throws IOException
    {
        int remaining = failures.getOrDefault(operation, 0);
        if (remaining > 0) {
            failures.put(operation, remaining - 1);
            throw new IOException("Injected failure of " + operation);
        }
    }

    public final class Hold
            implements AutoCloseable
    {
        private final Operation operation;
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        @GuardedBy("TestingSpillObjectStore.this")
        private int passingCalls;
        private final boolean once;

        private Hold(Operation operation, int passingCalls, boolean once)
        {
            this.operation = operation;
            this.passingCalls = passingCalls;
            this.once = once;
        }

        /// Wait until a call is held.
        public void awaitReached()
        {
            assertThat(awaitUninterruptibly(reached, 60, SECONDS)).describedAs("%s is reached", operation).isTrue();
        }

        public void release()
        {
            synchronized (TestingSpillObjectStore.this) {
                holds.remove(operation, this);
            }
            released.countDown();
        }

        @Override
        public void close()
        {
            release();
        }
    }

    private final class TestingOutput
            extends SpillObjectOutput
    {
        private final String key;
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private boolean closed;

        private TestingOutput(String key)
        {
            this.key = key;
        }

        @Override
        public void write(int value)
                throws IOException
        {
            write(new byte[] {(byte) value}, 0, 1);
        }

        @Override
        public void write(byte[] buffer, int offset, int length)
                throws IOException
        {
            checkState(!closed, "Output %s is closed", key);
            start(Operation.WRITE);
            bytes.write(buffer, offset, length);
        }

        @Override
        public void close()
                throws IOException
        {
            if (closed) {
                return;
            }
            closed = true;
            try {
                start(Operation.COMMIT);
                synchronized (TestingSpillObjectStore.this) {
                    objects.put(key, bytes.toByteArray());
                }
            }
            finally {
                synchronized (TestingSpillObjectStore.this) {
                    openOutputs.remove(key);
                }
            }
            start(Operation.COMMITTED);
        }

        @Override
        public void abort()
                throws IOException
        {
            if (closed) {
                return;
            }
            closed = true;
            synchronized (TestingSpillObjectStore.this) {
                openOutputs.remove(key);
            }
            start(Operation.ABORT);
        }
    }
}
