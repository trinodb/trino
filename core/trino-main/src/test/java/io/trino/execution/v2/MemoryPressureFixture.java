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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.memory.MemoryPool;
import io.trino.memory.MemoryPoolListener;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.TaskContext;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.trino.memory.MemoryPoolListener.onMemoryReserved;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public final class MemoryPressureFixture
        implements AutoCloseable
{
    private static final StackWalker STACK_WALKER = StackWalker.getInstance();
    private static final TaskId PEER = new TaskId(new StageId("pressure_peer", 0), 0, 0);

    private final TaskContext task;
    private final MemoryPool pool;
    private final LocalMemoryContext pressure;
    private final TaskId peer;
    private final List<MemoryPoolListener> listeners = new CopyOnWriteArrayList<>();
    private long peerHeld;
    private volatile boolean closed;

    private MemoryPressureFixture(TaskContext task, boolean usePeer)
    {
        this.task = requireNonNull(task, "task is null");
        this.pool = task.getQueryContext().getMemoryPool();
        this.pressure = usePeer ? null : task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        this.peer = usePeer ? PEER : null;
    }

    public static MemoryPressureFixture on(TaskContext task)
    {
        return new MemoryPressureFixture(task, false);
    }

    public static MemoryPressureFixture leaving(TaskContext task, long freeBytes)
    {
        MemoryPressureFixture fixture = on(task);
        fixture.leave(freeBytes);
        return fixture;
    }

    public static MemoryPressureFixture onPeer(TaskContext task)
    {
        return new MemoryPressureFixture(task, true);
    }

    public static MemoryPressureFixture peerLeaving(TaskContext task, long freeBytes)
    {
        MemoryPressureFixture fixture = onPeer(task);
        fixture.leave(freeBytes);
        return fixture;
    }

    public MemoryPool pool()
    {
        return pool;
    }

    public ListenableFuture<Void> leave(long freeBytes)
    {
        return hold(held() + pool.getFreeBytes() - freeBytes);
    }

    public ListenableFuture<Void> hold(long bytes)
    {
        if (pressure != null) {
            checkState(!closed, "MemoryPressureFixture is closed");
            return pressure.setBytes(bytes);
        }
        return setPeerBytes(bytes);
    }

    public ListenableFuture<Void> add(long delta)
    {
        if (pressure != null) {
            checkState(!closed, "MemoryPressureFixture is closed");
            return pressure.addBytes(delta);
        }
        return addPeerBytes(delta);
    }

    public boolean tryHold(long bytes)
    {
        if (pressure != null) {
            checkState(!closed, "MemoryPressureFixture is closed");
            return pressure.trySetBytes(bytes);
        }
        return trySetPeerBytes(bytes);
    }

    public void relieve()
    {
        getDone(hold(0));
    }

    public void relieveBy(long bytes)
    {
        checkArgument(bytes >= 0, "bytes is negative: %s", bytes);
        getDone(add(-bytes));
    }

    public long held()
    {
        if (pressure != null) {
            return pressure.getBytes();
        }
        synchronized (this) {
            return peerHeld;
        }
    }

    public void assertOnlyPressureReserved()
    {
        long held = held();
        assertThat(task.getMemoryReservation().toBytes()).isEqualTo(pressure != null ? held : 0);
        assertThat(pool.getReservedBytes()).isEqualTo(held);
    }

    public void assertReleased()
    {
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(pool.getReservedBytes()).isZero();
    }

    public void onReserve(Consumer<MemoryPool> action)
    {
        requireNonNull(action, "action is null");
        checkState(!closed, "MemoryPressureFixture is closed");
        addListener(onMemoryReserved(action));
    }

    public ChargeRecorder record(V2OperatorStats operator)
    {
        requireNonNull(operator, "operator is null");
        String operatorType = operator.operatorType();
        return record(operator, className -> simpleName(className).equals(operatorType), operator.operatorMemory().usedBytesOpaque());
    }

    public ChargeRecorder record(V2OperatorStats operator, Class<?> owner)
    {
        requireNonNull(operator, "operator is null");
        requireNonNull(owner, "owner is null");
        return record(operator, owner.getName()::equals, operator.operatorMemory().usedBytesOpaque());
    }

    public ChargeRecorder record(V2OperatorStats operator, Class<?> owner, long baseline)
    {
        requireNonNull(operator, "operator is null");
        requireNonNull(owner, "owner is null");
        return record(operator, owner.getName()::equals, baseline);
    }

    private ChargeRecorder record(V2OperatorStats operator, Predicate<String> owner, long baseline)
    {
        checkState(!closed, "MemoryPressureFixture is closed");
        ChargeRecorder recorder = new ChargeRecorder(this, operator, owner, baseline);
        addListener(recorder.listener);
        return recorder;
    }

    @Override
    public void close()
    {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
        }
        for (MemoryPoolListener listener : listeners) {
            pool.removeListener(listener);
        }
        listeners.clear();
        if (pressure != null) {
            pressure.close();
        }
        else {
            long held;
            synchronized (this) {
                held = peerHeld;
                peerHeld = 0;
            }
            if (held > 0) {
                pool.free(peer, "peer", held);
            }
        }
    }

    private void addListener(MemoryPoolListener listener)
    {
        listeners.add(listener);
        pool.addListener(listener);
    }

    private void removeListener(MemoryPoolListener listener)
    {
        if (listeners.remove(listener)) {
            pool.removeListener(listener);
        }
    }

    private synchronized ListenableFuture<Void> setPeerBytes(long bytes)
    {
        checkState(!closed, "MemoryPressureFixture is closed");
        checkArgument(bytes >= 0, "bytes is negative: %s", bytes);
        long delta = bytes - peerHeld;
        if (delta == 0) {
            return immediateVoidFuture();
        }
        ListenableFuture<Void> future;
        if (delta > 0) {
            future = pool.reserve(peer, "peer", delta);
        }
        else {
            pool.free(peer, "peer", -delta);
            future = immediateVoidFuture();
        }
        peerHeld = bytes;
        return future;
    }

    private synchronized ListenableFuture<Void> addPeerBytes(long delta)
    {
        return setPeerBytes(peerHeld + delta);
    }

    private synchronized boolean trySetPeerBytes(long bytes)
    {
        checkState(!closed, "MemoryPressureFixture is closed");
        checkArgument(bytes >= 0, "bytes is negative: %s", bytes);
        long delta = bytes - peerHeld;
        if (delta == 0) {
            return true;
        }
        if (delta > 0) {
            if (!pool.tryReserve(peer, "peer", delta)) {
                return false;
            }
        }
        else {
            pool.free(peer, "peer", -delta);
        }
        peerHeld = bytes;
        return true;
    }

    private static Optional<String> findCaller(Predicate<String> owner)
    {
        return STACK_WALKER.walk(frames -> {
            var iterator = frames.iterator();
            boolean seenPool = false;
            while (iterator.hasNext()) {
                StackWalker.StackFrame frame = iterator.next();
                String className = frame.getClassName();
                if (!seenPool) {
                    if (className.equals(MemoryPool.class.getName())) {
                        seenPool = true;
                    }
                    continue;
                }
                if (className.equals(MemoryPool.class.getName())) {
                    continue;
                }
                if (className.equals(MemoryPressureFixture.class.getName())) {
                    return Optional.empty();
                }
                if (owner.test(className)) {
                    return Optional.of(frame.getMethodName());
                }
            }
            return Optional.empty();
        });
    }

    private static String simpleName(String className)
    {
        int separator = Math.max(className.lastIndexOf('.'), className.lastIndexOf('$'));
        return separator >= 0 ? className.substring(separator + 1) : className;
    }

    public record Charge(String method, long before, long after) {}

    public static final class ChargeRecorder
            implements AutoCloseable
    {
        private final MemoryPressureFixture fixture;
        private final long baseline;
        private final List<Charge> charges = new CopyOnWriteArrayList<>();
        private final MemoryPoolListener listener;
        private volatile BiConsumer<Charge, MemoryPool> onCharge;

        private ChargeRecorder(MemoryPressureFixture fixture, V2OperatorStats operator, Predicate<String> owner, long baseline)
        {
            this.fixture = fixture;
            this.baseline = baseline;
            this.listener = onMemoryReserved(current -> {
                long delta = current.getTaskMemoryReservations().getOrDefault(fixture.task.getTaskId(), 0L)
                        - fixture.task.getMemoryReservation().toBytes();
                if (delta <= 0) {
                    return;
                }
                Optional<String> method = findCaller(owner);
                if (method.isEmpty()) {
                    return;
                }
                long before = operator.operatorMemory().usedBytesOpaque();
                Charge charge = new Charge(method.get(), before - baseline, before + delta - baseline);
                charges.add(charge);
                BiConsumer<Charge, MemoryPool> observer = onCharge;
                if (observer != null) {
                    observer.accept(charge, current);
                }
            });
        }

        public ChargeRecorder onCharge(BiConsumer<Charge, MemoryPool> observer)
        {
            this.onCharge = requireNonNull(observer, "observer is null");
            return this;
        }

        public long baseline()
        {
            return baseline;
        }

        public List<Charge> charges()
        {
            return ImmutableList.copyOf(charges);
        }

        public void clear()
        {
            charges.clear();
        }

        @Override
        public void close()
        {
            fixture.removeListener(listener);
        }
    }
}
