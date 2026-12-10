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
package io.trino.execution.executor.scheduler;

import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;

/// Task updates are posted to a lock-free list and applied by whichever thread holds the queue
/// lock, so posting an update never waits for the lock. After each batch of updates, the lock
/// holder hands free slots to runnable tasks in fair order.
///
/// The queue is a [SchedulingNode] tree. Groups nest to any depth: a group's position in the tree
/// is its path, and a task is a leaf below its innermost group.
@ThreadSafe
final class BlockingSchedulingQueue<G, T>
{
    private static final Logger log = Logger.get(BlockingSchedulingQueue.class);

    // bounds the updates applied before free slots are handed out
    private static final int MAX_UPDATES_PER_BATCH = 64;

    private final Lock lock = new ReentrantLock();

    @GuardedBy("lock")
    private final SchedulingNode<T> root = new SchedulingNode<>();

    private final ConcurrentLinkedQueue<Update<G, T>> updates = new ConcurrentLinkedQueue<>();
    private final Update<G, T> dispatchRequest = new Update<>(UpdateKind.DISPATCH, null, null, 0);
    private final Dispatcher<T> dispatcher;
    private final long expectedWeight;
    // the chain of groups from the top-level ancestor down to the group
    private final Function<G, List<?>> groupPath;

    public BlockingSchedulingQueue(Dispatcher<T> dispatcher, long expectedWeight, Function<G, List<?>> groupPath)
    {
        this.dispatcher = requireNonNull(dispatcher, "dispatcher is null");
        this.expectedWeight = expectedWeight;
        this.groupPath = requireNonNull(groupPath, "groupPath is null");
    }

    public void startGroup(G group)
    {
        withLock(lockedRoot -> {
            lockedRoot.startGroup(groupPath(group));
            return null;
        });
    }

    public Set<T> finishGroup(G group)
    {
        return withLock(lockedRoot -> {
            if (!lockedRoot.containsGroup(groupPath(group))) {
                return ImmutableSet.of();
            }
            return lockedRoot.finishGroup(groupPath(group));
        });
    }

    public Set<T> getTasks(G group)
    {
        return withLock(lockedRoot -> {
            if (!lockedRoot.containsGroup(groupPath(group))) {
                return ImmutableSet.of();
            }
            return lockedRoot.getTasks(groupPath(group));
        });
    }

    public Set<T> finishAll()
    {
        return withLock(SchedulingNode::finishAll);
    }

    /// Make the task runnable. A task whose group is gone is passed to [Dispatcher#reject].
    public void enqueue(G group, T task, long deltaWeight)
    {
        post(new Update<>(UpdateKind.ENQUEUE, group, task, deltaWeight));
    }

    /// Mark the task blocked. A task whose group is gone is passed to [Dispatcher#reject].
    public void block(G group, T task, long deltaWeight)
    {
        post(new Update<>(UpdateKind.BLOCK, group, task, deltaWeight));
    }

    /// Remove the task. An update for a group that is gone is ignored.
    public void finish(G group, T task, long deltaWeight)
    {
        post(new Update<>(UpdateKind.FINISH, group, task, deltaWeight));
    }

    public long weightOf(G group, T task)
    {
        return withLock(lockedRoot -> {
            if (!lockedRoot.containsGroup(groupPath(group))) {
                // The group may have been removed (and the task cancelled) concurrently.
                return 0L;
            }
            return lockedRoot.weightOf(leafPath(group, task));
        });
    }

    /// The group's own virtual runtime — how far fair order has deferred it. A missing group (removed
    /// concurrently, or a producer that never scheduled a split) sorts last.
    public long groupWeightOf(G group)
    {
        return withLock(lockedRoot -> {
            if (!lockedRoot.containsGroup(groupPath(group))) {
                return Long.MIN_VALUE;
            }
            return lockedRoot.weightOf(groupPath(group));
        });
    }

    public void boost(G group, long rank)
    {
        withLock(lockedRoot -> {
            if (lockedRoot.containsGroup(groupPath(group))) {
                lockedRoot.setBoost(groupPath(group), rank);
            }
            return null;
        });
    }

    public void unboost(G group)
    {
        withLock(lockedRoot -> {
            if (lockedRoot.containsGroup(groupPath(group))) {
                lockedRoot.clearBoost(groupPath(group));
            }
            return null;
        });
    }

    /// Hand free slots to runnable tasks.
    public void dispatch()
    {
        post(dispatchRequest);
    }

    @Override
    public String toString()
    {
        return withLock(SchedulingNode::toString);
    }

    private void post(Update<G, T> update)
    {
        updates.add(update);
        applyUpdates();
    }

    /// Pending updates are applied first, so the action sees every update posted before the call.
    /// A pending update for a group the action removes is rejected when it is applied.
    private <R> R withLock(Function<SchedulingNode<T>, R> action)
    {
        Handoff<T> handoff = new Handoff<>();
        lock.lock();
        try {
            while (!updates.isEmpty()) {
                applyBatchLocked(handoff);
            }
            try {
                return action.apply(root);
            }
            finally {
                // tasks the action removes are not handed a slot
                dispatchLocked(handoff);
            }
        }
        finally {
            lock.unlock();
            runHandoff(handoff);
            // updates posted while the lock was held are left to this thread
            applyUpdates();
        }
    }

    /// A thread that fails to take the lock leaves its update to the lock holder, which checks for
    /// updates again after it releases the lock.
    private void applyUpdates()
    {
        while (!updates.isEmpty() && lock.tryLock()) {
            Handoff<T> handoff = new Handoff<>();
            try {
                applyBatchLocked(handoff);
                dispatchLocked(handoff);
            }
            finally {
                lock.unlock();
                runHandoff(handoff);
            }
        }
    }

    @GuardedBy("lock")
    private void applyBatchLocked(Handoff<T> handoff)
    {
        for (int count = 0; count < MAX_UPDATES_PER_BATCH; count++) {
            Update<G, T> update = updates.poll();
            if (update == null) {
                return;
            }
            try {
                applyLocked(update, handoff);
            }
            catch (RuntimeException e) {
                // the failure belongs to the task of the update, not to the thread applying it
                log.error(e, "Failed to apply %s for task %s", update.kind(), update.task());
                handoff.reject(update.task());
            }
        }
    }

    @GuardedBy("lock")
    private void applyLocked(Update<G, T> update, Handoff<T> handoff)
    {
        switch (update.kind()) {
            case ENQUEUE -> {
                if (root.containsGroup(groupPath(update.group()))) {
                    root.enqueue(leafPath(update.group(), update.task()), update.deltaWeight());
                }
                else {
                    handoff.reject(update.task());
                }
            }
            case BLOCK -> {
                if (root.containsGroup(groupPath(update.group()))) {
                    root.block(leafPath(update.group(), update.task()), update.deltaWeight());
                }
                else {
                    handoff.reject(update.task());
                }
            }
            case FINISH -> {
                if (root.containsGroup(groupPath(update.group()))) {
                    root.finish(leafPath(update.group(), update.task()), update.deltaWeight());
                }
            }
            case DISPATCH -> {}
        }
    }

    /// The slot is claimed only when a task is runnable, so it is never held without a task.
    @GuardedBy("lock")
    private void dispatchLocked(Handoff<T> handoff)
    {
        while (root.peek() != null && dispatcher.tryReserve()) {
            handoff.start(root.dequeue(expectedWeight));
        }
    }

    private void runHandoff(Handoff<T> handoff)
    {
        if (handoff.rejected != null) {
            for (T task : handoff.rejected) {
                dispatcher.reject(task);
            }
        }
        if (handoff.started != null) {
            for (T task : handoff.started) {
                boolean started = false;
                try {
                    started = dispatcher.start(task);
                }
                catch (RuntimeException e) {
                    // the remaining tasks hold claimed slots and still start
                    log.error(e, "Failed to start task %s", task);
                    dispatcher.reject(task);
                }
                if (!started) {
                    // a task that did not start may have freed its slot
                    updates.add(dispatchRequest);
                }
            }
        }
    }

    private List<Object> groupPath(G group)
    {
        return new ArrayList<>(groupPath.apply(group));
    }

    private List<Object> leafPath(G group, T task)
    {
        List<Object> path = groupPath(group);
        path.add(task);
        return path;
    }

    /// Tasks to start or reject once the queue lock is released.
    private static final class Handoff<T>
    {
        private List<T> rejected;
        private List<T> started;

        void reject(T task)
        {
            if (rejected == null) {
                rejected = new ArrayList<>();
            }
            rejected.add(task);
        }

        void start(T task)
        {
            if (started == null) {
                started = new ArrayList<>();
            }
            started.add(task);
        }
    }

    private enum UpdateKind
    {
        ENQUEUE,
        BLOCK,
        FINISH,
        DISPATCH,
    }

    private record Update<G, T>(UpdateKind kind, G group, T task, long deltaWeight) {}

    /// Reserves slots for, starts and rejects tasks.
    interface Dispatcher<T>
    {
        /// Claim a free slot. Runs under the queue lock, and only when a task is runnable.
        boolean tryReserve();

        /// Start a task that holds a claimed slot. Runs after the queue lock is released. A start
        /// that throws frees the slot, and its task is passed to [#reject].
        ///
        /// @return false if the task was cancelled and its slot freed
        boolean start(T task);

        /// Cancel a task whose group is gone or whose update failed. Runs after the queue lock is
        /// released.
        void reject(T task);
    }
}
