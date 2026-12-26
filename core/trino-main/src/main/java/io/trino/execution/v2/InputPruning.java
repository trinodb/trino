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

import com.google.common.util.concurrent.ListenableFuture;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.function.IntSupplier;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;

/// The driver owns all state except the private wakeup attached for one
/// wait. A proof at i makes the source and operators through i unnecessary.
final class InputPruning
        implements DriverControl.WaitGuard
{
    private record Registration(int index, ListenableFuture<Void> proof, Signal signal) {}

    private final IntSupplier producer;
    private final Runnable checkForFailure;
    private final List<Registration> registrations = new ArrayList<>();
    @Nullable
    private InputPruned unwind;

    InputPruning(IntSupplier producer, Runnable checkForFailure)
    {
        this.producer = producer;
        this.checkForFailure = checkForFailure;
    }

    void register(int index, ListenableFuture<Void> proof)
    {
        checkState(registrations.isEmpty() || registrations.getLast().index() < index, "Input proof already registered");
        Signal signal = new Signal();
        registrations.add(new Registration(index, proof, signal));
        // A completed proof will be inspected before any producer runs.
        if (!proof.isDone()) {
            proof.addListener(signal, directExecutor());
        }
    }

    boolean isEmpty()
    {
        return registrations.isEmpty();
    }

    @Override
    public void setWakeup(@Nullable Runnable wakeup)
    {
        int current = producer.getAsInt();
        // The producer cannot change between publishing and retiring its wait.
        for (int i = registrations.size() - 1; i >= 0; i--) {
            Registration registration = registrations.get(i);
            if (registration.index() < current) {
                break;
            }
            registration.signal().wakeup = wakeup;
        }
    }

    @Override
    public void check(@Nullable ListenableFuture<?> waiting)
    {
        check(producer.getAsInt(), waiting);
    }

    void checkProducer(int index)
    {
        check(index, null);
    }

    private void check(int index, @Nullable ListenableFuture<?> waiting)
    {
        for (int i = registrations.size() - 1; i >= 0; i--) {
            Registration registration = registrations.get(i);
            if (registration.index() < index) {
                break;
            }
            // A future can be done before its listener runs. Only the driver
            // reads the proof. The listener is solely for waking a parked wait.
            if (registration.proof().isDone()) {
                getFutureValue(registration.proof());
                // Keep the same signal, including any suppressed cleanup
                // failures, even if an operator catches it and returns.
                if (unwind == null) {
                    unwind = new InputPruned(waiting);
                }
                if (waiting != null && waiting.isDone()) {
                    getFutureValue(waiting);
                }
                throw unwind;
            }
        }
    }

    boolean run(Runnable action)
    {
        try {
            check(null);
            action.run();
            check(null);
            return false;
        }
        catch (RuntimeException | Error failure) {
            if (failure != unwind) {
                if (unwind != null) {
                    attachCleanupFailures(failure, unwind);
                }
                throw failure;
            }
            // An operation can fail during unwind, even while cleanup
            // also fails. Keep the operation failure and all cleanup faults.
            try {
                checkForFailure.run();
                if (unwind.waiting != null && unwind.waiting.isDone()) {
                    getFutureValue(unwind.waiting);
                }
            }
            catch (RuntimeException | Error operation) {
                attachCleanupFailures(operation, unwind);
                throw operation;
            }
            if (failure.getSuppressed().length != 0) {
                throw failure;
            }
            return true;
        }
        finally {
            unwind = null;
        }
    }

    private static void attachCleanupFailures(Throwable operation, InputPruned stop)
    {
        for (Throwable cleanup : stop.getSuppressed()) {
            if (operation != cleanup) {
                operation.addSuppressed(cleanup);
            }
        }
    }

    // Called with no producer on the stack. Check every completed proof
    // before removing even a pending registration in the dead prefix.
    int prunedCount()
    {
        int count = 0;
        for (int i = 0; i < registrations.size(); i++) {
            ListenableFuture<Void> proof = registrations.get(i).proof();
            if (proof.isDone()) {
                getFutureValue(proof);
                count = i + 1;
            }
        }
        return count;
    }

    int removePrunedPrefix()
    {
        int count = prunedCount();
        if (count == 0) {
            return 0;
        }
        int end = registrations.get(count - 1).index() + 1;
        registrations.subList(0, count).clear();
        return end;
    }

    // ListenableFuture cannot remove a listener. A never-completed proof
    // keeps only this inert object after the scheduler detaches its wakeup.
    private static final class Signal
            implements Runnable
    {
        @Nullable
        private volatile Runnable wakeup;

        @Override
        public void run()
        {
            Runnable current = wakeup;
            if (current != null) {
                current.run();
            }
        }
    }

    private static final class InputPruned
            extends RuntimeException
    {
        @Nullable
        private final ListenableFuture<?> waiting;

        private InputPruned(@Nullable ListenableFuture<?> waiting)
        {
            super("Input pruned", null, true, false);
            this.waiting = waiting;
        }
    }
}
