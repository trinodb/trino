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
import io.trino.execution.v2.DriverControl.TimingPhase;
import io.trino.metadata.Split;
import io.trino.operator.DriverContext;
import io.trino.plugin.base.util.UncheckedCloser;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

final class OperatorChain
{
    private static final class BoundOperator
    {
        private final Output output;
        private Operator operator;

        private BoundOperator(Output output)
        {
            this.output = output;
        }
    }

    private static final int SOURCE = -1;
    private static final int IDLE = -2;

    private final Thread owner = Thread.currentThread();
    private final DriverControl control;
    private final boolean timingEnabled;
    private final SpillRuntime spillRuntime;
    private final BoundOperator[] operators;
    private int binding = IDLE;
    @Nullable
    private InputPruning pruning;
    private Sink sink;
    private V2OperatorStats sinkStats;
    @Nullable
    private V2OperatorStats timedOperator;
    @Nullable
    private TimingPhase timedPhase;

    // A stop at i skips [0, i] even if an earlier operator is already flushing.
    // Finishing closes the skipped prefix before it flushes the next operator.
    private int firstToFinish;
    private int producing = IDLE;

    OperatorChain(DriverControl control, int size)
    {
        this(control, size, SpillRuntime.NONE);
    }

    OperatorChain(DriverControl control, int size, SpillRuntime spillRuntime)
    {
        this.control = control;
        this.timingEnabled = control.isOperatorTimingEnabled();
        this.spillRuntime = spillRuntime;
        operators = new BoundOperator[size];
    }

    void bind(DriverContext driverContext, V2DriverAccounting accounting, List<OperatorFactory> factories)
    {
        for (int index = 0; index < operators.length; index++) {
            control.checkpoint();
            OperatorFactory factory = factories.get(index);
            V2OperatorStats stats = accounting.addOperator(factory.operatorId(), factory.planNodeId(), Optional.empty(), factory.name());
            ExecutionContext execution = new ExecutionContext(driverContext, stats, control, this, spillRuntime);
            // Own the context even when the factory fails after registering a proof.
            BoundOperator current = new BoundOperator(new Output(index, execution));
            operators[index] = current;
            binding = index;
            if (timingEnabled) {
                control.switchOperator(stats, TimingPhase.PROCESS);
            }
            try {
                current.operator = factory.createOperator(execution);
            }
            finally {
                if (timingEnabled) {
                    control.switchOperator(null, null);
                }
                binding = IDLE;
            }
            if (current.operator.isInitiallyFinished()) {
                firstToFinish = index + 1;
            }
        }
    }

    void pruneInputWhen(ExecutionContext context, ListenableFuture<Void> proof)
    {
        checkState(Thread.currentThread() == owner && binding != IDLE && operators[binding].output.context == context, "Register during operator binding");
        if (pruning == null) {
            pruning = new InputPruning(() -> producing, control::checkForFailure);
        }
        pruning.register(binding, proof);
    }

    @Nullable
    InputPruning activePruning()
    {
        // A ready proof must not interrupt binding, admission or cleanup.
        return producing == IDLE || producing == operators.length ? null : pruning;
    }

    void checkInput()
    {
        InputPruning active = activePruning();
        if (active != null) {
            active.checkProducer(producing);
        }
    }

    private boolean needsInput()
    {
        return firstToFinish == 0;
    }

    private boolean isPassThroughTail(int start)
    {
        for (int index = start; index < operators.length; index++) {
            if (!operators[index].operator.isPassThrough()) {
                return false;
            }
        }
        return true;
    }

    // Return true only for a scoped abandonment of the source.
    boolean process(Source source, ExecutionContext sourceContext, Optional<Split> split, Sink sink, V2OperatorStats sinkStats)
    {
        this.sink = sink;
        this.sinkStats = sinkStats;
        if (!needsInput()) {
            return pruning != null && pruning.prunedCount() > 0;
        }
        control.checkpoint();
        return run(SOURCE, sourceContext.stats(), TimingPhase.SOURCE, () -> {
            source.start(split);
            sourceContext.checkpoint();
            source.produce(new Output(SOURCE, sourceContext));
        });
    }

    // Only these outermost calls can consume a stop. All nested deliveries,
    // including borrowed batches and their accounting, unwind first.
    private boolean run(int index, V2OperatorStats operator, TimingPhase phase, Runnable action)
    {
        producing = index;
        V2OperatorStats previousOperator = timedOperator;
        TimingPhase previousPhase = timedPhase;
        if (timingEnabled) {
            timedOperator = operator;
            timedPhase = phase;
            control.switchOperator(operator, phase);
        }
        try {
            boolean pruned = false;
            if (pruning != null) {
                pruned = pruning.run(action);
            }
            else {
                action.run();
            }
            control.checkForFailure();
            return pruned;
        }
        finally {
            if (timingEnabled) {
                timedOperator = previousOperator;
                timedPhase = previousPhase;
                control.switchOperator(previousOperator, previousPhase);
            }
            producing = IDLE;
        }
    }

    private final class Output
            implements OperatorOutput
    {
        private final int producer;
        private final int next;
        private final ExecutionContext context;

        private Output(int producer, ExecutionContext context)
        {
            this.producer = producer;
            next = producer + 1;
            this.context = context;
        }

        @Override
        public long demand()
        {
            checkActive();
            checkInput();
            long remaining = Long.MAX_VALUE;
            for (int index = operators.length - 1; index >= next; index--) {
                remaining = operators[index].operator.inputDemand(remaining);
                checkState(remaining >= 0, "Negative input demand");
            }
            checkInput();
            return remaining;
        }

        @Override
        public void flush()
        {
            checkActive();
            checkState(producer == SOURCE, "Only the source can flush before waiting");
            context.checkpoint();
            producing = operators.length;
            V2OperatorStats previousOperator = timedOperator;
            TimingPhase previousPhase = timedPhase;
            if (timingEnabled) {
                timedOperator = sinkStats;
                timedPhase = TimingPhase.PROCESS;
                control.switchOperator(sinkStats, TimingPhase.PROCESS);
            }
            try {
                sink.flush();
            }
            finally {
                if (timingEnabled) {
                    timedOperator = previousOperator;
                    timedPhase = previousPhase;
                    control.switchOperator(previousOperator, previousPhase);
                }
                producing = producer;
            }
            checkInput();
        }

        @Override
        public void awaitCapacity(Runnable beforeWait)
        {
            requireNonNull(beforeWait, "beforeWait is null");
            checkActive();
            checkState(!control.isHoldingHeadroom(), "Cannot await output capacity while holding maintenance headroom");
            context.checkpoint();
            if (producer != SOURCE && !isPassThroughTail(next)) {
                return;
            }
            sink.awaitCapacity(beforeWait);
            checkInput();
        }

        private void checkActive()
        {
            checkState(Thread.currentThread() == owner && producing == producer, "Output used outside its producing call");
            if (next < firstToFinish) {
                // A false return and a scoped stop may have coincided.
                // Preserve the latter if the producer swallowed the unwind.
                checkInput();
                throw new IllegalStateException("Output used after stop");
            }
        }

        @Override
        public boolean emit(Batch batch)
        {
            checkActive();
            checkState(!control.isHoldingHeadroom(), "Cannot emit output while holding maintenance headroom");
            return deliver(batch, false);
        }

        @Override
        public boolean emitFinal(Batch batch)
        {
            checkActive();
            checkState(!control.isHoldingHeadroom(), "Cannot emit output while holding maintenance headroom");
            return deliver(batch, true);
        }

        private boolean deliver(Batch batch, boolean lastUse)
        {
            // This checkpoint checks the proof before acquiring the borrow.
            // Acquisition can invoke the reader, so check again afterward.
            context.checkpoint();
            Batch input = batch.acquire(lastUse);
            try {
                context.checkpoint();
                record(0, input.positionCount());
                producing = next;
                V2OperatorStats previousOperator = timedOperator;
                TimingPhase previousPhase = timedPhase;
                if (timingEnabled) {
                    V2OperatorStats consumer = next == operators.length ? sinkStats : operators[next].output.context.stats();
                    timedOperator = consumer;
                    timedPhase = TimingPhase.PROCESS;
                    control.switchOperator(consumer, TimingPhase.PROCESS);
                }
                try {
                    if (next == operators.length) {
                        return delivered(sink.emit(input));
                    }
                    BoundOperator current = operators[next];
                    return delivered(current.operator.process(input, current.output));
                }
                finally {
                    if (timingEnabled) {
                        timedOperator = previousOperator;
                        timedPhase = previousPhase;
                        control.switchOperator(previousOperator, previousPhase);
                    }
                    producing = producer;
                    // Report the loaded data only. Statistics must never trigger evaluation.
                    record(input.loadedBytes(), 0);
                }
            }
            finally {
                input.release();
            }
        }

        private void record(long bytes, int rows)
        {
            if (producer == SOURCE) {
                context.recordProcessedInput(bytes, rows);
            }
            context.recordOutput(bytes, rows);
            V2OperatorStats consumer = next == operators.length ? sinkStats : operators[next].output.context.stats();
            consumer.recordProcessedInput(bytes, rows);
        }

        private boolean delivered(boolean more)
        {
            // A downstream call may already have moved the stop further.
            if (!more) {
                firstToFinish = Math.max(firstToFinish, next + 1);
            }
            // Still inside the callee. A proof may stop the caller alone.
            if (pruning != null) {
                control.checkForFailure();
                pruning.checkProducer(producer);
            }
            return next >= firstToFinish;
        }
    }

    // Return whether the sink is still accepting successful completion.
    boolean finish()
    {
        while (true) {
            control.checkpoint();
            if (pruning != null) {
                int end = pruning.removePrunedPrefix();
                if (end > 0) {
                    firstToFinish = Math.max(firstToFinish, end);
                    if (pruning.isEmpty()) {
                        pruning = null;
                    }
                    closePrefix(end);
                    // Closing a prefix can make a later proof ready.
                    continue;
                }
            }
            // A stopped or flushed operator is never called again. Release its
            // state, such as a join's lookup, before a later flush can block.
            closePrefix(Math.min(firstToFinish, operators.length));
            if (firstToFinish >= operators.length) {
                return firstToFinish == operators.length;
            }
            int index = firstToFinish;
            BoundOperator target = operators[index];
            run(index, target.output.context.stats(), TimingPhase.FINISH, () -> target.operator.finish(target.output));
            firstToFinish = Math.max(firstToFinish, index + 1);
        }
    }

    void close()
    {
        pruning = null;
        sink = null;
        sinkStats = null;
        closePrefix(operators.length);
    }

    // The driver's closer owns only the chain. Detach each slot before
    // closing it, even if another operator or context fails to close.
    private void closePrefix(int end)
    {
        try (var resources = UncheckedCloser.create()) {
            for (int index = 0; index < end; index++) {
                BoundOperator current = operators[index];
                if (current != null) {
                    operators[index] = null;
                    resources.register(current.output.context.stats()::destroy);
                    resources.register(current.output.context::publishWaitMetrics);
                    if (current.operator != null) {
                        Driver.registerTimedClose(resources, timingEnabled, control, current.output.context.stats(), current.operator);
                    }
                }
            }
        }
    }
}
