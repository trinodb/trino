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
package io.trino.execution.executor.dedicated;

import com.google.common.base.Ticker;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.concurrent.SetThreadName;
import io.airlift.log.Logger;
import io.airlift.stats.CpuTimer;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.trino.execution.SplitRunner;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.TaskId;
import io.trino.execution.executor.RunningSplitInfo;
import io.trino.execution.executor.scheduler.Schedulable;
import io.trino.execution.executor.scheduler.SchedulerContext;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.execution.v2.scheduler.SynchronousSplitRunner;
import io.trino.tracing.TrinoAttributes;

import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.LongConsumer;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

class SplitProcessor
        implements Schedulable
{
    private static final Logger LOG = Logger.get(SplitProcessor.class);

    private static final Duration SPLIT_RUN_QUANTA = new Duration(1, TimeUnit.SECONDS);

    private final TaskId taskId;
    private final int splitId;
    private final SplitRunner split;
    private final Tracer tracer;
    private final Ticker ticker;
    private final Set<RunningSplitInfo> runningSplitInfos;
    // Accounts for the split blocking and returns the action that undoes it once the split unblocks.
    private final Function<BlockedReason, Runnable> splitBlocked;
    // Receives the scheduled time of each processing quantum.
    private final LongConsumer quantumProcessed;

    public SplitProcessor(
            TaskId taskId,
            int splitId,
            SplitRunner split,
            Tracer tracer,
            Ticker ticker,
            Set<RunningSplitInfo> runningSplitInfos,
            Function<BlockedReason, Runnable> splitBlocked,
            LongConsumer quantumProcessed)
    {
        this.taskId = requireNonNull(taskId, "taskId is null");
        this.splitId = splitId;
        this.split = requireNonNull(split, "split is null");
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.runningSplitInfos = requireNonNull(runningSplitInfos, "runningSplitInfos is null");
        this.splitBlocked = requireNonNull(splitBlocked, "splitBlocked is null");
        this.quantumProcessed = requireNonNull(quantumProcessed, "quantumProcessed is null");
    }

    @Override
    public void run(SchedulerContext context)
    {
        Span splitSpan = tracer.spanBuilder("split")
                .setParent(Context.current().with(split.getPipelineSpan()))
                .setAttribute(TrinoAttributes.QUERY_ID, taskId.queryId().toString())
                .setAttribute(TrinoAttributes.STAGE_ID, taskId.stageId().toString())
                .setAttribute(TrinoAttributes.TASK_ID, taskId.toString())
                .setAttribute(TrinoAttributes.PIPELINE_ID, taskId.stageId() + "-" + split.getPipelineId())
                .setAttribute(TrinoAttributes.SPLIT_ID, taskId + "-" + splitId)
                .startSpan();

        Span processSpan = newSpan(splitSpan, null);

        CpuTimer timer = new CpuTimer(ticker, false);
        long firstStartNanos = ticker.read();
        long previousCpuNanos = 0;
        long previousScheduledNanos = 0;
        long processCalls = 0;
        String threadId = "SplitRunner-" + taskId + "-" + splitId;
        try (SetThreadName _ = new SetThreadName(threadId)) {
            if (split instanceof SynchronousSplitRunner synchronous) {
                try (var scope = processSpan.makeCurrent()) {
                    synchronous.run(driver -> new DriverScheduler(driver, context, splitBlocked, quantumProcessed));
                }
                return;
            }

            Runnable reinterruptSplit = split::reinterrupt;
            while (!split.isFinished()) {
                try (var ignored2 = processSpan.makeCurrent()) {
                    processCalls++;
                    long calls = processCalls;
                    long cpuNanosSnapshot = previousCpuNanos;
                    long waitNanosSnapshot = context.getWaitNanos();
                    RunningSplitInfo splitInfo = new RunningSplitInfo(
                            ticker.read(),
                            threadId,
                            Thread.currentThread(),
                            taskId,
                            () -> formatSplitInfo(firstStartNanos, cpuNanosSnapshot, waitNanosSnapshot, calls),
                            reinterruptSplit);
                    runningSplitInfos.add(splitInfo);
                    long quantumStartNanos = System.nanoTime();
                    long quantumNanos;
                    ListenableFuture<Void> blocked;
                    try {
                        blocked = split.processFor(SPLIT_RUN_QUANTA);
                        quantumNanos = System.nanoTime() - quantumStartNanos;
                    }
                    finally {
                        runningSplitInfos.remove(splitInfo);
                    }
                    quantumProcessed.accept(quantumNanos);
                    CpuTimer.CpuDuration elapsed = timer.elapsedTime();

                    long scheduledNanos = elapsed.wall().roundTo(NANOSECONDS);
                    processSpan.setAttribute(TrinoAttributes.SPLIT_SCHEDULED_TIME_NANOS, scheduledNanos - previousScheduledNanos);
                    previousScheduledNanos = scheduledNanos;

                    long cpuNanos = elapsed.cpu().roundTo(NANOSECONDS);
                    processSpan.setAttribute(TrinoAttributes.SPLIT_CPU_TIME_NANOS, cpuNanos - previousCpuNanos);
                    previousCpuNanos = cpuNanos;

                    if (!split.isFinished()) {
                        if (blocked.isDone()) {
                            processSpan.addEvent("yield");
                            processSpan.end();
                            if (!context.maybeYield()) {
                                processSpan = null;
                                return;
                            }
                        }
                        else {
                            processSpan.addEvent("blocked");
                            processSpan.end();
                            Runnable unblocked = runOnce(splitBlocked.apply(split.getBlockedReason()));
                            blocked.addListener(unblocked, directExecutor());
                            try {
                                if (!context.block(blocked)) {
                                    processSpan = null;
                                    return;
                                }
                            }
                            finally {
                                unblocked.run();
                            }
                        }
                        processSpan = newSpan(splitSpan, processSpan);
                    }
                }
            }
        }
        catch (Exception e) {
            if (split instanceof SynchronousSplitRunner) {
                // A synchronous runner records its own failures; one it cannot record fails the split.
                throw e;
            }
            LOG.debug(e, e.getMessage());
        }
        finally {
            if (processSpan != null) {
                processSpan.end();
            }

            splitSpan.setAttribute(TrinoAttributes.SPLIT_CPU_TIME_NANOS, timer.elapsedTime().cpu().roundTo(NANOSECONDS));
            splitSpan.setAttribute(TrinoAttributes.SPLIT_SCHEDULED_TIME_NANOS, context.getScheduledNanos());
            splitSpan.setAttribute(TrinoAttributes.SPLIT_BLOCK_TIME_NANOS, context.getBlockedNanos());
            splitSpan.setAttribute(TrinoAttributes.SPLIT_WAIT_TIME_NANOS, context.getWaitNanos());
            splitSpan.setAttribute(TrinoAttributes.SPLIT_START_TIME_NANOS, context.getStartNanos());
            splitSpan.end();
        }
    }

    private String formatSplitInfo(long firstStartNanos, long cpuNanos, long waitNanos, long processCalls)
    {
        return "Split %-15s-%d %s (start = %s, wall = %s ms, cpu = %s ms, wait = %s ms, calls = %s)".formatted(
                taskId,
                splitId,
                split.getInfo(),
                firstStartNanos / 1.0e6,
                (int) ((ticker.read() - firstStartNanos) / 1.0e6),
                (int) (cpuNanos / 1.0e6),
                (int) (waitNanos / 1.0e6),
                processCalls);
    }

    private Span newSpan(Span parent, Span previous)
    {
        SpanBuilder builder = tracer.spanBuilder("process")
                .setParent(Context.current().with(parent));

        if (previous != null) {
            builder.addLink(previous.getSpanContext());
        }

        return builder.startSpan();
    }

    private static Runnable runOnce(Runnable action)
    {
        AtomicBoolean done = new AtomicBoolean();
        return () -> {
            if (done.compareAndSet(false, true)) {
                action.run();
            }
        };
    }
}
