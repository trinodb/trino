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
package io.trino.execution;

import io.opentelemetry.api.trace.Span;
import io.trino.execution.SqlTaskExecution.DriverAndTaskTerminationTracker;
import io.trino.execution.v2.Driver;
import io.trino.execution.v2.PipelinePlan;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.execution.v2.scheduler.SynchronousSplitRunner;
import io.trino.operator.DriverContext;
import io.trino.tracing.TrinoAttributes;
import jakarta.annotation.Nullable;

import java.util.Optional;
import java.util.concurrent.CancellationException;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

final class V2DriverSplitRunner
        implements SynchronousSplitRunner
{
    private final PipelinePlan pipeline;
    private final DriverContext context;
    private final Span pipelineSpan;
    @Nullable
    private final ScheduledSplit split;
    private final DriverAndTaskTerminationTracker termination;
    private final Runnable driverCreated;

    private volatile boolean closed;
    @Nullable
    private volatile DriverScheduler scheduler;
    // Used only by the split thread
    private boolean bound;

    V2DriverSplitRunner(
            PipelinePlan pipeline,
            DriverContext context,
            Span pipelineSpan,
            @Nullable ScheduledSplit split,
            DriverAndTaskTerminationTracker termination,
            Runnable driverCreated)
    {
        this.pipeline = requireNonNull(pipeline, "pipeline is null");
        this.context = requireNonNull(context, "context is null");
        this.pipelineSpan = requireNonNull(pipelineSpan, "pipelineSpan is null");
        this.split = split;
        this.termination = requireNonNull(termination, "termination is null");
        this.driverCreated = requireNonNull(driverCreated, "driverCreated is null");
    }

    @Override
    public int getPipelineId()
    {
        return pipeline.getPipelineId();
    }

    @Override
    public Span getPipelineSpan()
    {
        return pipelineSpan;
    }

    @Override
    public String getInfo()
    {
        return split == null ? "" : split.split().toString();
    }

    @Override
    public boolean isFinished()
    {
        return closed;
    }

    @Override
    public void close()
    {
        closed = true;
        DriverScheduler control = scheduler;
        if (control != null) {
            control.cancel();
        }
    }

    @Override
    public void run(DriverScheduler.Factory schedulerFactory)
    {
        if (!termination.tryCreateNewDriver()) {
            closed = true;
            return;
        }
        try {
            if (runDriver(schedulerFactory)) {
                // The driver cannot record a failure of its own completion, so let it fail the split
                context.finished();
            }
        }
        finally {
            closed = true;
            scheduler = null;
            termination.driverDestroyed();
        }
    }

    /// Return whether the driver completed or was canceled. Otherwise it has recorded its failure.
    private boolean runDriver(DriverScheduler.Factory schedulerFactory)
    {
        try (DriverScheduler control = schedulerFactory.start(context)) {
            // Publish before checking close. Only the split thread may release live resources.
            scheduler = control;
            if (closed) {
                control.cancel();
            }
            control.checkpoint();
            runPipeline(control);
            return true;
        }
        catch (Error error) {
            // Failing the split reports the error to the task, so the driver leaves it unrecorded
            throw error;
        }
        catch (Throwable failure) {
            if (isCanceledByTermination(failure)) {
                return true;
            }
            // The task records the failure, so failing the split would record it again
            context.failed(failure);
            return false;
        }
    }

    private void runPipeline(DriverScheduler control)
    {
        if (split != null) {
            checkState(pipeline.getSourceId().orElseThrow().equals(split.planNodeId()), "Unexpected split source");
        }
        // Leave the split's span current, so it stays the parent of the spans its reads create
        pipelineSpan.addEvent("v2-driver-started");
        try {
            Driver.run(
                    context,
                    control,
                    pipeline.source(),
                    pipeline.operators(),
                    pipeline.sink(),
                    Optional.ofNullable(split).map(ScheduledSplit::split),
                    this::bound,
                    this::recordFailure);
        }
        catch (DownstreamFinishedException stop) {
            // The last reader closed. Unwind without flushing, but never swallow a cleanup failure.
            if (stop.getSuppressed().length != 0) {
                throw stop;
            }
        }
    }

    private void recordFailure(Throwable failure)
    {
        if (!(failure instanceof DownstreamFinishedException) && !(failure instanceof Error) && !isCanceledByTermination(failure)) {
            context.failed(failure);
        }
    }

    private boolean isCanceledByTermination(Throwable failure)
    {
        if (!context.isTerminatingOrDone()) {
            return false;
        }
        // Termination cancels every live driver, and the task already holds the cause that started it. It also closes
        // the pipeline's factories, so a driver that is still binding can fail in any way. Never drop a cleanup failure.
        return failure.getSuppressed().length == 0 &&
                (failure instanceof CancellationException || (!bound && failure instanceof Exception));
    }

    private void bound()
    {
        bound = true;
        if (pipelineSpan.isRecording() && pipeline.tryRecordOperators()) {
            var accounting = context.getV2Accounting();
            if (accounting != null) {
                pipelineSpan.setAttribute(TrinoAttributes.V2_OPERATORS, accounting.operators().stream()
                        .map(operator -> operator.operatorId() + ":" + operator.operatorType())
                        .collect(toImmutableList()));
            }
        }
        // All shared structures have registered this reader, so the last binding can close admission.
        driverCreated.run();
    }
}
