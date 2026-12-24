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
import io.trino.execution.TaskPipeline;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/// A pipeline owns its factories until the last driver binds, including across gaps between splits.
public final class PipelinePlan
        implements TaskPipeline
{
    private final int pipelineId;
    private final boolean inputDriver;
    private final boolean outputDriver;
    private final Optional<PlanNodeId> sourceId;
    private final OptionalInt driverInstances;
    private final EndpointFactory<Source> source;
    private final List<OperatorFactory> operators;
    private final EndpointFactory<Sink> sink;
    private final Optional<RemoteSplitReceiver> remoteSplitReceiver;
    private final UncheckedCloser factories;
    private final AtomicBoolean operatorsRecorded = new AtomicBoolean();

    private volatile boolean closed;

    private PipelinePlan(
            int pipelineId,
            boolean inputDriver,
            boolean outputDriver,
            Optional<PlanNodeId> sourceId,
            EndpointFactory<Source> source,
            EndpointFactory<Sink> sink,
            OptionalInt driverInstances,
            Builder builder)
    {
        this.pipelineId = pipelineId;
        this.inputDriver = inputDriver;
        this.outputDriver = outputDriver;
        this.sourceId = requireNonNull(sourceId, "sourceId is null");
        this.driverInstances = requireNonNull(driverInstances, "driverInstances is null");
        this.source = requireNonNull(source, "source is null");
        this.operators = ImmutableList.copyOf(builder.operators);
        this.sink = requireNonNull(sink, "sink is null");
        this.remoteSplitReceiver = builder.remoteSplitReceiver;
        checkArgument(remoteSplitReceiver.isEmpty() || (sourceId.isPresent() && driverInstances.isPresent()), "Remote input requires a source ID and fixed readers");
        this.factories = builder.factories;
        factories.register(source);
        factories.register(sink);
    }

    @Override
    public int getPipelineId()
    {
        return pipelineId;
    }

    @Override
    public boolean isInputDriver()
    {
        return inputDriver;
    }

    @Override
    public boolean isOutputDriver()
    {
        return outputDriver;
    }

    @Override
    public Optional<PlanNodeId> getSourceId()
    {
        return sourceId;
    }

    @Override
    public OptionalInt getDriverInstances()
    {
        return driverInstances;
    }

    public EndpointFactory<Source> source()
    {
        return source;
    }

    public EndpointFactory<Sink> sink()
    {
        return sink;
    }

    public Optional<RemoteSplitReceiver> remoteSplitReceiver()
    {
        return remoteSplitReceiver;
    }

    public List<OperatorFactory> operators()
    {
        return operators;
    }

    public boolean tryRecordOperators()
    {
        return operatorsRecorded.compareAndSet(false, true);
    }

    @Override
    public boolean isNoMoreDrivers()
    {
        return closed;
    }

    @Override
    public synchronized void noMoreDrivers()
    {
        if (closed) {
            return;
        }
        try {
            factories.close();
        }
        finally {
            // Task completion can seal the output buffer once all factories report closed.
            closed = true;
        }
    }

    public static final class Builder
    {
        private final List<OperatorFactory> operators = new ArrayList<>();
        private final UncheckedCloser factories = UncheckedCloser.create();
        private Optional<RemoteSplitReceiver> remoteSplitReceiver = Optional.empty();

        public void remoteSplitReceiver(RemoteSplitReceiver receiver)
        {
            remoteSplitReceiver = Optional.of(requireNonNull(receiver, "receiver is null"));
        }

        void addProbe(OperatorFactory probe, UncheckedCloseable noMoreProbes)
        {
            requireNonNull(probe, "probe is null");
            registerFactory(noMoreProbes);
            add(probe);
        }

        void registerFactory(UncheckedCloseable factory)
        {
            factories.register(requireNonNull(factory, "factory is null"));
        }

        public void add(OperatorFactory operator)
        {
            operators.add(requireNonNull(operator, "operator is null"));
        }

        int operatorCount()
        {
            return operators.size();
        }

        // Factories create fresh state for each driver, so another pipeline can share them
        List<OperatorFactory> operatorsFrom(int index)
        {
            return ImmutableList.copyOf(operators.subList(index, operators.size()));
        }

        public PipelinePlan build(
                int pipelineId,
                boolean inputDriver,
                boolean outputDriver,
                Optional<PlanNodeId> sourceId,
                EndpointFactory<Source> source,
                EndpointFactory<Sink> sink,
                OptionalInt driverInstances)
        {
            return new PipelinePlan(pipelineId, inputDriver, outputDriver, sourceId, source, sink, driverInstances, this);
        }
    }
}
