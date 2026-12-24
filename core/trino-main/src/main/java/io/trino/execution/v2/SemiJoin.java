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
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.ChannelSet;
import io.trino.operator.ChannelSet.ChannelSetBuilder;
import io.trino.operator.ReferenceCount;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static java.util.Objects.requireNonNull;

/// One task's single build and all its probe drivers, including separately scheduled splits.
public final class SemiJoin
{
    private final Type buildType;
    private final TypeOperators typeOperators;
    // The probe factory holds the first reference across gaps between splits.
    private final ReferenceCount probes = new ReferenceCount(1);
    private final Optional<JoinDomainCollector> collector;
    // Set after the build's filter was delivered and its set published
    private final SettableFuture<Void> ready = SettableFuture.create();

    @GuardedBy("this")
    private boolean buildCreated;
    // Pipelines that can still create probe operators, starting with the main pipeline.
    @GuardedBy("this")
    private int probePipelines = 1;
    @GuardedBy("this")
    private boolean primaryPipelineClosed;
    private volatile SettableFuture<ChannelSet> build = SettableFuture.create();

    public SemiJoin(Type buildType, TypeOperators typeOperators)
    {
        this(buildType, typeOperators, Optional.empty());
    }

    /// The collector receives the build rows before the set is published, so its filter
    /// is delivered before any probe or waiting local scan sees the build.
    public SemiJoin(Type buildType, TypeOperators typeOperators, Optional<JoinDomainCollector> collector)
    {
        this.buildType = requireNonNull(buildType, "buildType is null");
        this.typeOperators = requireNonNull(typeOperators, "typeOperators is null");
        this.collector = requireNonNull(collector, "collector is null");
    }

    public EndpointFactory<Sink> buildFactory(int operatorId, PlanNodeId planNodeId, int setChannel)
    {
        checkArgument(setChannel >= 0, "setChannel is negative");
        return new EndpointFactory<>(operatorId, planNodeId, SetBuilderSink.class.getSimpleName(), context -> createBuild(context, setChannel), this::noMoreBuilds);
    }

    private synchronized Sink createBuild(ExecutionContext context, int setChannel)
    {
        checkState(!buildCreated, "Build driver already created");
        buildCreated = true;
        SetBuilderSink sink = new SetBuilderSink(context, setChannel);
        // The only build driver has registered its shard. It has not started, so nothing publishes here.
        collector.ifPresent(JoinDomainCollector::noMoreShards);
        return sink;
    }

    private synchronized void noMoreBuilds()
    {
        if (!buildCreated) {
            build.cancel(false);
            ready.cancel(false);
        }
    }

    /// Completes once the build's filter was delivered and its set published. Fails
    /// a waiting scan when the build ends without publishing.
    ListenableFuture<Void> localBuildReady()
    {
        return nonCancellationPropagating(ready);
    }

    public OperatorFactory probeFactory(int operatorId, PlanNodeId planNodeId, int probeChannel)
    {
        checkArgument(probeChannel >= 0, "probeChannel is negative");
        return new OperatorFactory(operatorId, planNodeId, HashSemiJoinOperator.class.getSimpleName(), context -> createProbe(context, probeChannel));
    }

    private synchronized Operator createProbe(ExecutionContext context, int probeChannel)
    {
        checkState(probePipelines > 0, "Probe factory is closed");
        return new HashSemiJoinOperator(context, build, probeChannel, probes);
    }

    public void noMoreProbes()
    {
        boolean last;
        synchronized (this) {
            if (primaryPipelineClosed) {
                return;
            }
            primaryPipelineClosed = true;
            last = --probePipelines == 0;
        }
        if (last) {
            probes.release();
        }
    }

    UncheckedCloseable addProbePipeline()
    {
        synchronized (this) {
            checkState(probePipelines > 0, "Probe factory is closed");
            probePipelines++;
        }
        var closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                boolean last;
                synchronized (this) {
                    last = --probePipelines == 0;
                }
                if (last) {
                    probes.release();
                }
            }
        };
    }

    private void publish(ChannelSet set, LocalMemoryContext memory)
    {
        checkState(build.set(set), "Set already published");
        // The task retains its factories for diagnostics. Drop their reference to the
        // completed future together with the reservation after the last probe closes.
        probes.getFreeFuture().addListener(() -> {
            build = null;
            memory.close();
        }, directExecutor());
        ready.set(null);
    }

    private final class SetBuilderSink
            implements Sink
    {
        private final ExecutionContext context;
        private final int setChannel;
        // Registered as the driver is created, before the build factory can close
        @Nullable
        private final JoinDomainCollector.Shard shard;
        private LocalMemoryContext memory;
        private ChannelSetBuilder builder;
        private boolean published;

        private SetBuilderSink(ExecutionContext context, int setChannel)
        {
            this.context = context;
            this.setChannel = setChannel;
            this.shard = collector.map(present -> present.shard(context)).orElse(null);
        }

        @Override
        public void start()
        {
            // Like stock's set builder, a build that collects a filter finishes even after
            // every probe has, so the coordinator still completes the filter
            if (shard == null) {
                context.control().stopWhen(probes.getFreeFuture());
                context.checkpoint();
            }
            else {
                context.waitForMemory();
            }
            memory = context.newSharedMemoryContext(SetBuilderSink.class.getSimpleName());
            // wait for the reservation of a growth before the set allocates it
            builder = new ChannelSetBuilder(buildType, typeOperators, memory, future -> context.await(future, MEMORY));
            context.await(builder.getMemoryFuture(), MEMORY);
        }

        @Override
        public boolean emit(Batch input)
        {
            if (shard != null) {
                // The shard charges this operator for its collected values
                context.waitForMemory();
                shard.add(input, context::waitForMemory);
            }
            // The set copies each value it adds, so the build reads only its
            // key from the borrowed input and keeps nothing after return.
            builder.addAll(input.block(setChannel));
            // The last page can grow the set. There may be no next input before publication.
            context.await(builder.getMemoryFuture(), MEMORY);
            return true;
        }

        @Override
        public void finish()
        {
            if (shard != null) {
                context.waitForMemory();
                // Delivers the filter, including NONE for an empty build
                shard.finish();
            }
            context.checkpoint();
            ChannelSet set = builder.build();
            builder = null;
            context.recordOutput(set.getEstimatedSizeInBytes(), set.size());
            publish(set, memory);
            published = true;
        }

        @Override
        public void close()
        {
            try {
                if (!published) {
                    builder = null;
                    build.cancel(false);
                    ready.cancel(false);
                    if (memory != null) {
                        memory.close();
                    }
                }
            }
            finally {
                if (shard != null) {
                    shard.close();
                }
            }
        }
    }
}
