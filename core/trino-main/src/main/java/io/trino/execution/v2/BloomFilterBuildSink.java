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

import com.google.common.primitives.Ints;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.operator.BloomFilterBuildSource;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/// The sink of a join's build, which inserts the build keys into the join's Bloom filter before the build stages or
/// spills their rows. The filter is complete once every build driver read its input, and does not wait for the build.
final class BloomFilterBuildSink
        implements Sink
{
    /// The sinks of one join's build, `builds`, which all insert into the filter of `source`. A build has several when
    /// each producer of its local exchange stages its own rows.
    ///
    /// @param keyChannels for each sink, the channels of its input that hold the build keys, in the filter's order
    static List<EndpointFactory<Sink>> createFactories(TaskContext task, BloomFilterBuildSource source, List<EndpointFactory<Sink>> builds, List<List<Integer>> keyChannels)
    {
        checkArgument(!builds.isEmpty() && builds.size() == keyChannels.size(), "builds and keyChannels must be non-empty and the same size");
        AggregatedMemoryContext taskMemory = task.aggregateUserMemoryContext();
        AtomicInteger collectors = new AtomicInteger();
        AtomicInteger openFactories = new AtomicInteger(builds.size());
        // A factory closes once its pipelines created their last driver, or when the task ends without creating them all
        Runnable onClose = () -> {
            if (openFactories.decrementAndGet() > 0) {
                return;
            }
            if (task.isTerminatingOrDone()) {
                source.abandon();
                return;
            }
            source.noMoreCollectors(collectors.get());
        };
        return IntStream.range(0, builds.size())
                .mapToObj(i -> createFactory(source, taskMemory, builds.get(i), Ints.toArray(keyChannels.get(i)), collectors, onClose))
                .collect(toImmutableList());
    }

    private static EndpointFactory<Sink> createFactory(
            BloomFilterBuildSource source,
            AggregatedMemoryContext taskMemory,
            EndpointFactory<Sink> build,
            int[] keyChannels,
            AtomicInteger collectors,
            Runnable onClose)
    {
        return new EndpointFactory<>(
                build.operatorId(),
                build.planNodeId(),
                build.name(),
                context -> {
                    // Created first, as a sink nothing returns would stay open, while the source releases an unused collector
                    BloomFilterBuildSource.Collector collector = source.createCollector(taskMemory, context.newLocalMemoryContext(BloomFilterBuildSource.class.getSimpleName()));
                    Sink sink = build.create(context);
                    collectors.incrementAndGet();
                    return new BloomFilterBuildSink(context, sink, source, collector, keyChannels);
                },
                () -> {
                    try {
                        build.close();
                    }
                    finally {
                        onClose.run();
                    }
                });
    }

    private final ExecutionContext context;
    private final Sink build;
    private final BloomFilterBuildSource source;
    private final BloomFilterBuildSource.Collector collector;
    private final int[] keyChannels;
    @Nullable
    private OperatorMemory memory;

    private BloomFilterBuildSink(ExecutionContext context, Sink build, BloomFilterBuildSource source, BloomFilterBuildSource.Collector collector, int[] keyChannels)
    {
        this.context = requireNonNull(context, "context is null");
        this.build = requireNonNull(build, "build is null");
        this.source = requireNonNull(source, "source is null");
        this.collector = requireNonNull(collector, "collector is null");
        this.keyChannels = requireNonNull(keyChannels, "keyChannels is null");
    }

    @Override
    public void start(OptionalInt localPartition)
    {
        build.start(localPartition);
        memory = OperatorMemory.create(context);
        // The query can run without the filter, so its budget takes the filter's memory before the query fails for it
        memory.registerOwner(new SpillableOwner()
        {
            @Override
            public long reclaimableBytes()
            {
                return source.reservedBytes();
            }

            @Override
            public long reclaim(long targetBytes)
            {
                return source.abandon();
            }
        });
    }

    @Override
    public boolean emit(Batch input)
    {
        int positionCount = input.positionCount();
        if (positionCount > 0 && collector.isCollecting()) {
            collector.addInput(new Page(positionCount, input.blocks(keyChannels)));
        }
        return build.emit(input);
    }

    @Override
    public void flush()
    {
        build.flush();
    }

    @Override
    public void awaitCapacity(Runnable beforeWait)
    {
        build.awaitCapacity(beforeWait);
    }

    @Override
    public void finish()
    {
        // The build can wait for its first probe, whose rows may themselves wait for the filter
        collector.finish();
        build.finish();
    }

    @Override
    public void close()
    {
        try (Sink _ = build; OperatorMemory _ = memory) {
            collector.close();
        }
    }
}
