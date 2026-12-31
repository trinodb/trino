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
import io.airlift.units.DataSize;
import io.trino.operator.BloomFilterBuildSource;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PartitionFunction;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.RuntimeConstraintWiringContext;
import io.trino.operator.TaskContext;
import io.trino.operator.output.PartitionArguments;
import io.trino.operator.output.PartitionedOutputBloomFilter;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.SemiJoinNode;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.operator.join.JoinUtils.findBloomFilterSemiJoins;
import static io.trino.operator.join.JoinUtils.isBloomFilterJoin;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static java.util.Objects.requireNonNull;

/// Wires one task into the Bloom filters by which a partitioned join drops its unmatched probe rows before the shuffle. The
/// task's joins build filters of their keys, and its output applies the filter of the join that reads it.
///
/// The stock planner routes a join's request from operator to operator down its probe pipeline. The nodes of the plan
/// decide the same route, so V2 follows them instead: the request reaches a remote source through filters, plain
/// projections and local exchanges, and any other node stops it.
final class BloomFilterWiring
{
    private final TaskContext task;
    private final RuntimeConstraintWiringContext context;
    // Absent when the stage has no system partition count, such as one bucketed by a connector, and so no join of the stage
    // can build a filter
    private final OptionalInt stagePartitionCount;
    private final Set<PlanNodeId> filteringSemiJoins;
    private final DataSize maxFilterSize;
    private final NullSafeHashCompiler hashCompiler;
    private Optional<PartitionedOutputBloomFilter> outputFilter = Optional.empty();

    BloomFilterWiring(TaskContext task, PlanFragment fragment, DataSize maxFilterSize, NullSafeHashCompiler hashCompiler)
    {
        this.task = requireNonNull(task, "task is null");
        this.context = new RuntimeConstraintWiringContext(task.getRuntimeConstraintManager(), task.getSession());
        this.stagePartitionCount = fragment.getPartitionCount();
        this.filteringSemiJoins = findBloomFilterSemiJoins(fragment.getRoot());
        this.maxFilterSize = requireNonNull(maxFilterSize, "maxFilterSize is null");
        this.hashCompiler = requireNonNull(hashCompiler, "hashCompiler is null");
    }

    /// The build sinks of the join, which build its Bloom filter when some task can apply it.
    ///
    /// @param buildKeyChannels the channels of each sink's input that hold the given build columns
    List<EndpointFactory<Sink>> joinBuild(JoinNode join, List<EndpointFactory<Sink>> builds, Function<List<Symbol>, List<List<Integer>>> buildKeyChannels)
    {
        if (!isBloomFilterJoin(join)) {
            return builds;
        }
        List<Symbol> buildKeys = join.getCriteria().stream().map(EquiJoinClause::getRight).collect(toImmutableList());
        return build(
                join.getId(),
                join.getLeft(),
                join.getCriteria().stream().map(EquiJoinClause::getLeft).collect(toImmutableList()),
                buildKeys,
                builds,
                buildKeyChannels);
    }

    EndpointFactory<Sink> semiJoinBuild(SemiJoinNode join, EndpointFactory<Sink> build, int buildKeyChannel)
    {
        if (!filteringSemiJoins.contains(join.getId())) {
            return build;
        }
        return build(
                join.getId(),
                join.getSource(),
                ImmutableList.of(join.getSourceJoinSymbol()),
                ImmutableList.of(join.getFilteringSourceJoinSymbol()),
                ImmutableList.of(build),
                _ -> ImmutableList.of(ImmutableList.of(buildKeyChannel))).getFirst();
    }

    private List<EndpointFactory<Sink>> build(
            PlanNodeId joinId,
            PlanNode probe,
            List<Symbol> probeKeys,
            List<Symbol> buildKeys,
            List<EndpointFactory<Sink>> builds,
            Function<List<Symbol>, List<List<Integer>>> buildKeyChannels)
    {
        if (stagePartitionCount.isEmpty() || !request(joinId, probe, probeKeys)) {
            return builds;
        }
        var source = new BloomFilterBuildSource(
                joinId,
                buildKeys.stream().map(Symbol::type).collect(toImmutableList()),
                // Each sink hands over a page of only the keys
                IntStream.range(0, buildKeys.size()).boxed().collect(toImmutableList()),
                stagePartitionCount.orElseThrow(),
                maxFilterSize.toBytes(),
                OptionalInt.empty(),
                hashCompiler);
        source.completeWiring(context);
        return BloomFilterBuildSink.createFactories(task, source, builds, buildKeyChannels.apply(buildKeys));
    }

    // Requests the join's filter on every remote source that carries its probe keys unchanged. Returns whether any does.
    private boolean request(PlanNodeId joinId, PlanNode node, List<Symbol> keys)
    {
        return switch (node) {
            case RemoteSourceNode remote -> {
                List<Integer> channels = keys.stream().map(remote.getOutputSymbols()::indexOf).collect(toImmutableList());
                context.bindRemoteSource(remote.getSourceFragmentIds(), RuntimeConstraintRequest.bloomFilter(joinId, channels));
                yield true;
            }
            case FilterNode filter -> request(joinId, filter.getSource(), keys);
            case ProjectNode project when keys.stream().allMatch(key -> project.getAssignments().get(key) instanceof Reference) -> {
                List<Symbol> sourceKeys = keys.stream()
                        .map(key -> Symbol.from(project.getAssignments().get(key)))
                        .collect(toImmutableList());
                yield request(joinId, project.getSource(), sourceKeys);
            }
            case ExchangeNode exchange when exchange.getScope() == LOCAL -> {
                boolean requested = false;
                for (int i = 0; i < exchange.getSources().size(); i++) {
                    List<Symbol> inputs = exchange.getInputs().get(i);
                    requested |= request(joinId, exchange.getSources().get(i), keys.stream()
                            .map(key -> inputs.get(exchange.getOutputSymbols().indexOf(key)))
                            .collect(toImmutableList()));
                }
                yield requested;
            }
            default -> false;
        };
    }

    /// The filter of the task's partitioned output, which applies the first request that fits its partitioning.
    PartitionedOutputBloomFilter partitionedOutput(List<Type> types, PartitionFunction partitionFunction, PartitionArguments arguments, boolean replicatesAnyRow, boolean rebalancesSkewedPartitions)
    {
        var filter = new PartitionedOutputBloomFilter(
                types,
                partitionFunction,
                arguments.channels(),
                arguments.constants(),
                replicatesAnyRow,
                arguments.nullChannel(),
                rebalancesSkewedPartitions,
                hashCompiler);
        outputFilter = Optional.of(filter);
        return filter;
    }

    /// Completes the wiring once every join and the output are bound. From then on the task takes the requests of the
    /// joins that read its output.
    void complete()
    {
        context.registerOutput(request -> {
            if (outputFilter.isEmpty() || !outputFilter.orElseThrow().bind(request, context)) {
                context.stop("TaskOutput", request);
            }
        });
    }
}
