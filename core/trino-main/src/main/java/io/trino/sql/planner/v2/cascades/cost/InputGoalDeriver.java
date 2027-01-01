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
package io.trino.sql.planner.v2.cascades.cost;

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteBroadcast;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteGather;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteHash;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteMerge;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteRoundRobin;
import io.trino.sql.planner.v2.cascades.operator.EnforcerOperator;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalDistinctLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.TaskInput.AllRows;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.TaskInput.AnyRows;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.TaskInput.WholeGroups;
import io.trino.sql.planner.v2.cascades.operator.LogicalOutput;
import io.trino.sql.planner.v2.cascades.operator.LogicalSpatialJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableWriter;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopN;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopNRanking;
import io.trino.sql.planner.v2.cascades.operator.LogicalUnion;
import io.trino.sql.planner.v2.cascades.operator.PhysicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.PhysicalDistinctLimit;
import io.trino.sql.planner.v2.cascades.operator.PhysicalExchangeTableWriter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalExchangeUnion;
import io.trino.sql.planner.v2.cascades.operator.PhysicalFilter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalGroupId;
import io.trino.sql.planner.v2.cascades.operator.PhysicalHashJoin;
import io.trino.sql.planner.v2.cascades.operator.PhysicalLimit;
import io.trino.sql.planner.v2.cascades.operator.PhysicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOpaque;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOpaqueLeaf;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOutput;
import io.trino.sql.planner.v2.cascades.operator.PhysicalProject;
import io.trino.sql.planner.v2.cascades.operator.PhysicalSecurityBarrier;
import io.trino.sql.planner.v2.cascades.operator.PhysicalSort;
import io.trino.sql.planner.v2.cascades.operator.PhysicalSpatialJoin;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTableScan;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTableWriter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTopN;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTopNRanking;
import io.trino.sql.planner.v2.cascades.operator.PhysicalUnion;
import io.trino.sql.planner.v2.cascades.operator.PhysicalValues;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Any;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Broadcast;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Colocated;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Distributed;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Exchanged;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.HashWithReplicatedNulls;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Replicated;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Scattered;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Source;
import io.trino.sql.planner.v2.cascades.property.InputGoals;
import io.trino.sql.planner.v2.cascades.property.LocalGroupingSpec;
import io.trino.sql.planner.v2.cascades.property.LocalGroupingSpec.Grouped;
import io.trino.sql.planner.v2.cascades.property.LocalGroupingSpec.Ungrouped;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Sorted;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Unordered;
import io.trino.sql.planner.v2.cascades.property.PhysicalPropertySet;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.List;
import java.util.Optional;
import java.util.function.IntFunction;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.v2.cascades.cost.CoPartitioning.allPositions;
import static io.trino.sql.planner.v2.cascades.cost.CoPartitioning.findPositions;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.Replication.NOT_ALLOWED;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.canPartition;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.canRunOnSingleTask;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.replication;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.KEEPS_ORDER;
import static java.util.Collections.nCopies;

/**
 * Derives what the inputs of a {@link PhysicalOperator} have to look like, so that the operator works
 * and its output reaches a goal.
 */
public final class InputGoalDeriver
{
    private InputGoalDeriver() {}

    /**
     * Returns the ways to run an operator that may reach a goal. The search keeps those whose
     * {@link DeliveredPropertyDeriver#deliveredProperties delivered properties} satisfy the goal. An operator that has only one
     * way to run, such as a scan or the final step of a limit, returns it for every goal. If no way is left, the search has to
     * add an {@link EnforcerOperator}.
     *
     * @param required the properties to reach. The distribution is never {@link Any}, because the
     *         search looks for the best single-task and the best distributed plan separately.
     */
    public static List<InputGoals> inputGoals(PhysicalOperator operator, PhysicalPropertySet required, OperatorContext context)
    {
        return switch (operator) {
            // The drivers of a task exchange or return the rows in any order
            case PhysicalHashJoin _, PhysicalMarkIn _, PhysicalSpatialJoin _, PhysicalAggregation _, PhysicalUnion _ when !required.isArbitraryOrder() -> ImmutableList.of();
            case PhysicalTableScan _, PhysicalValues _, PhysicalOpaqueLeaf _ -> only(InputGoals.none());
            case PhysicalFilter _, PhysicalSecurityBarrier _, PhysicalProject _ -> passThrough(required, context);
            case PhysicalLimit(LogicalLimit limit) when limit.partial() -> passThrough(required, context);
            case PhysicalLimit(LogicalLimit limit) -> only(context.inputGoal(0, new Single(), limit.inputOrdering(), new Ungrouped()));
            case PhysicalTopN(LogicalTopN topN) when topN.isPartial() -> passThroughUnordered(required, context);
            case PhysicalTopN _ -> only(context.inputGoal(0, new Single()));
            case PhysicalHashJoin(LogicalJoin join) -> joinInputGoals(join, required, context);
            case PhysicalMarkIn(LogicalMarkIn markIn) -> markInInputGoals(markIn, required, context);
            case PhysicalSpatialJoin(LogicalSpatialJoin join) -> spatialJoinInputGoals(join, required, context);
            case PhysicalAggregation(LogicalAggregation aggregation) -> aggregationInputGoals(aggregation, required, context);
            case PhysicalUnion(LogicalUnion union) -> unionInputGoals(union, required, context);
            case PhysicalExchangeUnion(LogicalUnion union) -> only(new InputGoals(nCopies(union.inputSymbols().size(), context.exchangeInputGoal(new Any()))));
            case PhysicalOutput(LogicalOutput output) -> outputInputGoals(output, required, context);
            case PhysicalTableWriter(LogicalTableWriter writer) -> tableWriterInputGoals(writer, required, context);
            // Without another exchange, a union of inputs that need different stages could only run on a single task
            case PhysicalExchangeTableWriter _ -> ImmutableList.of(
                    InputGoals.of(context.exchangeInputGoal(new Any())),
                    InputGoals.of(context.inputGoal(0, new Distributed())));
            case PhysicalGroupId _ -> passThroughUnordered(required, context);
            case PhysicalTopNRanking(LogicalTopNRanking ranking) when ranking.partial() -> passThroughUnordered(required, context);
            case PhysicalTopNRanking(LogicalTopNRanking ranking) when ranking.partitionBy().isEmpty() -> only(context.inputGoal(0, new Single()));
            case PhysicalTopNRanking(LogicalTopNRanking ranking) -> groupedInputGoals(ranking.partitionBy(), required, context);
            case PhysicalDistinctLimit(LogicalDistinctLimit limit) when limit.partial() -> passThroughUnordered(required, context);
            case PhysicalDistinctLimit _ -> only(context.inputGoal(0, new Single()));
            case PhysicalOpaque(LogicalOpaque opaque) -> opaqueInputGoals(opaque, required, context);
            case PhysicalSort _ -> only(context.inputGoal(0, required.distribution()));
            case EnforceRemoteGather _ -> only(context.exchangeInputGoal(new Distributed()));
            case EnforceRemoteMerge(Sorted ordering) -> only(context.properties().goalWithoutExchange(context.properties().properties(new Distributed(), ordering)));
            case EnforceRemoteHash _, EnforceRemoteBroadcast _ -> only(context.exchangeInputGoal(new Any()));
            case EnforceRemoteRoundRobin _ -> only(context.exchangeInputGoal(new Single()));
        };
    }

    private static List<InputGoals> only(OptimizationGoal... inputGoals)
    {
        return only(InputGoals.of(inputGoals));
    }

    private static List<InputGoals> only(InputGoals inputGoals)
    {
        return ImmutableList.of(inputGoals);
    }

    /**
     * Returns the way to run an operator with one input that leaves every row on its task, and keeps their order.
     */
    private static List<InputGoals> passThrough(PhysicalPropertySet required, OperatorContext context)
    {
        return passThroughGoal(0, required, context)
                .map(InputGoalDeriver::only)
                .orElse(ImmutableList.of());
    }

    /**
     * Returns the way to run an operator with one input that leaves every row on its task, but not in order.
     */
    private static List<InputGoals> passThroughUnordered(PhysicalPropertySet required, OperatorContext context)
    {
        return required.isArbitraryOrder() ? passThrough(required, context) : ImmutableList.of();
    }

    /**
     * Returns the goal for an input to have the properties required of the output, for an operator that
     * leaves the rows of this input on their tasks.
     */
    private static Optional<OptimizationGoal> passThroughGoal(int input, PhysicalPropertySet required, OperatorContext context)
    {
        LocalGroupingSpec grouping = switch (required.grouping()) {
            case Ungrouped ungrouped -> ungrouped;
            case Grouped(SymbolSet symbols) -> new Grouped(SymbolSet.copyOf(symbols.stream().map(symbol -> context.toInputSymbol(input, symbol))));
        };
        return passThroughDistribution(input, required.distribution(), context)
                .map(distribution -> context.inputGoal(
                        input,
                        distribution,
                        required.ordering().mapKeys(symbol -> context.toInputSymbol(input, symbol)),
                        grouping));
    }

    private static Optional<DistributionSpec> passThroughDistribution(int input, DistributionSpec required, OperatorContext context)
    {
        return switch (required) {
            case Any _, Single _, Scattered _ -> Optional.of(required);
            case Hash hash -> Optional.of(hash.mapKeys(key -> context.toInputSymbol(input, key)));
            case Colocated(SymbolSet keys, boolean exchanged) -> Optional.of(new Colocated(SymbolSet.copyOf(keys.stream().map(key -> context.toInputSymbol(input, key))), exchanged));
            case Replicated _ -> Optional.empty();
        };
    }

    /**
     * Returns the distribution an input needs so that rows with equal keys are on the same task, and
     * the output has the required distribution. The result is empty when that is impossible.
     * <p>
     * Being partitioned on some of the keys is enough. When the consumer of this operator can use
     * such a partitioning too, the rows only have to be exchanged once for both.
     *
     * @param keys symbols of the input. There must be at least one.
     */
    private static Optional<DistributionSpec> groupedDistribution(int input, DistributionSpec required, IntImmutableList keys, OperatorContext context)
    {
        return switch (required) {
            case Single single -> Optional.of(single);
            case Any _, Distributed _ -> Optional.of(groupedBy(keys, false, context.settings()));
            case Exchanged _ -> Optional.of(groupedBy(keys, true, context.settings()));
            case Source _, Replicated _ -> Optional.empty();
            case Hash(IntImmutableList requiredKeys, PartitioningHandle function) -> {
                IntImmutableList sharedKeys = sharedKeys(input, requiredKeys, keys, context);
                yield sharedKeys.size() == requiredKeys.size() && canGroupBy(sharedKeys, input, keys, context) ? Optional.of(new Hash(sharedKeys, function)) : Optional.empty();
            }
            case Colocated(SymbolSet requiredKeys, boolean exchanged) -> {
                IntImmutableList sharedKeys = sharedKeys(input, requiredKeys.toList(), keys, context);
                yield !sharedKeys.isEmpty() && canGroupBy(sharedKeys, input, keys, context) ? Optional.of(new Colocated(SymbolSet.copyOf(sharedKeys), exchanged)) : Optional.empty();
            }
        };
    }

    private static DistributionSpec groupedBy(IntImmutableList keys, boolean exchanged, CascadesSettings settings)
    {
        return settings.exactPartitioning() ? new Hash(keys) : new Colocated(SymbolSet.copyOf(keys), exchanged);
    }

    /**
     * Returns the required keys of the output that are also among the keys of an operator, as canonical symbols of the input.
     */
    private static IntImmutableList sharedKeys(int input, IntImmutableList requiredKeys, IntImmutableList keys, OperatorContext context)
    {
        RowConstraints constraints = context.input(input).constraints();
        SymbolSet canonicalKeys = constraints.equivalences().canonical(SymbolSet.copyOf(keys));
        return new IntImmutableList(requiredKeys.intStream()
                .map(key -> constraints.canonical(context.toInputSymbol(input, key)))
                .filter(canonicalKeys::contains)
                .toArray());
    }

    /**
     * Returns whether the session allows to group rows by partitioning them on only some of the keys.
     */
    private static boolean canGroupBy(IntImmutableList someKeys, int input, IntImmutableList keys, OperatorContext context)
    {
        return !context.settings().exactPartitioning() ||
                SymbolSet.copyOf(someKeys).equals(context.input(input).constraints().equivalences().canonical(SymbolSet.copyOf(keys)));
    }

    /**
     * Returns the way to run an operator with one input that needs rows with equal keys on the same task.
     */
    private static List<InputGoals> groupedInputGoals(IntImmutableList keys, PhysicalPropertySet required, OperatorContext context)
    {
        if (!required.isArbitraryOrder()) {
            return ImmutableList.of();
        }
        return groupedDistribution(0, required.distribution(), keys, context)
                .map(distribution -> only(context.inputGoal(0, distribution)))
                .orElse(ImmutableList.of());
    }

    private static List<InputGoals> joinInputGoals(LogicalJoin join, PhysicalPropertySet required, OperatorContext context)
    {
        if (required.distribution() instanceof Single single) {
            return singleTaskJoinInputGoals(single, canPartition(join, context.settings()), context);
        }

        ImmutableList.Builder<InputGoals> result = ImmutableList.builder();
        if (replication(join, context.input(1), context.settings()) != NOT_ALLOWED) {
            passThroughGoal(0, required, context)
                    .ifPresent(probeGoal -> result.add(InputGoals.of(probeGoal, context.inputGoal(1, new Broadcast()))));
        }
        if (canPartition(join, context.settings())) {
            for (CoPartitioning partitioning : joinPartitionings(join, required.distribution(), context)) {
                result.add(InputGoals.of(
                        context.inputGoal(0, partitioning.distribution(join.leftKeys())),
                        context.inputGoal(1, partitioning.distribution(join.rightKeys()))));
            }
        }
        return result.build();
    }

    private static List<InputGoals> singleTaskJoinInputGoals(Single single, boolean canPartition, OperatorContext context)
    {
        if (!canRunOnSingleTask(context.input(1), canPartition, context.settings())) {
            return ImmutableList.of();
        }
        return only(context.inputGoal(0, single), context.inputGoal(1, single));
    }

    /**
     * Returns the ways to partition both inputs of a join on some of its clauses, so that the output has
     * the required distribution.
     */
    private static List<CoPartitioning> joinPartitionings(LogicalJoin join, DistributionSpec required, OperatorContext context)
    {
        IntImmutableList allClauses = allPositions(join.leftKeys());
        IntImmutableList clauses = switch (required) {
            case Single _, Source _, Replicated _ -> IntImmutableList.of();
            case Any _, Distributed _, Exchanged _ -> allClauses;
            case Hash hash -> findClauses(join, hash.keys(), context);
            case Colocated colocated -> findClauses(join, colocated.keys().toList(), context);
        };
        List<CoPartitioning> partitionings = CoPartitioning.partitionings(ImmutableList.of(join.leftKeys(), join.rightKeys()), clauses, required, context);
        if (!context.settings().exactPartitioning()) {
            return partitionings;
        }
        return partitionings.stream()
                .filter(partitioning -> partitioning.isOnAll(allClauses))
                .collect(toImmutableList());
    }

    /**
     * Returns the position of the join clause for each required partitioning key that has one.
     */
    private static IntImmutableList findClauses(LogicalJoin join, IntImmutableList requiredKeys, OperatorContext context)
    {
        return switch (join.type()) {
            case INNER, LEFT, LEFT_SEMI, LEFT_ANTI, LEFT_MARK -> findPositions(requiredKeys, join.leftKeys(), context.output().constraints());
            case RIGHT, RIGHT_SEMI, RIGHT_ANTI, RIGHT_MARK -> findPositions(requiredKeys, join.rightKeys(), context.output().constraints());
            // both sides add rows of nulls, so the output is not partitioned on either side's keys
            case FULL -> IntImmutableList.of();
        };
    }

    private static List<InputGoals> markInInputGoals(LogicalMarkIn markIn, PhysicalPropertySet required, OperatorContext context)
    {
        if (required.distribution() instanceof Single single) {
            return singleTaskJoinInputGoals(single, canPartition(context.settings()), context);
        }

        ImmutableList.Builder<InputGoals> result = ImmutableList.builder();
        if (replication(context.input(1), context.settings()) != NOT_ALLOWED) {
            passThroughGoal(0, required, context)
                    .ifPresent(sourceGoal -> result.add(InputGoals.of(sourceGoal, context.inputGoal(1, new Broadcast()))));
        }
        if (canPartition(context.settings())) {
            IntImmutableList sourceKey = IntImmutableList.of(markIn.sourceKey());
            if (groupedDistribution(0, required.distribution(), sourceKey, context).isPresent()) {
                for (CoPartitioning partitioning : CoPartitioning.partitionings(ImmutableList.of(sourceKey), allPositions(sourceKey), required.distribution(), context)) {
                    result.add(InputGoals.of(
                            context.inputGoal(0, partitioning.distribution(sourceKey)),
                            // every task needs to know whether the filtering source has a null, and whether it has any row
                            context.inputGoal(1, new HashWithReplicatedNulls(markIn.filteringSourceKey(), partitioning.function()))));
                }
            }
        }
        return result.build();
    }

    private static List<InputGoals> spatialJoinInputGoals(LogicalSpatialJoin join, PhysicalPropertySet required, OperatorContext context)
    {
        if (required.distribution() instanceof Single single) {
            // A task that has all partitions only joins rows of the same one
            return singleTaskJoinInputGoals(single, join.leftPartition().isPresent(), context);
        }
        if (join.leftPartition().isEmpty()) {
            // There is no other way to run the join on several tasks, however large the build side is
            return passThroughGoal(0, required, context)
                    .map(probeGoal -> only(probeGoal, context.inputGoal(1, new Broadcast())))
                    .orElse(ImmutableList.of());
        }
        return switch (required.distribution()) {
            case Any _, Distributed _, Exchanged _ -> only(
                    context.inputGoal(0, new Hash(IntImmutableList.of(join.leftPartition().orElseThrow()))),
                    context.inputGoal(1, new Hash(IntImmutableList.of(join.rightPartition().orElseThrow()))));
            // Nothing above the join is grouped by its partitions
            case Single _, Hash _, Colocated _, Source _, Replicated _ -> ImmutableList.of();
        };
    }

    private static List<InputGoals> aggregationInputGoals(LogicalAggregation aggregation, PhysicalPropertySet required, OperatorContext context)
    {
        Optional<DistributionSpec> distribution = aggregationInputDistribution(aggregation, required.distribution(), context);
        if (distribution.isEmpty()) {
            return ImmutableList.of();
        }
        InputGoals hashed = InputGoals.of(context.inputGoal(0, distribution.get()));
        if (aggregation.groupingKeys().isEmpty() || aggregation.groupingSetCount() > 1) {
            return only(hashed);
        }
        LocalGroupingSpec grouping = new Grouped(SymbolSet.copyOf(aggregation.groupingKeys()));
        InputGoals streaming = InputGoals.of(context.inputGoal(0, distribution.get(), new Unordered(), grouping));
        return ImmutableList.of(streaming, hashed);
    }

    private static Optional<DistributionSpec> aggregationInputDistribution(LogicalAggregation aggregation, DistributionSpec required, OperatorContext context)
    {
        if (!aggregation.isComplete()) {
            return switch (required) {
                case Any _, Scattered _ -> Optional.of(required);
                // This saves the drivers of a task from exchanging all rows with each other
                case Hash _, Colocated _ -> aggregation.hasGlobalGroupingSet() ? Optional.empty() : passThroughDistribution(0, required, context);
                // The drivers of the task share the partial step
                case Single _ -> Optional.of(required);
                case Replicated _ -> Optional.empty();
            };
        }
        if (aggregation.isGlobal() || (aggregation.step() == SINGLE && aggregation.hasGlobalGroupingSet())) {
            // One task has to produce the row of a global grouping set, even when there is no input
            return Optional.of(new Single());
        }
        return groupedDistribution(0, required, aggregation.groupingKeys(), context);
    }

    private static List<InputGoals> unionInputGoals(LogicalUnion union, PhysicalPropertySet required, OperatorContext context)
    {
        return switch (required.distribution()) {
            case Single single -> only(sameForAllInputs(union, single, context));
            // One stage can run several scans, scan several tables with the same buckets, or read from several exchanges
            case Any _, Distributed _ -> ImmutableList.<InputGoals>builder()
                    .addAll(scanUnionInputGoals(union, context))
                    .addAll(bucketUnionInputGoals(union, context))
                    .add(sameForAllInputs(union, new Exchanged(), context))
                    .build();
            case Source _ -> scanUnionInputGoals(union, context);
            case Exchanged exchanged -> only(sameForAllInputs(union, exchanged, context));
            case Hash hash -> hashUnionInputGoals(union, hash.keys(), hash, context);
            case Colocated colocated -> hashUnionInputGoals(union, colocated.keys().toList(), colocated, context);
            case Replicated _ -> ImmutableList.of();
        };
    }

    private static List<InputGoals> scanUnionInputGoals(LogicalUnion union, OperatorContext context)
    {
        return union.singleCatalog() ? only(sameForAllInputs(union, new Source(), context)) : ImmutableList.of();
    }

    /**
     * Returns the ways to run inputs that are grouped by the same buckets of their tables, without an exchange above any of them.
     * An input without such a table is not sent to the buckets of the others. There can be few of them, and its keys can be skewed there.
     */
    private static List<InputGoals> bucketUnionInputGoals(LogicalUnion union, OperatorContext context)
    {
        return CoPartitioning.sharedTablePartitionings(union.inputSymbols(), context).stream()
                .map(partitioning -> forEachInput(union, input -> context.inputGoalWithoutExchange(input, partitioning.distribution(union.inputSymbols().get(input)))))
                .collect(toImmutableList());
    }

    private static InputGoals sameForAllInputs(LogicalUnion union, DistributionSpec distribution, OperatorContext context)
    {
        return forEachInput(union, input -> context.inputGoal(input, distribution));
    }

    private static InputGoals forEachInput(LogicalUnion union, IntFunction<OptimizationGoal> goal)
    {
        return new InputGoals(IntStream.range(0, union.inputSymbols().size())
                .mapToObj(goal)
                .collect(toImmutableList()));
    }

    /**
     * All inputs have to be hashed on the same output columns. An input that is free to choose some
     * of the columns could make a different choice than the others.
     */
    private static List<InputGoals> hashUnionInputGoals(LogicalUnion union, IntImmutableList keys, DistributionSpec required, OperatorContext context)
    {
        IntImmutableList columns = findPositions(keys, union.output(), context.output().constraints());
        if (columns.size() < keys.size()) {
            return ImmutableList.of();
        }
        return CoPartitioning.partitionings(union.inputSymbols(), columns, required, context).stream()
                .map(partitioning -> forEachInput(union, input -> context.inputGoal(input, partitioning.distribution(union.inputSymbols().get(input)))))
                .collect(toImmutableList());
    }

    private static List<InputGoals> outputInputGoals(LogicalOutput output, PhysicalPropertySet required, OperatorContext context)
    {
        if (output.ordering() instanceof Sorted) {
            // This is the same for the coordinator, so that EXPLAIN ANALYZE runs the plan of the query below its own exchange
            return only(context.inputGoal(0, new Single(), output.ordering(), new Ungrouped()));
        }
        return switch (output.consumer()) {
            case CLIENT -> only(context.inputGoal(0, context.settings().forceSingleNodeOutput() ? new Single() : required.distribution()));
            // The plan has an exchange below this operator, which accepts any distribution
            case COORDINATOR -> only(context.exchangeInputGoal(new Any()));
        };
    }

    /**
     * Returns the way to write rows on the tasks that have them. If the writer has an exchange, this is only
     * possible when a table that is read has the same buckets as the one that is written.
     * <p>
     * No exchange may be added for the buckets here. The one of the writer knows how many tasks should write, and
     * a join or an aggregation must not be sent to buckets that only the written table has: there can be few of
     * them, and the connector does not promise that equal values are in the same one.
     */
    private static List<InputGoals> tableWriterInputGoals(LogicalTableWriter writer, PhysicalPropertySet required, OperatorContext context)
    {
        if (writer.exchange().isEmpty()) {
            return passThroughUnordered(required, context);
        }
        return writer.acceptedDistribution()
                .filter(distribution -> context.tablePartitionings().stream()
                        .anyMatch(partitioning -> partitioning.satisfies(distribution, context.input(0).constraints())))
                .map(distribution -> only(context.inputGoalWithoutExchange(0, distribution)))
                .orElse(ImmutableList.of());
    }

    private static List<InputGoals> opaqueInputGoals(LogicalOpaque opaque, PhysicalPropertySet required, OperatorContext context)
    {
        return switch (opaque.taskInput()) {
            case AnyRows _ -> opaque.has(KEEPS_ORDER) ? passThrough(required, context) : passThroughUnordered(required, context);
            case WholeGroups(IntImmutableList keys) -> groupedInputGoals(keys, required, context);
            case AllRows _ -> only(context.inputGoal(0, new Single(), opaque.inputOrdering(), new Ungrouped()));
        };
    }
}
