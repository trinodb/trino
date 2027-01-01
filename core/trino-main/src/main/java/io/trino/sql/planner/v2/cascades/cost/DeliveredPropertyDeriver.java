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

import com.google.common.collect.Lists;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteBroadcast;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteGather;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteHash;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteMerge;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteRoundRobin;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaqueLeaf;
import io.trino.sql.planner.v2.cascades.operator.LogicalOutput;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopN;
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
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.HashWithReplicatedNulls;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Replicated;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Scattered;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Sorted;
import io.trino.sql.planner.v2.cascades.property.PhysicalPropertySet;
import io.trino.sql.planner.v2.cascades.property.PropertyPool;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.List;
import java.util.stream.IntStream;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.sql.planner.v2.cascades.cost.CoPartitioning.select;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.CHANGES_COLUMNS;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.KEEPS_ORDER;

/**
 * Derives the physical properties a {@link PhysicalOperator} delivers from those its inputs have.
 * <p>
 * Properties can mention every symbol that the {@link RowConstraints} of the output know about, even
 * one that is not an output. It may be equal to a symbol that is, or connect other properties.
 */
public final class DeliveredPropertyDeriver
{
    private DeliveredPropertyDeriver() {}

    public static PhysicalPropertySet deliveredProperties(PhysicalOperator operator, List<PhysicalPropertySet> inputs, OperatorContext context)
    {
        PropertyPool properties = context.properties();
        return switch (operator) {
            case PhysicalTableScan(_, DistributionSpec distribution) -> properties.properties(distribution);
            case PhysicalValues _ -> properties.properties(new Single());
            case PhysicalFilter _, PhysicalSecurityBarrier _, PhysicalProject _, PhysicalLimit _ -> getOnlyElement(inputs);
            // A partial step has several drivers per task, whose outputs are not merged
            case PhysicalTopN(LogicalTopN topN) when topN.isPartial() -> properties.properties(getOnlyElement(inputs).distribution());
            case PhysicalTopN(LogicalTopN topN) -> properties.properties(getOnlyElement(inputs).distribution(), topN.ordering());
            case PhysicalHashJoin(LogicalJoin join) -> properties.properties(joinDistribution(join, inputs.get(0).distribution(), inputs.get(1).distribution()));
            case PhysicalMarkIn _, PhysicalSpatialJoin _ -> properties.properties(inputs.getFirst().distribution());
            case PhysicalAggregation(LogicalAggregation aggregation) -> properties.properties(aggregationDistribution(aggregation, getOnlyElement(inputs).distribution()));
            case PhysicalUnion(LogicalUnion union) -> properties.properties(unionDistribution(union, Lists.transform(inputs, PhysicalPropertySet::distribution), context));
            case PhysicalOutput(LogicalOutput output) -> switch (output.consumer()) {
                case CLIENT -> getOnlyElement(inputs);
                case COORDINATOR -> properties.properties(new Single());
            };
            case PhysicalTableWriter _ -> properties.properties(withoutKeys(getOnlyElement(inputs).distribution()));
            case PhysicalExchangeTableWriter _ -> properties.properties(new Distributed());
            case PhysicalOpaqueLeaf(LogicalOpaqueLeaf leaf) -> properties.properties(leaf.distribution());
            case PhysicalGroupId _, PhysicalTopNRanking _, PhysicalDistinctLimit _ -> properties.properties(getOnlyElement(inputs).distribution());
            case PhysicalOpaque(LogicalOpaque opaque) when opaque.has(CHANGES_COLUMNS) -> properties.properties(withoutKeys(getOnlyElement(inputs).distribution()));
            case PhysicalOpaque(LogicalOpaque opaque) when opaque.has(KEEPS_ORDER) -> getOnlyElement(inputs);
            case PhysicalOpaque _ -> properties.properties(getOnlyElement(inputs).distribution());
            case PhysicalSort(Sorted ordering) -> properties.properties(getOnlyElement(inputs).distribution(), ordering);
            case EnforceRemoteGather _ -> properties.properties(new Single());
            case EnforceRemoteMerge(Sorted ordering) -> properties.properties(new Single(), ordering);
            case EnforceRemoteHash(IntImmutableList keys, PartitioningHandle function, boolean replicateNulls) when replicateNulls -> properties.properties(new HashWithReplicatedNulls(getOnlyElement(keys), function));
            case EnforceRemoteHash(IntImmutableList keys, PartitioningHandle function, _) -> properties.properties(new Hash(keys, function));
            case EnforceRemoteBroadcast _ -> properties.properties(new Broadcast());
            case EnforceRemoteRoundRobin _, PhysicalExchangeUnion _ -> properties.properties(new Distributed());
        };
    }

    private static DistributionSpec joinDistribution(LogicalJoin join, DistributionSpec left, DistributionSpec right)
    {
        return switch (join.type()) {
            case INNER, LEFT, LEFT_SEMI, LEFT_ANTI, LEFT_MARK -> left;
            case RIGHT, RIGHT_SEMI, RIGHT_ANTI, RIGHT_MARK -> right;
            // both sides add rows of nulls, so neither side's keys describe all rows
            case FULL -> withoutKeys(left);
        };
    }

    private static DistributionSpec aggregationDistribution(LogicalAggregation aggregation, DistributionSpec input)
    {
        // Every task that runs a partial step returns a row for a global grouping set, whatever its partition is
        return !aggregation.isComplete() && aggregation.hasGlobalGroupingSet() ? withoutKeys(input) : input;
    }

    private static DistributionSpec withoutKeys(DistributionSpec distribution)
    {
        return switch (distribution) {
            case Hash hash -> hash.withoutKeys();
            case Colocated colocated -> colocated.withoutKeys();
            case Any _, Single _, Scattered _, Replicated _ -> distribution;
        };
    }

    private static DistributionSpec unionDistribution(LogicalUnion union, List<DistributionSpec> inputs, OperatorContext context)
    {
        return switch (inputs.getFirst()) {
            case Hash(IntImmutableList keys, PartitioningHandle function) -> {
                IntImmutableList columns = new IntImmutableList(IntStream.range(0, keys.size())
                        .flatMap(key -> IntStream.range(0, union.output().size())
                                .filter(column -> areHashedOnColumn(union, inputs, new HashKey(key, keys.size(), function), column, context))
                                .limit(1))
                        .toArray());
                // Inputs that are hashed on different columns have matching rows on different tasks
                yield columns.size() == keys.size() ? new Hash(select(union.output(), columns), function) : withoutKeys(inputs.getFirst());
            }
            // Rows with equal keys can be on another task for each of the inputs
            case Colocated colocated -> colocated.withoutKeys();
            // The other inputs were asked for the same
            case Any _, Single _, Scattered _, Replicated _ -> inputs.getFirst();
        };
    }

    /**
     * Returns whether a column of a union holds the given key of the hash that every input is partitioned by.
     */
    private static boolean areHashedOnColumn(LogicalUnion union, List<DistributionSpec> inputs, HashKey hashKey, int column, OperatorContext context)
    {
        return IntStream.range(0, inputs.size())
                .allMatch(input -> inputs.get(input) instanceof Hash(IntImmutableList keys, PartitioningHandle function) &&
                        function.equals(hashKey.function()) &&
                        keys.size() == hashKey.keyCount() &&
                        context.input(input).constraints().areEqual(keys.getInt(hashKey.position()), union.inputSymbols().get(input).getInt(column)));
    }

    private record HashKey(int position, int keyCount, PartitioningHandle function) {}
}
