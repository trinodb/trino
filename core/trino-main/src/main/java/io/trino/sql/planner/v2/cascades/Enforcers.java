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
package io.trino.sql.planner.v2.cascades;

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteBroadcast;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteGather;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteHash;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteMerge;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteRoundRobin;
import io.trino.sql.planner.v2.cascades.operator.EnforcerOperator;
import io.trino.sql.planner.v2.cascades.operator.PhysicalSort;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Any;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Broadcast;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Colocated;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Distributed;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Exchanged;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.HashWithReplicatedNulls;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Source;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Sorted;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Unordered;
import io.trino.sql.planner.v2.cascades.property.PhysicalPropertySet;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.List;

import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;

/**
 * Selects the {@link EnforcerOperator}s that the search tries for a goal.
 */
public final class Enforcers
{
    private Enforcers() {}

    /**
     * Returns the operators that can reach a goal when they are applied to another plan for the same
     * group.
     */
    public static List<EnforcerOperator> enforcers(OptimizationGoal goal, GroupProperties group, CascadesSettings settings)
    {
        PhysicalPropertySet required = goal.properties();
        if (goal.exchangeAllowed()) {
            return exchanges(required, group, settings);
        }
        return switch (required.ordering()) {
            case Sorted sorted when canSort(sorted, group) -> ImmutableList.of(new PhysicalSort(sorted));
            case Sorted _, Unordered _ -> ImmutableList.of();
        };
    }

    private static List<EnforcerOperator> exchanges(PhysicalPropertySet required, GroupProperties group, CascadesSettings settings)
    {
        return switch (required.distribution()) {
            case Single _ -> switch (required.ordering()) {
                case Unordered _ -> ImmutableList.of(new EnforceRemoteGather());
                case Sorted sorted when settings.distributedSort() && canSort(sorted, group) -> ImmutableList.of(new EnforceRemoteMerge(sorted));
                case Sorted _ -> ImmutableList.of();
            };
            case Distributed _ -> ImmutableList.of(new EnforceRemoteRoundRobin());
            case Hash(IntImmutableList keys, PartitioningHandle function) when keys.intStream().allMatch(key -> hasSymbol(key, group)) -> ImmutableList.of(new EnforceRemoteHash(keys, function, false));
            case Colocated(SymbolSet keys, _) when keys.stream().allMatch(key -> hasSymbol(key, group)) -> ImmutableList.of(new EnforceRemoteHash(keys.toList(), FIXED_HASH_DISTRIBUTION, false));
            case HashWithReplicatedNulls(int key, PartitioningHandle function) when hasSymbol(key, group) -> ImmutableList.of(new EnforceRemoteHash(IntImmutableList.of(key), function, true));
            case Broadcast _ -> ImmutableList.of(new EnforceRemoteBroadcast());
            // For the others, only an operator below can decide where the rows are
            case Hash _, Colocated _, HashWithReplicatedNulls _, Any _, Source _, Exchanged _ -> ImmutableList.of();
        };
    }

    private static boolean canSort(Sorted ordering, GroupProperties group)
    {
        return ordering.keys().stream().allMatch(key -> hasSymbol(key.symbol(), group));
    }

    /**
     * An operator can only use a symbol that its input still has. Another one with the same value will do.
     */
    private static boolean hasSymbol(int symbol, GroupProperties group)
    {
        return group.outputSymbolFor(symbol) >= 0;
    }
}
