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
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Any;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Broadcast;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Colocated;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.HashWithReplicatedNulls;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Scattered;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.FilterableWork;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.LocalGroupingSpec;
import io.trino.sql.planner.v2.cascades.property.LocalGroupingSpec.Grouped;
import io.trino.sql.planner.v2.cascades.property.LocalGroupingSpec.Ungrouped;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Unordered;
import io.trino.sql.planner.v2.cascades.property.PhysicalPropertySet;
import io.trino.sql.planner.v2.cascades.property.PropertyPool;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;

import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * The surroundings of a {@link PhysicalOperator}: the group it belongs to and the groups it reads.
 *
 * @param output the properties of the group the operator belongs to
 * @param inputs the properties of its input groups
 * @param filterableWork how much work a filter would avoid in each of the input groups
 * @param tablePartitionings the partitionings of tables that an operator may use for its inputs
 */
public record OperatorContext(
        GroupProperties output,
        List<GroupProperties> inputs,
        List<FilterableWork> filterableWork,
        PropertyPool properties,
        CascadesSettings settings,
        List<Hash> tablePartitionings)
{
    public OperatorContext
    {
        requireNonNull(output, "output is null");
        inputs = ImmutableList.copyOf(inputs);
        filterableWork = ImmutableList.copyOf(filterableWork);
        requireNonNull(properties, "properties is null");
        requireNonNull(settings, "settings is null");
        tablePartitionings = ImmutableList.copyOf(tablePartitionings);
    }

    GroupProperties input(int index)
    {
        return inputs.get(index);
    }

    /**
     * Returns the goal for an input to have the given distribution. The keys are symbols of the input.
     */
    OptimizationGoal inputGoal(int input, DistributionSpec distribution)
    {
        return inputGoal(input, distribution, new Unordered(), new Ungrouped());
    }

    /**
     * Returns the goal for an input to have the given properties. The symbols are symbols of the input.
     */
    OptimizationGoal inputGoal(int input, DistributionSpec distribution, OrderingSpec ordering, LocalGroupingSpec grouping)
    {
        RowConstraints constraints = inputs.get(input).constraints();
        if (inputs.get(input).atMostOneRow()) {
            // a single row is in any order
            return properties.goal(new PhysicalPropertySet(canonicalize(distribution, constraints), new Unordered(), new Ungrouped()));
        }
        return properties.goal(new PhysicalPropertySet(
                canonicalize(distribution, constraints),
                // Keys that are equal here may be different further down, where the rows are sorted by all of them
                ordering,
                canonicalize(grouping, constraints)));
    }

    /**
     * Returns the goal for an input to have the given distribution without a remote exchange on top,
     * because the operator is one itself.
     */
    OptimizationGoal exchangeInputGoal(DistributionSpec distribution)
    {
        return properties.goalWithoutExchange(properties.properties(distribution));
    }

    /**
     * Returns the goal for an input to have the given distribution without a remote exchange on top. The keys
     * are symbols of the input.
     */
    OptimizationGoal inputGoalWithoutExchange(int input, DistributionSpec distribution)
    {
        return properties.goalWithoutExchange(properties.properties(canonicalize(distribution, inputs.get(input).constraints())));
    }

    /**
     * Returns the symbol of an input that holds the same value as a symbol of the output. If there is
     * none, this returns the symbol itself, and no plan for the input will have a property that uses it.
     */
    int toInputSymbol(int input, int outputSymbol)
    {
        int inputSymbol = output.constraints().findEqual(outputSymbol, inputs.get(input).outputSymbols());
        return inputSymbol >= 0 ? inputSymbol : outputSymbol;
    }

    /**
     * Replaces symbols by their canonical ones, so that goals that mean the same are the same.
     */
    private static DistributionSpec canonicalize(DistributionSpec distribution, RowConstraints constraints)
    {
        return switch (distribution) {
            case Any _, Single _, Scattered _, Broadcast _ -> distribution;
            case Hash hash -> hash.mapKeys(constraints::canonical);
            case Colocated(SymbolSet keys, boolean exchanged) -> new Colocated(constraints.equivalences().canonical(keys), exchanged);
            case HashWithReplicatedNulls(int key, PartitioningHandle function) -> new HashWithReplicatedNulls(constraints.canonical(key), function);
        };
    }

    private static LocalGroupingSpec canonicalize(LocalGroupingSpec grouping, RowConstraints constraints)
    {
        return switch (grouping) {
            case Ungrouped _ -> grouping;
            case Grouped(SymbolSet symbols) -> new Grouped(constraints.equivalences().canonical(symbols));
        };
    }
}
