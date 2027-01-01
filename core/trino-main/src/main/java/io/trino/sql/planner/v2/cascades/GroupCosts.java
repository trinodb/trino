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
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.cost.CostModel;
import io.trino.sql.planner.v2.cascades.cost.DynamicFilterEstimator;
import io.trino.sql.planner.v2.cascades.cost.OperatorContext;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.FilterableWork;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.InputGoals;
import io.trino.sql.planner.v2.cascades.property.PropertyPool;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.List;

import static java.lang.Double.POSITIVE_INFINITY;
import static java.util.Objects.requireNonNull;

/**
 * Applies a {@link CostModel} to the operators of a {@link CascadesMemo}.
 */
final class GroupCosts
{
    private final CascadesMemo memo;
    private final PropertyPool properties;
    private final CascadesSettings settings;
    private final CostModel costModel;
    private final DynamicFilterEstimator dynamicFilterEstimator;
    private final List<Hash> tablePartitionings;

    /**
     * @param tablePartitionings the partitionings of tables that an operator may use for its inputs
     */
    GroupCosts(
            CascadesMemo memo,
            PropertyPool properties,
            CascadesSettings settings,
            CostModel costModel,
            DynamicFilterEstimator dynamicFilterEstimator,
            List<Hash> tablePartitionings)
    {
        this.memo = requireNonNull(memo, "memo is null");
        this.properties = requireNonNull(properties, "properties is null");
        this.settings = requireNonNull(settings, "settings is null");
        this.costModel = requireNonNull(costModel, "costModel is null");
        this.dynamicFilterEstimator = requireNonNull(dynamicFilterEstimator, "dynamicFilterEstimator is null");
        this.tablePartitionings = ImmutableList.copyOf(tablePartitionings);
    }

    /**
     * Tells an explored group what its plans cost at least, and how much of their work a dynamic filter could avoid. The
     * groups that it reads must have been told before.
     */
    void deriveBounds(Group group)
    {
        group.setCostLowerBound(costLowerBound(group));
        if (settings.dynamicFiltering()) {
            group.setFilterableWork(filterableWork(group));
        }
    }

    /**
     * Returns the cost of the cheapest leaves that a plan for a group can have.
     */
    private double costLowerBound(Group group)
    {
        double lowerBound = POSITIVE_INFINITY;
        for (int id : group.physicalExpressions()) {
            GroupExpression expression = memo.expression(id);
            double cost = 0;
            if (expression.inputGroups().isEmpty()) {
                cost = costModel.localCost((PhysicalOperator) expression.operator(), InputGoals.none(), operatorContext(group, expression.inputGroups()));
            }
            for (int input : expression.inputGroups()) {
                cost += memo.group(input).costLowerBound();
            }
            lowerBound = Math.min(lowerBound, cost);
        }
        return lowerBound;
    }

    private FilterableWork filterableWork(Group group)
    {
        return group.logicalExpressions().intStream()
                .mapToObj(memo::expression)
                .map(expression -> dynamicFilterEstimator.filterableWork((LogicalOperator) expression.operator(), operatorContext(group, expression.inputGroups())))
                .reduce(FilterableWork::min)
                .orElse(FilterableWork.none());
    }

    OperatorContext operatorContext(Group group, IntImmutableList inputGroups)
    {
        ImmutableList.Builder<GroupProperties> inputs = ImmutableList.builderWithExpectedSize(inputGroups.size());
        ImmutableList.Builder<FilterableWork> filterableWork = ImmutableList.builderWithExpectedSize(inputGroups.size());
        for (int inputGroup : inputGroups) {
            Group input = memo.group(inputGroup);
            inputs.add(input.properties());
            filterableWork.add(input.filterableWork());
        }
        return new OperatorContext(group.properties(), inputs.build(), filterableWork.build(), properties, settings, tablePartitionings);
    }
}
