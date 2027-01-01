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
package io.trino.sql.planner.v2.cascades.operator;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.Step;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkElementIndex;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.sql.planner.plan.AggregationNode.Step.INTERMEDIATE;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static java.util.Objects.requireNonNull;

/**
 * Groups rows and aggregates each group, either in one {@link Step#SINGLE} step or as one step of
 * an aggregation that has been split.
 * <p>
 * A {@link Step#PARTIAL} step may return any partial results that the next step combines into the right ones, so it
 * depends on the plan how many of them there are for a group. Plans for the same partial results are therefore the only ones
 * in a group that do not all return the same rows. The group has the estimate of the plan that was there first, for
 * all of them. A rule that makes one of the others has to see to it that this does not return a lot more rows, because the
 * search would not notice.
 *
 * @param groupingKeys the grouping keys of all grouping sets, including the group id
 * @param globalGroupingSets the positions of the grouping sets without any key
 * @param groupId the symbol that tells the grouping sets apart, when there are several
 */
public record LogicalAggregation(
        Step step,
        IntImmutableList groupingKeys,
        Map<Symbol, Aggregation> aggregations,
        int groupingSetCount,
        Set<Integer> globalGroupingSets,
        OptionalInt groupId)
        implements LogicalOperator
{
    public LogicalAggregation
    {
        requireNonNull(step, "step is null");
        requireNonNull(groupingKeys, "groupingKeys is null");
        aggregations = ImmutableMap.copyOf(aggregations);
        globalGroupingSets = ImmutableSet.copyOf(globalGroupingSets);
        requireNonNull(groupId, "groupId is null");
        checkArgument(groupingSetCount > 0, "no grouping sets");
        for (int position : globalGroupingSets) {
            checkElementIndex(position, groupingSetCount, "globalGroupingSets");
        }
        checkArgument(!groupingKeys.isEmpty() || globalGroupingSets.size() == groupingSetCount, "a grouping set has keys, but the aggregation has none");
        groupId.ifPresent(symbol -> checkArgument(groupingKeys.contains(symbol), "groupId is not a grouping key"));
    }

    /**
     * Returns an aggregation with a single grouping set.
     *
     * @param groupingKeys at least one key
     */
    public static LogicalAggregation groupBy(Step step, IntImmutableList groupingKeys, Map<Symbol, Aggregation> aggregations)
    {
        return new LogicalAggregation(step, groupingKeys, aggregations, 1, ImmutableSet.of(), OptionalInt.empty());
    }

    /**
     * Returns one step of this aggregation, which computes something else for the same groups.
     */
    public LogicalAggregation withStep(Step newStep, Map<Symbol, Aggregation> newAggregations)
    {
        return new LogicalAggregation(newStep, groupingKeys, newAggregations, groupingSetCount, globalGroupingSets, groupId);
    }

    /**
     * Returns the step that combines the results of several runs of this partial step into another partial result
     * for the same symbols.
     */
    public LogicalAggregation intermediateStep()
    {
        checkState(step == PARTIAL, "not a partial step: %s", step);
        return withStep(INTERMEDIATE, aggregations.entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, entry -> new Aggregation(
                        entry.getValue().getResolvedFunction(),
                        ImmutableList.<Expression>builder()
                                .add(entry.getKey().toSymbolReference())
                                .addAll(entry.getValue().getArguments().stream()
                                        .filter(Lambda.class::isInstance)
                                        .iterator())
                                .build(),
                        false,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty()))));
    }

    /**
     * Returns whether one of the grouping sets has no keys. It produces a row even if there is no
     * input, so exactly one task must be responsible for it.
     */
    public boolean hasGlobalGroupingSet()
    {
        return !globalGroupingSets.isEmpty();
    }

    public boolean isGlobal()
    {
        return groupingSetCount == globalGroupingSets.size();
    }

    /**
     * Returns whether the output has one row per group, as opposed to one per group and task.
     */
    public boolean isComplete()
    {
        return switch (step) {
            case SINGLE, FINAL -> true;
            case PARTIAL, INTERMEDIATE -> false;
        };
    }
}
