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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ListMultimap;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.iterative.Rule.Context;
import io.trino.sql.planner.iterative.Rule.Result;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.ExceptNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SetOperationNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.sql.planner.optimizations.QueryCardinalityUtil.isEmpty;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;

final class RemoveEmptyBranches
{
    private RemoveEmptyBranches() {}

    public static Result apply(SetOperationNode node, Context context)
    {
        checkArgument(node instanceof UnionNode || node instanceof ExceptNode, "Unexpected set operation: %s", node);
        List<PlanNode> sources = node.getSources();
        Lookup lookup = context.getLookup();
        int firstEmptyIndex = 0;
        if (node instanceof ExceptNode) {
            // The first source is the set from which rows are removed.
            if (isEmpty(sources.getFirst(), lookup)) {
                return Result.ofPlanNode(new ValuesNode(node.getId(), node.getOutputSymbols()));
            }
            firstEmptyIndex = 1;
        }

        while (firstEmptyIndex < sources.size() && !isEmpty(sources.get(firstEmptyIndex), lookup)) {
            firstEmptyIndex++;
        }
        if (firstEmptyIndex == sources.size()) {
            return Result.empty();
        }

        int[] keptIndices = new int[sources.size() - 1];
        int keptCount = 0;
        for (int i = 0; i < firstEmptyIndex; i++) {
            keptIndices[keptCount++] = i;
        }
        for (int i = firstEmptyIndex + 1; i < sources.size(); i++) {
            if (!isEmpty(sources.get(i), lookup)) {
                keptIndices[keptCount++] = i;
            }
        }

        if (keptCount == 0) {
            return Result.ofPlanNode(new ValuesNode(node.getId(), node.getOutputSymbols()));
        }

        List<Symbol> outputSymbols = node.getOutputSymbols();
        ListMultimap<Symbol, Symbol> symbolMapping = node.getSymbolMapping();

        if (keptCount == 1) {
            int keptIndex = keptIndices[0];
            Assignments.Builder assignments = Assignments.builder();
            for (Symbol column : outputSymbols) {
                assignments.put(column, symbolMapping.get(column).get(keptIndex).toSymbolReference());
            }

            if (node instanceof ExceptNode except && except.isDistinct()) {
                return Result.ofPlanNode(singleAggregation(
                        node.getId(),
                        new ProjectNode(context.getIdAllocator().getNextId(), sources.getFirst(), assignments.build()),
                        ImmutableMap.of(),
                        singleGroupingSet(outputSymbols)));
            }
            return Result.ofPlanNode(new ProjectNode(node.getId(), sources.get(keptIndex), assignments.build()));
        }

        ImmutableList.Builder<PlanNode> newSourcesBuilder = ImmutableList.builderWithExpectedSize(keptCount);
        for (int i = 0; i < keptCount; i++) {
            newSourcesBuilder.add(sources.get(keptIndices[i]));
        }
        ImmutableListMultimap.Builder<Symbol, Symbol> outputsToInputsBuilder = ImmutableListMultimap.builder();
        for (Symbol column : outputSymbols) {
            List<Symbol> columnInputs = symbolMapping.get(column);
            for (int j = 0; j < keptCount; j++) {
                outputsToInputsBuilder.put(column, columnInputs.get(keptIndices[j]));
            }
        }

        if (node instanceof ExceptNode except) {
            return Result.ofPlanNode(new ExceptNode(node.getId(), newSourcesBuilder.build(), outputsToInputsBuilder.build(), outputSymbols, except.isDistinct()));
        }
        return Result.ofPlanNode(new UnionNode(node.getId(), newSourcesBuilder.build(), outputsToInputsBuilder.build(), outputSymbols));
    }
}
