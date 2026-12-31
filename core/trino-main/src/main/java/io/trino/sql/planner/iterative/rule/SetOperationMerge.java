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
import com.google.common.collect.ListMultimap;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.plan.ExceptNode;
import io.trino.sql.planner.plan.IntersectNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SetOperationNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;

import static io.trino.sql.planner.iterative.rule.RemoveRedundantIdentityProjections.isRedundantIdentityProjection;

final class SetOperationMerge
{
    private SetOperationMerge() {}

    /**
     * Flatten matching set operations in source order. UnionNode always represents UNION ALL.
     * An INTERSECT is DISTINCT if any merged node is DISTINCT, since that input limits the
     * multiplicity of each row to one.
     * EXCEPT is not associative, so only EXCEPTs nested in the first source can be flattened.
     */
    public static Optional<SetOperationNode> merge(SetOperationNode node, Lookup lookup)
    {
        boolean resultIsDistinct = isDistinct(node);
        int candidates = node instanceof ExceptNode ? 1 : node.getSources().size();
        int first = 0;
        while (first < candidates && mergeableChild(node, first, resultIsDistinct, lookup).isEmpty()) {
            first++;
        }
        if (first == candidates) {
            return Optional.empty();
        }

        List<Symbol> outputSymbols = ImmutableList.copyOf(node.getSymbolMapping().keySet());
        ImmutableList.Builder<PlanNode> newSources = ImmutableList.builder();
        ImmutableListMultimap.Builder<Symbol, Symbol> newMappings = ImmutableListMultimap.builder();
        Deque<TraversalFrame> stack = new ArrayDeque<>();
        stack.push(new TraversalFrame(node, extractInputLists(node, outputSymbols)));

        while (!stack.isEmpty()) {
            TraversalFrame frame = stack.peek();
            int childIndex = frame.nextChildIndex++;
            // Pop exhausted frames before descending so right-deep trees use O(1) stack space.
            if (frame.nextChildIndex == frame.node.getSources().size()) {
                stack.pop();
            }

            Optional<SetOperationNode> child = mergeableChild(frame.node, childIndex, resultIsDistinct, lookup);
            if (child.isPresent()) {
                SetOperationNode childNode = child.get();
                resultIsDistinct |= isDistinct(childNode);
                stack.push(new TraversalFrame(childNode, resolveChildInputLists(childNode, frame.inputLists, childIndex)));
                continue;
            }

            // Preserve the original group reference for sources we do not merge.
            newSources.add(frame.node.getSources().get(childIndex));
            for (int column = 0; column < outputSymbols.size(); column++) {
                newMappings.put(outputSymbols.get(column), frame.inputLists.get(column).get(childIndex));
            }
        }

        return Optional.of(switch (node) {
            case UnionNode _ -> new UnionNode(node.getId(), newSources.build(), newMappings.build(), node.getOutputSymbols());
            case IntersectNode _ -> new IntersectNode(node.getId(), newSources.build(), newMappings.build(), node.getOutputSymbols(), resultIsDistinct);
            case ExceptNode _ -> new ExceptNode(node.getId(), newSources.build(), newMappings.build(), node.getOutputSymbols(), resultIsDistinct);
            default -> throw new IllegalArgumentException("unexpected node type: %s".formatted(node.getClass().getSimpleName()));
        });
    }

    private static Optional<SetOperationNode> mergeableChild(SetOperationNode parent, int index, boolean resultIsDistinct, Lookup lookup)
    {
        if (parent instanceof ExceptNode && index != 0) {
            return Optional.empty();
        }

        PlanNode child = lookup.resolve(parent.getSources().get(index));
        // TODO: Allow UNION ALL to merge through identity projections that prune columns.
        while (child instanceof ProjectNode project && isRedundantIdentityProjection(project)) {
            child = lookup.resolve(project.getSource());
        }
        if (!(child instanceof SetOperationNode operation) || operation.getClass() != parent.getClass()) {
            return Optional.empty();
        }
        // EXCEPT ALL must subtract duplicates before an enclosing EXCEPT DISTINCT removes them.
        if (operation instanceof ExceptNode except && resultIsDistinct && !except.isDistinct()) {
            return Optional.empty();
        }
        return Optional.of(operation);
    }

    private static boolean isDistinct(SetOperationNode node)
    {
        return switch (node) {
            case UnionNode _ -> false;
            case IntersectNode intersectNode -> intersectNode.isDistinct();
            case ExceptNode exceptNode -> exceptNode.isDistinct();
            default -> throw new IllegalArgumentException("unexpected node type: %s".formatted(node.getClass().getSimpleName()));
        };
    }

    private static List<List<Symbol>> extractInputLists(SetOperationNode setOperationNode, List<Symbol> outputSymbols)
    {
        ListMultimap<Symbol, Symbol> mapping = setOperationNode.getSymbolMapping();
        List<List<Symbol>> inputLists = new ArrayList<>(outputSymbols.size());
        for (Symbol outputSymbol : outputSymbols) {
            inputLists.add(mapping.get(outputSymbol));
        }
        return inputLists;
    }

    private static List<List<Symbol>> resolveChildInputLists(SetOperationNode childNode, List<List<Symbol>> parentInputLists, int childIndex)
    {
        ListMultimap<Symbol, Symbol> childMapping = childNode.getSymbolMapping();
        List<List<Symbol>> childInputLists = new ArrayList<>(parentInputLists.size());
        for (List<Symbol> parentInputList : parentInputLists) {
            childInputLists.add(childMapping.get(parentInputList.get(childIndex)));
        }
        return childInputLists;
    }

    private static final class TraversalFrame
    {
        private final SetOperationNode node;
        private final List<List<Symbol>> inputLists;
        private int nextChildIndex;

        private TraversalFrame(SetOperationNode node, List<List<Symbol>> inputLists)
        {
            this.node = node;
            this.inputLists = inputLists;
        }
    }
}
