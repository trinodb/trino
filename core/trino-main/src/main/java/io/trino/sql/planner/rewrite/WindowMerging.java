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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.sql.planner.optimizations.WindowNodeUtil.dependsOn;
import static io.trino.sql.planner.rewrite.PlanNodeRewrites.restrictOutputs;
import static io.trino.sql.planner.rewrite.PlanNodeRewrites.transpose;

/**
 * Gathers the windows that work on the same partitions and order, and computes their functions together.
 */
public final class WindowMerging
{
    private WindowMerging() {}

    /**
     * Merges a window with the one below it when they have the same specification, and otherwise puts the two in a fixed
     * order, so that windows with the same specification end up next to each other. A projection between them moves below both.
     */
    public static Optional<PlanNode> mergeOrSwap(WindowNode parent, PlanNodeIdAllocator idAllocator)
    {
        List<ProjectNode> projects = new ArrayList<>();
        PlanNode source = parent.getSource();
        while (source instanceof ProjectNode project) {
            projects.add(project);
            source = project.getSource();
        }
        if (!(source instanceof WindowNode window)) {
            return Optional.empty();
        }
        return pullWindowNodeAboveProjects(window, projects.reversed())
                .flatMap(child -> merge(parent, child, idAllocator)
                        .or(() -> swap(parent, child, idAllocator)));
    }

    /**
     * Merges a window with the one below it when they have the same specification.
     *
     * @param projects the nodes between the two windows, bottom first.
     */
    public static Optional<PlanNode> merge(WindowNode parent, List<ProjectNode> projects, WindowNode child, PlanNodeIdAllocator idAllocator)
    {
        return pullWindowNodeAboveProjects(child, projects)
                .flatMap(newChild -> merge(parent, newChild, idAllocator));
    }

    /**
     * Swaps a window with the one below it when that puts the two in the fixed order.
     *
     * @param projects the nodes between the two windows, bottom first.
     */
    public static Optional<PlanNode> swap(WindowNode parent, List<ProjectNode> projects, WindowNode child, PlanNodeIdAllocator idAllocator)
    {
        return pullWindowNodeAboveProjects(child, projects)
                .flatMap(newChild -> swap(parent, newChild, idAllocator));
    }

    private static Optional<PlanNode> merge(WindowNode parent, WindowNode child, PlanNodeIdAllocator idAllocator)
    {
        if (!child.getSpecification().equals(parent.getSpecification()) || dependsOn(parent, child)) {
            return Optional.empty();
        }

        ImmutableMap.Builder<Symbol, WindowNode.Function> functionsBuilder = ImmutableMap.builder();
        functionsBuilder.putAll(parent.getWindowFunctions());
        functionsBuilder.putAll(child.getWindowFunctions());

        WindowNode mergedWindowNode = new WindowNode(
                parent.getId(),
                child.getSource(),
                parent.getSpecification(),
                functionsBuilder.buildOrThrow(),
                parent.getPrePartitionedInputs(),
                parent.getPreSortedOrderPrefix());

        return Optional.of(
                restrictOutputs(idAllocator, mergedWindowNode, ImmutableSet.copyOf(parent.getOutputSymbols()))
                        .orElse(mergedWindowNode));
    }

    private static Optional<PlanNode> swap(WindowNode parent, WindowNode child, PlanNodeIdAllocator idAllocator)
    {
        if ((compare(parent, child) < 0) && !dependsOn(parent, child)) {
            PlanNode transposedWindows = transpose(parent, child);
            return Optional.of(
                    restrictOutputs(idAllocator, transposedWindows, ImmutableSet.copyOf(parent.getOutputSymbols()))
                            .orElse(transposedWindows));
        }
        return Optional.empty();
    }

    /**
     * Looks for the pattern (ProjectNode*)WindowNode, and rewrites it to WindowNode(ProjectNode*),
     * returning an empty option if it can't rewrite the projects, for example because they rely on
     * the output of the WindowNode.
     *
     * @param projects the nodes above the target, bottom first.
     */
    private static Optional<WindowNode> pullWindowNodeAboveProjects(WindowNode target, List<ProjectNode> projects)
    {
        if (projects.isEmpty()) {
            return Optional.of(target);
        }

        PlanNode targetChild = target.getSource();

        Set<Symbol> targetInputs = ImmutableSet.copyOf(targetChild.getOutputSymbols());
        Set<Symbol> targetOutputs = ImmutableSet.copyOf(target.getOutputSymbols());

        PlanNode newTargetChild = targetChild;

        for (ProjectNode project : projects) {
            Set<Symbol> newTargetChildOutputs = ImmutableSet.copyOf(newTargetChild.getOutputSymbols());

            // The only kind of use of the output of the target that we can safely ignore is a simple identity propagation.
            // The target node, when hoisted above the projections, will provide the symbols directly.
            Map<Symbol, Expression> assignmentsWithoutTargetOutputIdentities = Maps.filterKeys(
                    project.getAssignments().assignments(),
                    output -> !(project.getAssignments().isIdentity(output) && targetOutputs.contains(output)));

            if (targetInputs.stream().anyMatch(assignmentsWithoutTargetOutputIdentities::containsKey)) {
                // Redefinition of an input to the target -- can't handle this case.
                return Optional.empty();
            }

            Assignments newAssignments = Assignments.builder()
                    .putAll(assignmentsWithoutTargetOutputIdentities)
                    .putIdentities(targetInputs)
                    .build();

            if (!newTargetChildOutputs.containsAll(SymbolsExtractor.extractUnique(newAssignments.expressions()))) {
                // Projection uses an output of the target -- can't move the target above this projection.
                return Optional.empty();
            }

            newTargetChild = new ProjectNode(project.getId(), newTargetChild, newAssignments);
        }

        WindowNode newTarget = (WindowNode) target.replaceChildren(ImmutableList.of(newTargetChild));
        Set<Symbol> newTargetOutputs = ImmutableSet.copyOf(newTarget.getOutputSymbols());
        if (!newTargetOutputs.containsAll(projects.getLast().getOutputSymbols())) {
            // The new target node is hiding some of the projections, which makes this rewrite incorrect.
            return Optional.empty();
        }
        return Optional.of(newTarget);
    }

    private static int compare(WindowNode o1, WindowNode o2)
    {
        int comparison = comparePartitionBy(o1, o2);
        if (comparison != 0) {
            return comparison;
        }

        comparison = compareOrderBy(o1, o2);
        if (comparison != 0) {
            return comparison;
        }

        // If PartitionBy and OrderBy clauses are identical, let's establish an arbitrary order to prevent non-deterministic results of swapping WindowNodes in such a case
        return o1.getId().toString().compareTo(o2.getId().toString());
    }

    private static int comparePartitionBy(WindowNode o1, WindowNode o2)
    {
        Iterator<Symbol> iterator1 = o1.getPartitionBy().iterator();
        Iterator<Symbol> iterator2 = o2.getPartitionBy().iterator();

        while (iterator1.hasNext() && iterator2.hasNext()) {
            Symbol symbol1 = iterator1.next();
            Symbol symbol2 = iterator2.next();

            int partitionByComparison = symbol1.name().compareTo(symbol2.name());
            if (partitionByComparison != 0) {
                return partitionByComparison;
            }
        }

        if (iterator1.hasNext()) {
            return 1;
        }
        if (iterator2.hasNext()) {
            return -1;
        }
        return 0;
    }

    private static int compareOrderBy(WindowNode o1, WindowNode o2)
    {
        if (o1.getOrderingScheme().isEmpty() && o2.getOrderingScheme().isEmpty()) {
            return 0;
        }
        if (o1.getOrderingScheme().isPresent() && o2.getOrderingScheme().isEmpty()) {
            return 1;
        }
        if (o1.getOrderingScheme().isEmpty() && o2.getOrderingScheme().isPresent()) {
            return -1;
        }

        OrderingScheme o1OrderingScheme = o1.getOrderingScheme().get();
        OrderingScheme o2OrderingScheme = o2.getOrderingScheme().get();
        Iterator<Symbol> iterator1 = o1OrderingScheme.orderBy().iterator();
        Iterator<Symbol> iterator2 = o2OrderingScheme.orderBy().iterator();

        while (iterator1.hasNext() && iterator2.hasNext()) {
            Symbol symbol1 = iterator1.next();
            Symbol symbol2 = iterator2.next();

            int orderByComparison = symbol1.name().compareTo(symbol2.name());
            if (orderByComparison != 0) {
                return orderByComparison;
            }
            int sortOrderComparison = o1OrderingScheme.ordering(symbol1).compareTo(o2OrderingScheme.ordering(symbol2));
            if (sortOrderComparison != 0) {
                return sortOrderComparison;
            }
        }

        if (iterator1.hasNext()) {
            return 1;
        }
        if (iterator2.hasNext()) {
            return -1;
        }
        return 0;
    }
}
