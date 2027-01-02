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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.matching.PropertyPattern;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.matching.Capture.newCapture;
import static io.trino.sql.planner.iterative.rule.Util.restrictOutputs;
import static io.trino.sql.planner.iterative.rule.Util.transpose;
import static io.trino.sql.planner.optimizations.WindowNodeUtil.dependsOn;
import static io.trino.sql.planner.plan.Patterns.project;
import static io.trino.sql.planner.plan.Patterns.source;
import static io.trino.sql.planner.plan.Patterns.window;

public final class GatherAndMergeWindows
{
    private GatherAndMergeWindows() {}

    public static Set<Rule<?>> rules()
    {
        // TODO convert to a pattern that allows for a sequence of ProjectNode, instead
        // of a canned number, once the pattern system supports it.
        ImmutableSet.Builder<Rule<?>> rules = ImmutableSet.builder();
        rules.add(new GatherAndMergeWindowChain());
        for (int numProjects = 0; numProjects < 5; numProjects++) {
            rules.add(new MergeAdjacentWindowsOverProjects(numProjects));
            rules.add(new SwapAdjacentWindowsBySpecifications(numProjects));
        }
        return rules.build();
    }

    public static class GatherAndMergeWindowChain
            implements Rule<WindowNode>
    {
        private static final Pattern<WindowNode> PATTERN = window();

        @Override
        public Pattern<WindowNode> getPattern()
        {
            return PATTERN;
        }

        @Override
        public Result apply(WindowNode root, Captures captures, Context context)
        {
            PlanNode firstChild = context.getLookup().resolve(root.getSource());
            if (!(firstChild instanceof WindowNode) && !(firstChild instanceof ProjectNode)) {
                return Result.empty();
            }

            List<WindowNode> topDownWindows = new ArrayList<>();
            topDownWindows.add(root);
            List<ProjectNode> uncheckedProjects = null;

            boolean hasIdentityProjects = false;
            boolean sawIdentityProjectSinceLastWindow = false;
            boolean strictlySortedWithDistinctSpecs = true;

            PlanNode current = root.getSource();
            PlanNode baseSource = current;
            WindowNode previousWindow = root;

            while (true) {
                PlanNode resolved = context.getLookup().resolve(current);
                if (resolved instanceof WindowNode windowNode) {
                    if (strictlySortedWithDistinctSpecs && compareSpecifications(previousWindow, windowNode) <= 0) {
                        if (uncheckedProjects != null) {
                            for (ProjectNode projectNode : uncheckedProjects) {
                                if (!projectNode.isIdentity()) {
                                    // A non-identity projection separates the strictly sorted prefix above
                                    // from this window, so the maximal identity-connected chain at root
                                    // needs no reordering or merging.
                                    return Result.empty();
                                }
                            }
                            hasIdentityProjects = true;
                            uncheckedProjects = null;
                        }
                        strictlySortedWithDistinctSpecs = false;
                    }
                    else if (!strictlySortedWithDistinctSpecs && sawIdentityProjectSinceLastWindow) {
                        hasIdentityProjects = true;
                        sawIdentityProjectSinceLastWindow = false;
                    }

                    topDownWindows.add(windowNode);
                    previousWindow = windowNode;
                    current = windowNode.getSource();
                    baseSource = current;
                }
                else if (resolved instanceof ProjectNode projectNode) {
                    if (strictlySortedWithDistinctSpecs) {
                        if (uncheckedProjects == null) {
                            uncheckedProjects = new ArrayList<>();
                        }
                        uncheckedProjects.add(projectNode);
                    }
                    else {
                        if (!projectNode.isIdentity()) {
                            break;
                        }
                        sawIdentityProjectSinceLastWindow = true;
                    }
                    current = projectNode.getSource();
                }
                else {
                    break;
                }
            }

            int count = topDownWindows.size();
            if (count < 2 || strictlySortedWithDistinctSpecs) {
                return Result.empty();
            }

            WindowNode[] windows = new WindowNode[count];
            for (int i = 0; i < count; i++) {
                windows[i] = topDownWindows.get(count - 1 - i);
            }

            Map<Symbol, Integer> creatorBySymbol = new HashMap<>(count * 2);
            for (int i = 0; i < count; i++) {
                for (Symbol created : windows[i].getWindowFunctions().keySet()) {
                    if (creatorBySymbol.put(created, i) != null) {
                        // A window recreated a symbol dropped by an intervening identity projection;
                        // leave this chain to the pairwise rules.
                        return Result.empty();
                    }
                }
            }

            int[] inDegree = new int[count];
            @SuppressWarnings("unchecked")
            List<Integer>[] dependents = new List[count];
            @SuppressWarnings("unchecked")
            List<Integer>[] dependencies = new List[count];
            int[] seenDependency = new int[count];
            Arrays.fill(seenDependency, -1);

            for (int i = 0; i < count; i++) {
                WindowNode window = windows[i];
                if (!recordDependencies(i, window.getPartitionBy(), creatorBySymbol, seenDependency, inDegree, dependents, dependencies)) {
                    return Result.empty();
                }
                if (window.getOrderingScheme().isPresent()
                        && !recordDependencies(i, window.getOrderingScheme().get().orderBy(), creatorBySymbol, seenDependency, inDegree, dependents, dependencies)) {
                    return Result.empty();
                }
                for (WindowNode.Function function : window.getWindowFunctions().values()) {
                    if (!recordDependencies(i, SymbolsExtractor.extractAll(function), creatorBySymbol, seenDependency, inDegree, dependents, dependencies)) {
                        return Result.empty();
                    }
                }
            }

            PriorityQueue<Integer> ready = new PriorityQueue<>(count, (a, b) -> {
                int comparison = SwapAdjacentWindowsBySpecifications.compare(windows[a], windows[b]);
                if (comparison != 0) {
                    return comparison;
                }
                return Integer.compare(a, b);
            });
            for (int i = 0; i < count; i++) {
                if (inDegree[i] == 0) {
                    ready.add(i);
                }
            }

            int[] ordered = new int[count];
            int position = 0;
            boolean reordered = false;
            while (!ready.isEmpty()) {
                int currentIdx = ready.poll();
                if (currentIdx != position) {
                    reordered = true;
                }
                ordered[position++] = currentIdx;
                List<Integer> nodeDependents = dependents[currentIdx];
                if (nodeDependents != null) {
                    for (int dependent : nodeDependents) {
                        if (--inDegree[dependent] == 0) {
                            ready.add(dependent);
                        }
                    }
                }
            }
            checkState(position == count, "Cycle detected in window dependency graph");

            int[] mergedGroupOf = new int[count];
            Arrays.fill(mergedGroupOf, -1);
            int[] groupStart = new int[count];
            int[] groupEnd = new int[count];
            int groupCount = 0;

            for (int i = 0; i < count; i++) {
                int idx = ordered[i];
                if (groupCount > 0) {
                    int activeGroup = groupCount - 1;
                    WindowNode representative = windows[ordered[groupStart[activeGroup]]];
                    if (windows[idx].getSpecification().equals(representative.getSpecification())
                            && !dependsOnGroup(dependencies[idx], mergedGroupOf, activeGroup)) {
                        mergedGroupOf[idx] = activeGroup;
                        groupEnd[activeGroup] = i + 1;
                        continue;
                    }
                }
                int newGroup = groupCount++;
                mergedGroupOf[idx] = newGroup;
                groupStart[newGroup] = i;
                groupEnd[newGroup] = i + 1;
            }

            boolean merged = groupCount < count;
            if (!reordered && !merged) {
                return Result.empty();
            }

            if (hasIdentityProjects) {
                for (Symbol symbol : baseSource.getOutputSymbols()) {
                    if (creatorBySymbol.containsKey(symbol)) {
                        return Result.empty();
                    }
                }
            }

            PlanNode currentPlan = baseSource;
            for (int g = 0; g < groupCount; g++) {
                int start = groupStart[g];
                int end = groupEnd[g];
                if (end - start == 1) {
                    WindowNode single = windows[ordered[start]];
                    currentPlan = single.replaceChildren(ImmutableList.of(currentPlan));
                }
                else {
                    // Preserve the upper-most node's id, prePartitionedInputs, and preSortedOrderPrefix,
                    // matching MergeAdjacentWindowsOverProjects semantics.
                    WindowNode topNode = windows[ordered[end - 1]];
                    ImmutableMap.Builder<Symbol, WindowNode.Function> functions = ImmutableMap.builder();
                    for (int i = end - 1; i >= start; i--) {
                        functions.putAll(windows[ordered[i]].getWindowFunctions());
                    }
                    currentPlan = new WindowNode(
                            topNode.getId(),
                            currentPlan,
                            topNode.getSpecification(),
                            functions.buildOrThrow(),
                            topNode.getPrePartitionedInputs(),
                            topNode.getPreSortedOrderPrefix());
                }
            }

            PlanNode result = restrictOutputs(context.getIdAllocator(), currentPlan, ImmutableSet.copyOf(root.getOutputSymbols()))
                    .orElse(currentPlan);
            return Result.ofPlanNode(result);
        }

        private static boolean recordDependencies(
                int windowIndex,
                List<Symbol> referencedSymbols,
                Map<Symbol, Integer> creatorBySymbol,
                int[] seenDependency,
                int[] inDegree,
                List<Integer>[] dependents,
                List<Integer>[] dependencies)
        {
            for (Symbol symbol : referencedSymbols) {
                Integer creatorIndex = creatorBySymbol.get(symbol);
                if (creatorIndex == null) {
                    continue;
                }
                if (creatorIndex >= windowIndex) {
                    // Referencing a symbol recreated by an upper window after an intervening projection
                    // dropped the original symbol; leave to pairwise rules.
                    return false;
                }
                if (seenDependency[creatorIndex] != windowIndex) {
                    seenDependency[creatorIndex] = windowIndex;
                    inDegree[windowIndex]++;
                    if (dependents[creatorIndex] == null) {
                        dependents[creatorIndex] = new ArrayList<>(2);
                    }
                    dependents[creatorIndex].add(windowIndex);
                    if (dependencies[windowIndex] == null) {
                        dependencies[windowIndex] = new ArrayList<>(2);
                    }
                    dependencies[windowIndex].add(creatorIndex);
                }
            }
            return true;
        }

        private static boolean dependsOnGroup(List<Integer> nodeDependencies, int[] mergedGroupOf, int groupId)
        {
            if (nodeDependencies == null) {
                return false;
            }
            for (int dependency : nodeDependencies) {
                if (mergedGroupOf[dependency] == groupId) {
                    return true;
                }
            }
            return false;
        }
    }

    private abstract static class ManipulateAdjacentWindowsOverProjects
            implements Rule<WindowNode>
    {
        private final Capture<WindowNode> childCapture = newCapture();
        private final List<Capture<ProjectNode>> projectCaptures;
        private final Pattern<WindowNode> pattern;

        protected ManipulateAdjacentWindowsOverProjects(int numProjects)
        {
            PropertyPattern<PlanNode, ?, ?> childPattern = source().matching(window().capturedAs(childCapture));
            ImmutableList.Builder<Capture<ProjectNode>> projectCapturesBuilder = ImmutableList.builder();
            for (int i = 0; i < numProjects; ++i) {
                Capture<ProjectNode> projectCapture = newCapture();
                projectCapturesBuilder.add(projectCapture);
                childPattern = source().matching(project().capturedAs(projectCapture).with(childPattern));
            }
            this.projectCaptures = projectCapturesBuilder.build();
            this.pattern = window().with(childPattern);
        }

        @Override
        public Pattern<WindowNode> getPattern()
        {
            return pattern;
        }

        @Override
        public Result apply(WindowNode parent, Captures captures, Context context)
        {
            WindowNode child = captures.get(childCapture);
            if (!canManipulate(parent, child)) {
                return Result.empty();
            }

            // Pulling the descendant WindowNode above projects is done as a part of this rule, as opposed in a
            // separate rule, because that pullup is not useful on its own, and could be undone by other rules.
            // For example, a rule could insert a project-off node between adjacent WindowNodes that use different
            // input symbols.
            List<ProjectNode> projects = projectCaptures.stream()
                    .map(captures::get)
                    .collect(toImmutableList());

            return pullWindowNodeAboveProjects(child, projects)
                    .flatMap(newChild -> manipulateAdjacentWindowNodes(parent, newChild, context))
                    .map(Result::ofPlanNode)
                    .orElse(Result.empty());
        }

        protected abstract boolean canManipulate(WindowNode parent, WindowNode child);

        protected abstract Optional<PlanNode> manipulateAdjacentWindowNodes(WindowNode parent, WindowNode child, Context context);

        /**
         * Looks for the pattern (ProjectNode*)WindowNode, and rewrites it to WindowNode(ProjectNode*),
         * returning an empty option if it can't rewrite the projects, for example because they rely on
         * the output of the WindowNode.
         *
         * @param projects the nodes above the target, bottom first.
         */
        protected static Optional<WindowNode> pullWindowNodeAboveProjects(
                WindowNode target,
                List<ProjectNode> projects)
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
    }

    public static class MergeAdjacentWindowsOverProjects
            extends ManipulateAdjacentWindowsOverProjects
    {
        public MergeAdjacentWindowsOverProjects(int numProjects)
        {
            super(numProjects);
        }

        @Override
        protected boolean canManipulate(WindowNode parent, WindowNode child)
        {
            return child.getSpecification().equals(parent.getSpecification()) && !dependsOn(parent, child);
        }

        @Override
        protected Optional<PlanNode> manipulateAdjacentWindowNodes(WindowNode parent, WindowNode child, Context context)
        {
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
                    restrictOutputs(context.getIdAllocator(), mergedWindowNode, ImmutableSet.copyOf(parent.getOutputSymbols()))
                            .orElse(mergedWindowNode));
        }
    }

    public static class SwapAdjacentWindowsBySpecifications
            extends ManipulateAdjacentWindowsOverProjects
    {
        public SwapAdjacentWindowsBySpecifications(int numProjects)
        {
            super(numProjects);
        }

        @Override
        protected boolean canManipulate(WindowNode parent, WindowNode child)
        {
            return compare(parent, child) < 0 && !dependsOn(parent, child);
        }

        @Override
        protected Optional<PlanNode> manipulateAdjacentWindowNodes(WindowNode parent, WindowNode child, Context context)
        {
            PlanNode transposedWindows = transpose(parent, child);
            return Optional.of(
                    restrictOutputs(context.getIdAllocator(), transposedWindows, ImmutableSet.copyOf(parent.getOutputSymbols()))
                            .orElse(transposedWindows));
        }

        private static int compare(WindowNode o1, WindowNode o2)
        {
            int comparison = compareSpecifications(o1, o2);
            if (comparison != 0) {
                return comparison;
            }

            // If PartitionBy and OrderBy clauses are identical, let's establish an arbitrary order to prevent non-deterministic results of swapping WindowNodes in such a case
            return o1.getId().toString().compareTo(o2.getId().toString());
        }
    }

    private static int compareSpecifications(WindowNode o1, WindowNode o2)
    {
        int comparison = comparePartitionBy(o1, o2);
        if (comparison != 0) {
            return comparison;
        }

        return compareOrderBy(o1, o2);
    }

    private static int comparePartitionBy(WindowNode o1, WindowNode o2)
    {
        List<Symbol> partitionBy1 = o1.getPartitionBy();
        List<Symbol> partitionBy2 = o2.getPartitionBy();
        int minSize = Math.min(partitionBy1.size(), partitionBy2.size());

        for (int i = 0; i < minSize; i++) {
            int partitionByComparison = partitionBy1.get(i).name().compareTo(partitionBy2.get(i).name());
            if (partitionByComparison != 0) {
                return partitionByComparison;
            }
        }

        return Integer.compare(partitionBy1.size(), partitionBy2.size());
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
        List<Symbol> orderBy1 = o1OrderingScheme.orderBy();
        List<Symbol> orderBy2 = o2OrderingScheme.orderBy();
        int minSize = Math.min(orderBy1.size(), orderBy2.size());

        for (int i = 0; i < minSize; i++) {
            Symbol symbol1 = orderBy1.get(i);
            Symbol symbol2 = orderBy2.get(i);

            int orderByComparison = symbol1.name().compareTo(symbol2.name());
            if (orderByComparison != 0) {
                return orderByComparison;
            }
            int sortOrderComparison = o1OrderingScheme.ordering(symbol1).compareTo(o2OrderingScheme.ordering(symbol2));
            if (sortOrderComparison != 0) {
                return sortOrderComparison;
            }
        }

        return Integer.compare(orderBy1.size(), orderBy2.size());
    }
}
