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
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;

import static java.util.Objects.requireNonNull;

/**
 * The projections, from the top down, between a node and the first node below it that is not a projection.
 */
public record ProjectChain(List<ProjectNode> projects, PlanNode source)
{
    public ProjectChain
    {
        projects = ImmutableList.copyOf(projects);
        requireNonNull(source, "source is null");
    }

    public static ProjectChain from(PlanNode node, UnaryOperator<PlanNode> resolver)
    {
        ImmutableList.Builder<ProjectNode> projects = ImmutableList.builder();
        PlanNode current = resolver.apply(node);
        while (current instanceof ProjectNode project) {
            projects.add(project);
            current = resolver.apply(project.getSource());
        }
        return new ProjectChain(projects.build(), current);
    }

    /**
     * The symbol of the source that the projections pass on, possibly renamed, as the output symbol
     */
    public Optional<Symbol> traceToSource(Symbol output)
    {
        Symbol symbol = output;
        for (ProjectNode project : projects) {
            if (!(project.getAssignments().get(symbol) instanceof Reference reference)) {
                return Optional.empty();
            }
            symbol = Symbol.from(reference);
        }
        return Optional.of(symbol);
    }

    /**
     * The symbols of the source that the outputs are computed from
     */
    Set<Symbol> sourceSymbols(Set<Symbol> outputs)
    {
        Set<Symbol> symbols = outputs;
        for (ProjectNode project : projects) {
            symbols = SymbolsExtractor.extractUnique(project.getAssignments().filter(symbols).expressions());
        }
        return ImmutableSet.copyOf(symbols);
    }

    /**
     * The same projections computing only the outputs
     */
    ProjectChain restrictOutputs(Set<Symbol> outputs)
    {
        ImmutableList.Builder<ProjectNode> restricted = ImmutableList.builder();
        Set<Symbol> symbols = outputs;
        for (ProjectNode project : projects) {
            ProjectNode restrictedProject = new ProjectNode(project.getId(), project.getSource(), project.getAssignments().filter(symbols));
            restricted.add(restrictedProject);
            symbols = SymbolsExtractor.extractUnique(restrictedProject.getAssignments().expressions());
        }
        return new ProjectChain(restricted.build(), source);
    }

    public boolean isDeterministic()
    {
        return projects.stream()
                .flatMap(project -> project.getAssignments().expressions().stream())
                .allMatch(DeterminismEvaluator::isDeterministic);
    }

    public PlanNode rebaseOn(PlanNode newSource)
    {
        PlanNode result = newSource;
        for (ProjectNode project : projects.reversed()) {
            result = project.replaceChildren(ImmutableList.of(result));
        }
        return result;
    }
}
