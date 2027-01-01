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
package io.trino.sql.planner.plan;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.errorprone.annotations.Immutable;
import io.trino.sql.planner.Symbol;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

@Immutable
public class UnnestNode
        extends PlanNode
{
    private final PlanNode source;
    private final List<Symbol> replicateSymbols;
    private final List<Mapping> mappings;
    private final Optional<Symbol> ordinalitySymbol;
    private final JoinType joinType;
    private final List<Symbol> outputSymbols;

    @JsonCreator
    public UnnestNode(
            @JsonProperty("id") PlanNodeId id,
            @JsonProperty("source") PlanNode source,
            @JsonProperty("replicateSymbols") List<Symbol> replicateSymbols,
            @JsonProperty("mappings") List<Mapping> mappings,
            @JsonProperty("ordinalitySymbol") Optional<Symbol> ordinalitySymbol,
            @JsonProperty("joinType") JoinType joinType)
    {
        super(id);
        this.source = requireNonNull(source, "source is null");
        this.replicateSymbols = ImmutableList.copyOf(requireNonNull(replicateSymbols, "replicateSymbols is null"));
        List<Symbol> sourceOutputSymbols = source.getOutputSymbols();
        if (this.replicateSymbols.size() == 1) {
            checkArgument(sourceOutputSymbols.contains(this.replicateSymbols.getFirst()), "Source does not contain all replicateSymbols");
        }
        else if (this.replicateSymbols.size() > 1) {
            checkArgument(ImmutableSet.copyOf(sourceOutputSymbols).containsAll(this.replicateSymbols), "Source does not contain all replicateSymbols");
        }
        requireNonNull(mappings, "mappings is null");
        checkArgument(!mappings.isEmpty(), "mappings is empty");
        this.mappings = ImmutableList.copyOf(mappings);
        this.ordinalitySymbol = requireNonNull(ordinalitySymbol, "ordinalitySymbol is null");
        this.joinType = requireNonNull(joinType, "joinType is null");
        checkArgument(!joinType.isSemiOrAnti() && !joinType.isMark(), "Unsupported unnest join type: %s", joinType);

        ImmutableList.Builder<Symbol> outputSymbolsBuilder = ImmutableList.builder();
        outputSymbolsBuilder.addAll(this.replicateSymbols);
        for (Mapping mapping : this.mappings) {
            outputSymbolsBuilder.addAll(mapping.getOutputs());
        }
        this.ordinalitySymbol.ifPresent(outputSymbolsBuilder::add);
        this.outputSymbols = outputSymbolsBuilder.build();
    }

    @Override
    public List<Symbol> getOutputSymbols()
    {
        return outputSymbols;
    }

    @JsonProperty
    public PlanNode getSource()
    {
        return source;
    }

    @JsonProperty
    public List<Symbol> getReplicateSymbols()
    {
        return replicateSymbols;
    }

    @JsonProperty
    public List<Mapping> getMappings()
    {
        return mappings;
    }

    @JsonProperty
    public Optional<Symbol> getOrdinalitySymbol()
    {
        return ordinalitySymbol;
    }

    @JsonProperty
    public JoinType getJoinType()
    {
        return joinType;
    }

    @Override
    public List<PlanNode> getSources()
    {
        return ImmutableList.of(source);
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context)
    {
        return visitor.visitUnnest(this, context);
    }

    @Override
    public PlanNode replaceChildren(List<PlanNode> newChildren)
    {
        return new UnnestNode(getId(), Iterables.getOnlyElement(newChildren), replicateSymbols, mappings, ordinalitySymbol, joinType);
    }

    public static class Mapping
    {
        private final Symbol input;
        private final List<Symbol> outputs;

        @JsonCreator
        public Mapping(
                @JsonProperty("input") Symbol input,
                @JsonProperty("outputs") List<Symbol> outputs)
        {
            this.input = requireNonNull(input, "input is null");
            requireNonNull(outputs, "outputs is null");
            this.outputs = ImmutableList.copyOf(outputs);
        }

        @JsonProperty
        public Symbol getInput()
        {
            return input;
        }

        @JsonProperty
        public List<Symbol> getOutputs()
        {
            return outputs;
        }
    }
}
