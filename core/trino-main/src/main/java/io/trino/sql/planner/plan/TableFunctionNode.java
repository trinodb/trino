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
import com.google.common.collect.ImmutableMap;
import com.google.errorprone.annotations.Immutable;
import io.trino.connector.CatalogHandle;
import io.trino.metadata.TableFunctionHandle;
import io.trino.spi.function.table.Argument;
import io.trino.sql.planner.Symbol;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

@Immutable
public class TableFunctionNode
        extends PlanNode
{
    private final String name;
    private final CatalogHandle functionCatalog;
    private final Map<String, Argument> arguments;
    private final List<Symbol> properOutputs;
    private final List<PlanNode> sources;
    private final List<TableArgumentProperties> tableArgumentProperties;
    private final List<List<String>> copartitioningLists;
    private final TableFunctionHandle handle;
    private final List<Symbol> outputSymbols;

    @JsonCreator
    public TableFunctionNode(
            @JsonProperty("id") PlanNodeId id,
            @JsonProperty("name") String name,
            @JsonProperty("functionCatalog") CatalogHandle functionCatalog,
            @JsonProperty("arguments") Map<String, Argument> arguments,
            @JsonProperty("properOutputs") List<Symbol> properOutputs,
            @JsonProperty("sources") List<PlanNode> sources,
            @JsonProperty("tableArgumentProperties") List<TableArgumentProperties> tableArgumentProperties,
            @JsonProperty("copartitioningLists") List<List<String>> copartitioningLists,
            @JsonProperty("handle") TableFunctionHandle handle)
    {
        super(id);
        this.name = requireNonNull(name, "name is null");
        this.functionCatalog = requireNonNull(functionCatalog, "functionCatalog is null");
        this.arguments = ImmutableMap.copyOf(arguments);
        this.properOutputs = ImmutableList.copyOf(properOutputs);
        this.sources = ImmutableList.copyOf(sources);
        this.tableArgumentProperties = ImmutableList.copyOf(tableArgumentProperties);
        this.copartitioningLists = copartitioningLists.stream()
                .map(ImmutableList::copyOf)
                .collect(toImmutableList());
        this.handle = requireNonNull(handle, "handle is null");

        ImmutableList.Builder<Symbol> outputSymbolsBuilder = ImmutableList.builder();
        outputSymbolsBuilder.addAll(this.properOutputs);
        for (TableArgumentProperties argumentProperties : this.tableArgumentProperties) {
            for (PassThroughColumn column : argumentProperties.passThroughSpecification().columns()) {
                outputSymbolsBuilder.add(column.symbol());
            }
        }
        this.outputSymbols = outputSymbolsBuilder.build();
    }

    @JsonProperty
    public String getName()
    {
        return name;
    }

    @JsonProperty
    public CatalogHandle getFunctionCatalog()
    {
        return functionCatalog;
    }

    @JsonProperty
    public Map<String, Argument> getArguments()
    {
        return arguments;
    }

    @JsonProperty
    public List<Symbol> getProperOutputs()
    {
        return properOutputs;
    }

    @JsonProperty
    public List<TableArgumentProperties> getTableArgumentProperties()
    {
        return tableArgumentProperties;
    }

    @JsonProperty
    public List<List<String>> getCopartitioningLists()
    {
        return copartitioningLists;
    }

    @JsonProperty
    public TableFunctionHandle getHandle()
    {
        return handle;
    }

    @JsonProperty
    @Override
    public List<PlanNode> getSources()
    {
        return sources;
    }

    @Override
    public List<Symbol> getOutputSymbols()
    {
        return outputSymbols;
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context)
    {
        return visitor.visitTableFunction(this, context);
    }

    @Override
    public PlanNode replaceChildren(List<PlanNode> newSources)
    {
        checkArgument(sources.size() == newSources.size(), "wrong number of new children");
        return new TableFunctionNode(
                getId(),
                name,
                functionCatalog,
                arguments,
                properOutputs,
                newSources,
                tableArgumentProperties,
                copartitioningLists,
                handle);
    }

    public record TableArgumentProperties(
            String argumentName,
            boolean rowSemantics,
            boolean pruneWhenEmpty,
            PassThroughSpecification passThroughSpecification,
            List<Symbol> requiredColumns,
            Optional<DataOrganizationSpecification> specification)
    {
        public TableArgumentProperties
        {
            requireNonNull(argumentName, "argumentName is null");
            requireNonNull(passThroughSpecification, "passThroughSpecification is null");
            requiredColumns = ImmutableList.copyOf(requiredColumns);
            requireNonNull(specification, "specification is null");
        }
    }

    public record PassThroughSpecification(boolean declaredAsPassThrough, List<PassThroughColumn> columns)
    {
        public PassThroughSpecification
        {
            columns = ImmutableList.copyOf(columns);
            checkArgument(
                    declaredAsPassThrough || columns.stream().allMatch(PassThroughColumn::isPartitioningColumn),
                    "non-partitioning pass-through column for non-pass-through source of a table function");
        }
    }

    public record PassThroughColumn(Symbol symbol, boolean isPartitioningColumn)
    {
        public PassThroughColumn
        {
            requireNonNull(symbol, "symbol is null");
        }
    }
}
