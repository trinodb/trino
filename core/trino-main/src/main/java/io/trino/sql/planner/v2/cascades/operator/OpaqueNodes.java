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

import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.MergeProcessorNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SimpleTableExecuteNode;
import io.trino.sql.planner.plan.TableDeleteNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableUpdateNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.TaskInput;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.TaskInput.AllRows;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.TaskInput.AnyRows;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.TaskInput.WholeGroups;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Source;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Unordered;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;

import java.util.List;
import java.util.Optional;

import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.AT_MOST_ONE_ROW;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.CHANGES_COLUMNS;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.KEEPS_ORDER;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.KEEPS_UNIQUE_KEYS;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.NULLS_FOR_EMPTY_INPUT;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.SORTS_PARTITIONS;

/**
 * Describes the plan nodes that the optimizer supports without looking inside of them.
 */
public final class OpaqueNodes
{
    private OpaqueNodes() {}

    /**
     * Returns the description of a node, or empty if the optimizer does not support it this way.
     *
     * @param ordering the order the query gives to the input of the node
     */
    public static Optional<LogicalOpaque> describe(PlanNode node, OrderingSpec ordering, SymbolTable symbols)
    {
        return switch (node) {
            case AssignUniqueId assignUniqueId -> Optional.of(withConstraints(
                    rowByRow(node, KEEPS_ORDER, KEEPS_UNIQUE_KEYS),
                    RowConstraints.none().withUniqueKey(SymbolSet.of(symbols.id(assignUniqueId.getIdColumn())), symbols.set(node.getOutputSymbols()))));
            case SampleNode _ -> Optional.of(rowByRow(node, KEEPS_ORDER, KEEPS_UNIQUE_KEYS));
            case UnnestNode _ -> Optional.of(rowByRow(node));
            case MarkDistinctNode markDistinct -> Optional.of(grouped(node, markDistinct.getDistinctSymbols(), symbols, KEEPS_UNIQUE_KEYS));
            case WindowNode window -> Optional.of(grouped(node, window.getPartitionBy(), symbols, KEEPS_UNIQUE_KEYS, SORTS_PARTITIONS));
            case PatternRecognitionNode patternRecognition -> Optional.of(grouped(node, patternRecognition.getPartitionBy(), symbols));
            case RowNumberNode rowNumber when rowNumber.isOrderSensitive() -> Optional.of(onSingleTask(node, ordering, KEEPS_ORDER, KEEPS_UNIQUE_KEYS));
            case RowNumberNode rowNumber -> Optional.of(grouped(node, rowNumber.getPartitionBy(), symbols, KEEPS_UNIQUE_KEYS));
            case EnforceSingleRowNode _ -> Optional.of(onSingleTask(node, new Unordered(), AT_MOST_ONE_ROW, NULLS_FOR_EMPTY_INPUT));
            // The function decides which rows get the values of the input columns
            case TableFunctionProcessorNode function when function.getSource().isEmpty() -> Optional.empty();
            case TableFunctionProcessorNode function when !function.isPruneWhenEmpty() -> Optional.of(onSingleTask(node, new Unordered(), CHANGES_COLUMNS));
            case TableFunctionProcessorNode function -> Optional.of(function.getSpecification()
                    .map(specification -> grouped(node, specification.partitionBy(), symbols, CHANGES_COLUMNS))
                    .orElseGet(() -> rowByRow(node, CHANGES_COLUMNS)));
            case MergeProcessorNode _ -> Optional.of(rowByRow(node, CHANGES_COLUMNS));
            default -> Optional.empty();
        };
    }

    /**
     * Returns the description of a node without inputs, or empty if the optimizer does not support it this way.
     */
    public static Optional<LogicalOpaqueLeaf> describeLeaf(PlanNode node)
    {
        return switch (node) {
            case TableFunctionProcessorNode function when function.getSource().isEmpty() -> Optional.of(new LogicalOpaqueLeaf(node, new Source()));
            case TableDeleteNode _, TableUpdateNode _, SimpleTableExecuteNode _ -> Optional.of(new LogicalOpaqueLeaf(node, new Single()));
            default -> Optional.empty();
        };
    }

    private static LogicalOpaque rowByRow(PlanNode node, Trait... traits)
    {
        return new LogicalOpaque(node, new AnyRows(), new Unordered(), ImmutableSet.copyOf(traits), RowConstraints.none());
    }

    private static LogicalOpaque onSingleTask(PlanNode node, OrderingSpec inputOrdering, Trait... traits)
    {
        return new LogicalOpaque(node, new AllRows(), inputOrdering, ImmutableSet.copyOf(traits), RowConstraints.none());
    }

    private static LogicalOpaque grouped(PlanNode node, List<Symbol> keys, SymbolTable symbols, Trait... traits)
    {
        TaskInput input = keys.isEmpty() ? new AllRows() : new WholeGroups(symbols.ids(keys));
        return new LogicalOpaque(node, input, new Unordered(), ImmutableSet.copyOf(traits), RowConstraints.none());
    }

    private static LogicalOpaque withConstraints(LogicalOpaque opaque, RowConstraints constraints)
    {
        return new LogicalOpaque(opaque.node(), opaque.taskInput(), opaque.inputOrdering(), opaque.traits(), constraints);
    }
}
