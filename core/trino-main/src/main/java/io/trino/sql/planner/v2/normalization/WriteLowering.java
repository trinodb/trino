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
package io.trino.sql.planner.v2.normalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.ConnectorExpressionTranslator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.MergeProcessorNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableDeleteNode;
import io.trino.sql.planner.plan.TableExecuteNode;
import io.trino.sql.planner.plan.TableFinishNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableUpdateNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.isAllowPushdownIntoConnectors;
import static io.trino.SystemSessionProperties.isPushTableWriteThroughUnion;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.sql.planner.optimizations.SymbolMapper.symbolMapper;

/**
 * Replaces a write that the connector can do on its own, or that has nothing to write.
 */
final class WriteLowering
{
    private WriteLowering() {}

    static Optional<PlanNode> replaceWrite(TableFinishNode finish, NormalizationContext context)
    {
        boolean pushdownAllowed = isAllowPushdownIntoConnectors(context.session());
        return switch (finish.getSource()) {
            case MergeWriterNode writer when writer.getSource() instanceof MergeProcessorNode processor -> pushdownAllowed ? pushUpdate(finish, writer, processor, context) : Optional.empty();
            case MergeWriterNode writer -> replaceDelete(finish, writer, pushdownAllowed, context);
            // There is no table scan left that could tell the connector which table to process
            case TableExecuteNode execute when isEmpty(execute.getSource()) -> Optional.of(new ValuesNode(
                    finish.getId(),
                    finish.getOutputSymbols(),
                    ImmutableList.of(new Row(finish.getOutputSymbols().stream()
                            .map(symbol -> new Constant(symbol.type(), null))
                            .collect(toImmutableList())))));
            default -> Optional.empty();
        };
    }

    private static Optional<PlanNode> replaceDelete(TableFinishNode finish, MergeWriterNode writer, boolean pushdownAllowed, NormalizationContext context)
    {
        PlanNode source = skipProjections(writer.getSource());
        if (isEmpty(source)) {
            return Optional.of(new ValuesNode(
                    finish.getId(),
                    finish.getOutputSymbols(),
                    ImmutableList.of(new Row(ImmutableList.of(new Constant(BIGINT, 0L))))));
        }
        if (!pushdownAllowed || !(source instanceof TableScanNode tableScan)) {
            return Optional.empty();
        }
        return context.metadata().applyDelete(context.session(), tableScan.getTable())
                .map(table -> new TableDeleteNode(context.nextId(), table, getOnlyElement(finish.getOutputSymbols())));
    }

    /**
     * Only updates that set columns to constants are pushed down.
     */
    private static Optional<PlanNode> pushUpdate(TableFinishNode finish, MergeWriterNode writer, MergeProcessorNode processor, NormalizationContext context)
    {
        if (!(processor.getSource() instanceof ProjectNode project) || !(project.getSource() instanceof TableScanNode tableScan)) {
            return Optional.empty();
        }
        Expression mergeRow = project.getAssignments().get(processor.getMergeRowSymbol());
        Map<ColumnHandle, io.trino.spi.expression.Constant> assignments = extractConstantAssignments(writer, mergeRow, tableScan.getAssignments(), context);
        if (assignments.isEmpty()) {
            return Optional.empty();
        }
        return context.metadata().applyUpdate(context.session(), tableScan.getTable(), assignments)
                .map(table -> new TableUpdateNode(context.nextId(), table, getOnlyElement(finish.getOutputSymbols())));
    }

    /**
     * Returns the updated columns, or nothing when one of them is not set to a constant.
     */
    private static Map<ColumnHandle, io.trino.spi.expression.Constant> extractConstantAssignments(MergeWriterNode writer, Expression mergeRow, Map<Symbol, ColumnHandle> scanAssignments, NormalizationContext context)
    {
        Map<String, ColumnHandle> columnHandles = context.metadata().getColumnHandles(context.session(), writer.getTarget().getHandle());
        List<String> columnNames = writer.getTarget().getMergeParadigmAndTypes().getColumnNames();
        ImmutableMap.Builder<ColumnHandle, io.trino.spi.expression.Constant> assignments = ImmutableMap.builder();
        if (mergeRow instanceof Row(List<Expression> fields, _)) {
            for (int i = 0; i < columnNames.size(); i++) {
                ColumnHandle column = columnHandles.get(columnNames.get(i));
                if (fields.get(i) instanceof Reference reference && column.equals(scanAssignments.get(Symbol.from(reference)))) {
                    // The column keeps its value
                    continue;
                }
                if (!(ConnectorExpressionTranslator.translate(context.session(), fields.get(i)).orElse(null) instanceof io.trino.spi.expression.Constant constant)) {
                    return ImmutableMap.of();
                }
                assignments.put(column, constant);
            }
        }
        else if (mergeRow instanceof Constant(RowType type, SqlRow row)) {
            for (int i = 0; i < columnNames.size(); i++) {
                Type fieldType = type.getFields().get(i).getType();
                Object fieldValue = readNativeValue(fieldType, row.getRawFieldBlock(i), row.getRawIndex());
                assignments.put(columnHandles.get(columnNames.get(i)), new io.trino.spi.expression.Constant(fieldValue, fieldType));
            }
        }
        return assignments.buildOrThrow();
    }

    /**
     * Writes the inputs of a union in parallel. A partitioned write is already parallel.
     */
    static Optional<PlanNode> pushThroughUnion(TableWriterNode writer, NormalizationContext context)
    {
        if (!(writer.getSource() instanceof UnionNode union)
                || writer.getPartitioningScheme().isPresent()
                || !isPushTableWriteThroughUnion(context.session())) {
            return Optional.empty();
        }

        ImmutableList.Builder<PlanNode> writers = ImmutableList.builder();
        ImmutableListMultimap.Builder<Symbol, Symbol> outputs = ImmutableListMultimap.builder();
        for (int source = 0; source < union.getSources().size(); source++) {
            Map<Symbol, Symbol> mappings = new HashMap<>();
            for (Symbol symbol : union.getOutputSymbols()) {
                mappings.put(symbol, union.getSymbolMapping().get(symbol).get(source));
            }
            for (Symbol symbol : writer.getOutputSymbols()) {
                // The statistics can be grouped by a written column, which the input already names
                outputs.put(symbol, mappings.computeIfAbsent(symbol, context.symbolAllocator()::newSymbol));
            }
            SymbolMapper symbolMapper = symbolMapper(mappings);
            writers.add(symbolMapper.map(writer, union.getSources().get(source), context.nextId()));
        }
        return Optional.of(new UnionNode(context.nextId(), writers.build(), outputs.build(), writer.getOutputSymbols()));
    }

    private static PlanNode skipProjections(PlanNode node)
    {
        while (node instanceof ProjectNode project) {
            node = project.getSource();
        }
        return node;
    }

    private static boolean isEmpty(PlanNode node)
    {
        return node instanceof ValuesNode values && values.getRowCount() == 0;
    }
}
