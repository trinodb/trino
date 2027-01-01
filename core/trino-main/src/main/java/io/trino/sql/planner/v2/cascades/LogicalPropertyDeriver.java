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
package io.trino.sql.planner.v2.cascades;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison.Equal;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalDistinctLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalFilter;
import io.trino.sql.planner.v2.cascades.operator.LogicalGroupId;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaqueLeaf;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.LogicalOutput;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.operator.LogicalSecurityBarrier;
import io.trino.sql.planner.v2.cascades.operator.LogicalSpatialJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableScan;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableWriter;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopN;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopNRanking;
import io.trino.sql.planner.v2.cascades.operator.LogicalUnion;
import io.trino.sql.planner.v2.cascades.operator.LogicalValues;
import io.trino.sql.planner.v2.cascades.property.LogicalProperties;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.NonNullExpressions.isNonNull;
import static io.trino.sql.planner.NonNullExpressions.nonNullAggregates;
import static io.trino.sql.planner.NonNullExpressions.nonNullIfTrue;
import static io.trino.sql.planner.NonNullExpressions.nonNullValues;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.AT_MOST_ONE_ROW;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.CHANGES_COLUMNS;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.KEEPS_UNIQUE_KEYS;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.NULLS_FOR_EMPTY_INPUT;
import static java.util.Objects.requireNonNull;

/**
 * Derives what is true of the rows a {@link LogicalOperator} produces from what is true of its inputs.
 */
final class LogicalPropertyDeriver
{
    private final SymbolTable symbols;

    LogicalPropertyDeriver(SymbolTable symbols)
    {
        this.symbols = requireNonNull(symbols, "symbols is null");
    }

    LogicalProperties derive(LogicalOperator operator, List<LogicalProperties> inputs)
    {
        SymbolSet outputSymbols = outputSymbols(operator, inputs);
        RowConstraints constraints = constraints(operator, inputs);
        boolean atMostOneRow = isAtMostOneRow(operator, inputs);
        if (atMostOneRow) {
            constraints = constraints.withConstants(outputSymbols);
        }
        return new LogicalProperties(outputSymbols, constraints, atMostOneRow);
    }

    /**
     * Returns the symbols the operator produces.
     */
    SymbolSet outputSymbols(LogicalOperator operator, List<LogicalProperties> inputs)
    {
        return switch (operator) {
            case LogicalTableScan(TableScanNode node) -> symbols.set(node.getOutputSymbols());
            case LogicalValues(ValuesNode node) -> symbols.set(node.getOutputSymbols());
            case LogicalOpaqueLeaf leaf -> symbols.set(leaf.node().getOutputSymbols());
            case LogicalTableWriter writer -> symbols.set(writer.node().getOutputSymbols());
            case LogicalFilter _, LogicalSecurityBarrier _, LogicalTopN _, LogicalLimit _ -> getOnlyElement(inputs).outputSymbols();
            case LogicalProject(Assignments assignments) -> symbols.set(assignments.outputs());
            case LogicalJoin join -> join.outputSymbols();
            case LogicalMarkIn(_, _, int match) -> inputs.getFirst().outputSymbols().union(SymbolSet.of(match));
            case LogicalSpatialJoin spatialJoin -> symbols.set(spatialJoin.node().getOutputSymbols());
            case LogicalAggregation aggregation -> SymbolSet.copyOf(aggregation.groupingKeys()).union(symbols.set(aggregation.aggregations().keySet()));
            case LogicalUnion union -> SymbolSet.copyOf(union.output());
            case LogicalOutput output -> symbols.set(output.node().getOutputSymbols());
            case LogicalGroupId groupId -> symbols.set(groupId.outputSymbols());
            case LogicalTopNRanking ranking when ranking.partial() -> getOnlyElement(inputs).outputSymbols();
            case LogicalTopNRanking ranking -> getOnlyElement(inputs).outputSymbols().union(SymbolSet.of(ranking.ranking()));
            case LogicalDistinctLimit limit -> SymbolSet.copyOf(limit.distinctSymbols());
            case LogicalOpaque opaque -> symbols.set(opaque.node().getOutputSymbols());
        };
    }

    /**
     * Returns what is known about the rows the operator produces. Forgetting a fact is safe, but
     * claiming one that does not hold leads to wrong results.
     */
    RowConstraints constraints(LogicalOperator operator, List<LogicalProperties> inputs)
    {
        return switch (operator) {
            case LogicalOpaqueLeaf _, LogicalTableWriter _ -> RowConstraints.none();
            case LogicalTableScan(TableScanNode node) -> RowConstraints.none().withNonNull(nonNullColumns(node));
            case LogicalValues(ValuesNode node) -> RowConstraints.none().withNonNull(symbols.set(nonNullValues(node)));
            // What holds for the rows of each input of a union does not have to hold across inputs, except that no input has a null
            case LogicalUnion union -> RowConstraints.none().withNonNull(nonNullUnionOutputs(union, inputs));
            case LogicalSecurityBarrier _, LogicalTopN _, LogicalTopNRanking _, LogicalLimit _, LogicalDistinctLimit _, LogicalOutput _ -> getOnlyElement(inputs).constraints();
            case LogicalFilter(Expression predicate) -> filterConstraints(predicate, getOnlyElement(inputs).constraints());
            case LogicalProject(Assignments assignments) -> projectConstraints(assignments, getOnlyElement(inputs).constraints());
            case LogicalJoin join -> joinConstraints(join, inputs.get(0), inputs.get(1));
            case LogicalMarkIn _ -> inputs.getFirst().constraints();
            case LogicalSpatialJoin join -> spatialJoinConstraints(join, inputs.get(0), inputs.get(1));
            case LogicalAggregation aggregation -> aggregationConstraints(aggregation, getOnlyElement(inputs).constraints());
            case LogicalGroupId groupId -> groupIdConstraints(groupId, getOnlyElement(inputs).constraints());
            case LogicalOpaque opaque when opaque.has(CHANGES_COLUMNS) -> opaque.addedConstraints();
            case LogicalOpaque opaque -> {
                RowConstraints input = getOnlyElement(inputs).constraints();
                if (!opaque.has(KEEPS_UNIQUE_KEYS)) {
                    input = input.withoutUniqueKeys();
                }
                if (opaque.has(NULLS_FOR_EMPTY_INPUT)) {
                    input = input.withoutNonNull();
                }
                yield input.and(opaque.addedConstraints());
            }
        };
    }

    /**
     * Returns whether the operator can never produce more than one row.
     */
    private static boolean isAtMostOneRow(LogicalOperator operator, List<LogicalProperties> inputs)
    {
        return switch (operator) {
            case LogicalTableScan _, LogicalOpaqueLeaf _, LogicalTableWriter _, LogicalUnion _, LogicalGroupId _ -> false;
            case LogicalValues(ValuesNode node) -> node.getRowCount() <= 1;
            case LogicalFilter _, LogicalSecurityBarrier _, LogicalProject _, LogicalTopNRanking _, LogicalDistinctLimit _ -> getOnlyElement(inputs).atMostOneRow();
            case LogicalMarkIn _ -> inputs.getFirst().atMostOneRow();
            case LogicalJoin join -> switch (join.type()) {
                case INNER, LEFT, RIGHT -> inputs.stream().allMatch(LogicalProperties::atMostOneRow);
                case FULL -> false;
                case LEFT_SEMI, LEFT_ANTI, LEFT_MARK -> inputs.getFirst().atMostOneRow();
                case RIGHT_SEMI, RIGHT_ANTI, RIGHT_MARK -> inputs.getLast().atMostOneRow();
            };
            case LogicalSpatialJoin _ -> inputs.stream().allMatch(LogicalProperties::atMostOneRow);
            case LogicalAggregation aggregation -> aggregation.isComplete() && aggregation.isGlobal() && aggregation.groupingSetCount() == 1;
            case LogicalTopN topN -> (topN.count() <= 1 && !topN.isPartial()) || getOnlyElement(inputs).atMostOneRow();
            case LogicalLimit limit -> (limit.count() <= 1 && !limit.partial()) || getOnlyElement(inputs).atMostOneRow();
            case LogicalOutput output -> switch (output.consumer()) {
                case CLIENT -> getOnlyElement(inputs).atMostOneRow();
                case COORDINATOR -> true;
            };
            case LogicalOpaque opaque -> opaque.has(AT_MOST_ONE_ROW) || (opaque.has(KEEPS_UNIQUE_KEYS) && getOnlyElement(inputs).atMostOneRow());
        };
    }

    private RowConstraints filterConstraints(Expression predicate, RowConstraints input)
    {
        RowConstraints constraints = input;
        for (Expression conjunct : extractConjuncts(predicate)) {
            constraints = switch (matchComparison(conjunct)) {
                case Equal(Reference left, Reference right) -> constraints.withEquivalent(id(left), id(right));
                case Equal(Reference left, Constant _) -> constraints.withConstants(SymbolSet.of(id(left)));
                case Equal(Constant _, Reference right) -> constraints.withConstants(SymbolSet.of(id(right)));
                case null, default -> constraints;
            };
        }
        return constraints.withNonNull(symbols.set(nonNullIfTrue(predicate)));
    }

    private RowConstraints projectConstraints(Assignments assignments, RowConstraints input)
    {
        RowConstraints constraints = input;
        ImmutableList.Builder<Symbol> nonNull = ImmutableList.builder();
        for (Map.Entry<Symbol, Expression> assignment : assignments.entrySet()) {
            int output = symbols.id(assignment.getKey());
            constraints = switch (assignment.getValue()) {
                case Reference reference -> constraints.withEquivalent(output, id(reference));
                case Constant _ -> constraints.withConstants(SymbolSet.of(output));
                default -> constraints;
            };
            if (isNonNull(assignment.getValue(), symbol -> input.isNonNull(symbols.id(symbol)))) {
                nonNull.add(assignment.getKey());
            }
        }
        return constraints.withNonNull(symbols.set(nonNull.build()));
    }

    private SymbolSet nonNullColumns(TableScanNode scan)
    {
        // Every row matches the part of the predicate that the connector enforces. A column that the connector declares as
        // never null can still have nulls, because some connectors do not declare hidden or pushed down columns correctly.
        Map<ColumnHandle, Domain> domains = scan.getEnforcedConstraint().getDomains().orElse(ImmutableMap.of());
        return symbols.set(scan.getAssignments().entrySet().stream()
                .filter(assignment -> domains.containsKey(assignment.getValue()) && !domains.get(assignment.getValue()).isNullAllowed())
                .map(Map.Entry::getKey)
                .collect(toImmutableList()));
    }

    private static SymbolSet nonNullUnionOutputs(LogicalUnion union, List<LogicalProperties> inputs)
    {
        return SymbolSet.copyOf(IntStream.range(0, union.output().size())
                .filter(index -> IntStream.range(0, inputs.size())
                        .allMatch(input -> inputs.get(input).constraints().isNonNull(union.inputSymbols().get(input).getInt(index))))
                .map(union.output()::getInt));
    }

    private RowConstraints joinConstraints(LogicalJoin join, LogicalProperties left, LogicalProperties right)
    {
        // A row stays unique only if it cannot match more than one row from the other side
        boolean leftUnique = right.atMostOneRow() || right.constraints().isUnique(SymbolSet.copyOf(join.rightKeys()));
        boolean rightUnique = left.atMostOneRow() || left.constraints().isUnique(SymbolSet.copyOf(join.leftKeys()));
        RowConstraints leftConstraints = joinedConstraints(left, leftUnique);
        RowConstraints rightConstraints = joinedConstraints(right, rightUnique);
        return switch (join.type()) {
            case INNER -> {
                RowConstraints constraints = leftConstraints.and(rightConstraints);
                for (int i = 0; i < join.leftKeys().size(); i++) {
                    constraints = constraints.withEquivalent(join.leftKeys().getInt(i), join.rightKeys().getInt(i));
                }
                // The right keys are equal to them
                SymbolSet nonNull = SymbolSet.copyOf(join.leftKeys());
                if (join.filter().isPresent()) {
                    nonNull = nonNull.union(symbols.set(nonNullIfTrue(join.filter().get())));
                }
                yield constraints.withNonNull(nonNull);
            }
            case LEFT -> leftConstraints.and(rightConstraints.nullExtended());
            case RIGHT -> leftConstraints.nullExtended().and(rightConstraints);
            case FULL -> leftConstraints.nullExtended().and(rightConstraints.nullExtended());
            // The rows of one side, each of them at most once
            case LEFT_SEMI -> left.constraints().withNonNull(SymbolSet.copyOf(join.leftKeys()));
            case RIGHT_SEMI -> right.constraints().withNonNull(SymbolSet.copyOf(join.rightKeys()));
            case LEFT_ANTI -> left.constraints();
            case RIGHT_ANTI -> right.constraints();
            // Each row of one side once, with the columns of a match or nulls
            case LEFT_MARK -> left.constraints().and(rightConstraints.nullExtended());
            case RIGHT_MARK -> leftConstraints.nullExtended().and(right.constraints());
        };
    }

    private static RowConstraints spatialJoinConstraints(LogicalSpatialJoin join, LogicalProperties left, LogicalProperties right)
    {
        RowConstraints leftConstraints = joinedConstraints(left, right.atMostOneRow());
        RowConstraints rightConstraints = joinedConstraints(right, left.atMostOneRow());
        return switch (join.node().getType()) {
            case INNER -> leftConstraints.and(rightConstraints);
            case LEFT -> leftConstraints.and(rightConstraints.nullExtended());
        };
    }

    /**
     * Returns what is still known about the rows of an input after a join.
     *
     * @param matchesAtMostOneRow whether the join never repeats a row of the input
     */
    private static RowConstraints joinedConstraints(LogicalProperties input, boolean matchesAtMostOneRow)
    {
        return matchesAtMostOneRow ? input.constraints() : input.constraints().withoutUniqueKeys();
    }

    private RowConstraints aggregationConstraints(LogicalAggregation aggregation, RowConstraints input)
    {
        RowConstraints constraints = input.withoutUniqueKeys();
        if (aggregation.hasGlobalGroupingSet()) {
            constraints = constraints.withoutNonNull();
        }
        if (aggregation.isComplete()) {
            constraints = constraints.withNonNull(symbols.set(nonNullAggregates(aggregation.aggregations())));
        }
        if (!aggregation.isComplete() || aggregation.isGlobal()) {
            return constraints;
        }
        // With several grouping sets, the group id is one of the keys
        SymbolSet key = SymbolSet.copyOf(aggregation.groupingKeys());
        return constraints.withUniqueKey(key, key.union(symbols.set(aggregation.aggregations().keySet())));
    }

    private RowConstraints groupIdConstraints(LogicalGroupId groupId, RowConstraints input)
    {
        RowConstraints constraints = input.withoutUniqueKeys();
        for (Symbol column : groupId.commonGroupingColumns()) {
            constraints = constraints.withEquivalent(symbols.id(column), symbols.id(groupId.groupingColumns().get(column)));
        }
        return constraints;
    }

    private int id(Reference reference)
    {
        return symbols.id(Symbol.from(reference));
    }
}
