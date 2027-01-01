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
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;

import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;

/**
 * Computes the grouping keys that the other keys determine after the aggregation, instead of grouping by them.
 * <p>
 * Transforms:
 * <pre>
 * - Aggregation (group by a, f(a))
 *    - Project (a, f(a), b)
 *       - Source (a, b)
 * </pre>
 * Into:
 * <pre>
 * - Project (a, f(a))
 *    - Aggregation (group by a)
 *       - Project (a, b)
 *          - Source (a, b)
 * </pre>
 * The aggregation keeps every distinct value of {@code a}, so {@code f} is evaluated on the same values as before and
 * cannot fail on a new one.
 */
public final class DerivedGroupingKeys
{
    private DerivedGroupingKeys() {}

    public static Optional<PlanNode> removeDerivedGroupingKeys(AggregationNode aggregation, UnaryOperator<PlanNode> resolver, PlanNodeIdAllocator idAllocator)
    {
        if (!isSupportedAggregation(aggregation) || !(resolver.apply(aggregation.getSource()) instanceof ProjectNode project)) {
            return Optional.empty();
        }
        Assignments assignments = project.getAssignments();

        // The first grouping key that passes each input column through
        Map<Symbol, Reference> columnKeys = new HashMap<>();
        for (Symbol key : aggregation.getGroupingKeys()) {
            if (assignments.get(key) instanceof Reference column) {
                columnKeys.putIfAbsent(Symbol.from(column), key.toSymbolReference());
            }
        }

        Map<Symbol, Expression> derivedKeys = new LinkedHashMap<>();
        ImmutableList.Builder<Symbol> remainingKeysBuilder = ImmutableList.builder();
        for (Symbol key : aggregation.getGroupingKeys()) {
            Expression expression = assignments.get(key);
            if (isDerived(expression, columnKeys)) {
                derivedKeys.put(key, inlineSymbols(columnKeys, expression));
            }
            else {
                remainingKeysBuilder.add(key);
            }
        }
        List<Symbol> remainingKeys = remainingKeysBuilder.build();
        // Without keys, the aggregation would produce a row for an empty input
        if (derivedKeys.isEmpty() || remainingKeys.isEmpty()) {
            return Optional.empty();
        }

        ImmutableSet.Builder<Symbol> requiredInputs = ImmutableSet.<Symbol>builder()
                .addAll(remainingKeys);
        aggregation.getAggregations().values().forEach(function -> requiredInputs.addAll(SymbolsExtractor.extractUnique(function)));

        AggregationNode newAggregation = AggregationNode.builderFrom(aggregation)
                .setSource(new ProjectNode(project.getId(), project.getSource(), assignments.filter(requiredInputs.build())))
                .setGroupingSets(singleGroupingSet(remainingKeys))
                .build();

        return Optional.of(new ProjectNode(
                idAllocator.getNextId(),
                newAggregation,
                Assignments.builder()
                        .putIdentities(newAggregation.getOutputSymbols())
                        .putAll(derivedKeys)
                        .build()));
    }

    public static boolean isSupportedAggregation(AggregationNode aggregation)
    {
        return aggregation.getStep() == SINGLE
                && aggregation.getGroupingSetCount() == 1
                && aggregation.getGroupingKeys().size() > 1
                && aggregation.getGroupIdSymbol().isEmpty()
                && aggregation.getPreGroupedSymbols().isEmpty();
    }

    private static boolean isDerived(Expression expression, Map<Symbol, Reference> columnKeys)
    {
        if (expression instanceof Reference) {
            return false;
        }
        Set<Symbol> columns = SymbolsExtractor.extractUnique(expression);
        return columnKeys.keySet().containsAll(columns)
                && columns.stream().allMatch(column -> equalValuesAreIdentical(column.type()))
                && isDeterministic(expression);
    }

    /**
     * Whether an expression gives the same result for any two equal values of the type. A group keeps one of its equal
     * keys, so for other types the values of the expression could belong to different groups. For example, 0.0 and -0.0
     * are equal doubles, but 1 divided by them is not. A type that is not known to qualify does not.
     */
    private static boolean equalValuesAreIdentical(Type type)
    {
        return switch (type) {
            case BooleanType _,
                 TinyintType _,
                 SmallintType _,
                 IntegerType _,
                 BigintType _,
                 DecimalType _,
                 DateType _,
                 TimeType _,
                 TimestampType _,
                 VarcharType _,
                 CharType _,
                 VarbinaryType _,
                 UuidType _ -> true;
            case ArrayType arrayType -> equalValuesAreIdentical(arrayType.getElementType());
            case RowType rowType -> rowType.getFieldTypes().stream().allMatch(DerivedGroupingKeys::equalValuesAreIdentical);
            default -> false;
        };
    }
}
