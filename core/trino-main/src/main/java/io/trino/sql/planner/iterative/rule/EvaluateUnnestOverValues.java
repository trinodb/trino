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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.spi.block.Block;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.UnnestNode.Mapping;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getEvaluateUnnestOverValuesMaxRowCount;
import static io.trino.matching.Capture.newCapture;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.sql.planner.iterative.rule.Util.fieldConstants;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.Patterns.source;
import static io.trino.sql.planner.plan.Patterns.unnest;
import static io.trino.sql.planner.plan.Patterns.values;
import static java.lang.Math.max;

/**
 * Replaces an unnest of constant arrays and maps from a VALUES source with a VALUES of the unnested rows, so that
 * filters above it can be evaluated over constants by {@link PushFilterIntoValues}.
 */
public class EvaluateUnnestOverValues
        implements Rule<UnnestNode>
{
    // Limits plan growth: each replicated value is copied into every row unnested from its source row
    @VisibleForTesting
    static final long MAX_REPLICATED_SIZE_IN_BYTES = 1 << 20;

    private static final Capture<ValuesNode> VALUES = newCapture();

    private static final Pattern<UnnestNode> PATTERN = unnest()
            .matching(unnest -> unnest.getJoinType() == INNER || unnest.getJoinType() == LEFT)
            .with(source().matching(values().capturedAs(VALUES)));

    @Override
    public Pattern<UnnestNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Result apply(UnnestNode node, Captures captures, Context context)
    {
        ValuesNode valuesNode = captures.get(VALUES);
        int maxRowCount = getEvaluateUnnestOverValuesMaxRowCount(context.getSession());
        long unnestedRowCount = 0;
        long replicatedSizeInBytes = 0;
        ImmutableList.Builder<Expression> unnestedRows = ImmutableList.builder();
        for (Expression row : valuesNode.getRows().orElseThrow()) {
            Optional<List<Constant>> items = constantItems(row);
            if (items.isEmpty()) {
                return Result.empty();
            }
            ImmutableMap.Builder<Symbol, Constant> sourceRowBuilder = ImmutableMap.builder();
            for (int column = 0; column < valuesNode.getOutputSymbols().size(); column++) {
                sourceRowBuilder.put(valuesNode.getOutputSymbols().get(column), items.get().get(column));
            }
            Map<Symbol, Constant> sourceRow = sourceRowBuilder.buildOrThrow();

            int outputRowCount = outputRowCount(node, sourceRow);
            unnestedRowCount += outputRowCount;
            replicatedSizeInBytes += outputRowCount * replicatedSizeInBytes(node, sourceRow);
            if (unnestedRowCount > maxRowCount || replicatedSizeInBytes > MAX_REPLICATED_SIZE_IN_BYTES) {
                return Result.empty();
            }

            int maxElementCount = maxElementCount(node, sourceRow);
            for (int position = 0; position < outputRowCount; position++) {
                ImmutableList.Builder<Expression> unnestedRow = ImmutableList.builder();
                for (Symbol symbol : node.getReplicateSymbols()) {
                    unnestedRow.add(sourceRow.get(symbol));
                }
                for (Mapping mapping : node.getMappings()) {
                    Constant unnested = sourceRow.get(mapping.getInput());
                    if (position < elementCount(unnested)) {
                        unnestedRow.addAll(elementOutputs(unnested, position));
                    }
                    else {
                        unnestedRow.addAll(nullConstants(mapping.getOutputs().stream()
                                .map(Symbol::type)
                                .collect(toImmutableList())));
                    }
                }
                if (node.getOrdinalitySymbol().isPresent()) {
                    unnestedRow.add(new Constant(BIGINT, position < maxElementCount ? position + 1L : null));
                }
                unnestedRows.add(new Row(unnestedRow.build()));
            }
        }

        return Result.ofPlanNode(new ValuesNode(node.getId(), node.getOutputSymbols(), unnestedRows.build()));
    }

    // LEFT unnest outputs one row with null outputs and null ordinality for a source row with no elements
    private static int outputRowCount(UnnestNode node, Map<Symbol, Constant> sourceRow)
    {
        int maxElementCount = maxElementCount(node, sourceRow);
        if (node.getJoinType() == LEFT) {
            return max(maxElementCount, 1);
        }
        return maxElementCount;
    }

    private static long replicatedSizeInBytes(UnnestNode node, Map<Symbol, Constant> sourceRow)
    {
        return node.getReplicateSymbols().stream()
                .mapToLong(symbol -> sourceRow.get(symbol).getValueAsBlock().getSizeInBytes())
                .sum();
    }

    private static int maxElementCount(UnnestNode node, Map<Symbol, Constant> sourceRow)
    {
        return node.getMappings().stream()
                .mapToInt(mapping -> elementCount(sourceRow.get(mapping.getInput())))
                .max()
                .orElse(0);
    }

    private static int elementCount(Constant unnested)
    {
        return switch (unnested.value()) {
            case null -> 0;
            case Block array -> array.getPositionCount();
            case SqlMap map -> map.getSize();
            default -> throw new IllegalArgumentException("Unexpected unnest input type: " + unnested.type());
        };
    }

    private static List<Constant> elementOutputs(Constant unnested, int position)
    {
        return switch (unnested.type()) {
            case ArrayType arrayType when arrayType.getElementType() instanceof RowType rowType -> {
                SqlRow row = (SqlRow) readNativeValue(rowType, (Block) unnested.value(), position);
                if (row == null) {
                    yield nullConstants(rowType.getFieldTypes());
                }
                yield fieldConstants(rowType, row);
            }
            case ArrayType arrayType -> ImmutableList.of(
                    new Constant(arrayType.getElementType(), readNativeValue(arrayType.getElementType(), (Block) unnested.value(), position)));
            case MapType mapType -> {
                SqlMap map = (SqlMap) unnested.value();
                int entry = map.getRawOffset() + position;
                yield ImmutableList.of(
                        new Constant(mapType.getKeyType(), readNativeValue(mapType.getKeyType(), map.getRawKeyBlock(), entry)),
                        new Constant(mapType.getValueType(), readNativeValue(mapType.getValueType(), map.getRawValueBlock(), entry)));
            }
            default -> throw new IllegalArgumentException("Unexpected unnest input type: " + unnested.type());
        };
    }

    private static List<Constant> nullConstants(List<Type> types)
    {
        return types.stream()
                .map(type -> new Constant(type, null))
                .collect(toImmutableList());
    }

    private static Optional<List<Constant>> constantItems(Expression row)
    {
        return switch (row) {
            case Row(List<Expression> items, Type _) when items.stream().allMatch(Constant.class::isInstance) -> Optional.of(items.stream()
                    .map(Constant.class::cast)
                    .collect(toImmutableList()));
            case Constant(RowType type, SqlRow value) -> Optional.of(fieldConstants(type, value));
            default -> Optional.empty();
        };
    }
}
