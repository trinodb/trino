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
package io.trino.plugin.iceberg;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.collect.SetMultimap;
import io.airlift.slice.Slice;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.FunctionName;
import io.trino.spi.expression.Lambda;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.base.expression.ConnectorExpressions.extractConjuncts;
import static io.trino.plugin.iceberg.VariantPath.removeNestedPaths;
import static io.trino.spi.expression.StandardFunctions.ARRAY_CONSTRUCTOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.BETWEEN_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.CAST_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.IN_PREDICATE_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.SUBSCRIPT_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.TRY_CAST_FUNCTION_NAME;
import static io.trino.spi.type.TypeUtils.isFloatingPointNaN;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.util.Objects.requireNonNull;

/// Finds the fields of variant columns that expressions use, and the conditions on them.
final class VariantExpressions
{
    /// The function with the same result when the arguments are in the other order
    private static final Map<FunctionName, FunctionName> FLIPPED_COMPARISONS = ImmutableMap.of(
            EQUAL_OPERATOR_FUNCTION_NAME, EQUAL_OPERATOR_FUNCTION_NAME,
            LESS_THAN_OPERATOR_FUNCTION_NAME, GREATER_THAN_OPERATOR_FUNCTION_NAME,
            LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME,
            GREATER_THAN_OPERATOR_FUNCTION_NAME, LESS_THAN_OPERATOR_FUNCTION_NAME,
            GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME);

    private VariantExpressions() {}

    /// Restricts the variant columns to the fields that the projections use. A column with any other use is not changed, because
    /// the other use needs all fields. A column that is already restricted is not changed either.
    static Map<String, ColumnHandle> pruneVariantColumns(List<ConnectorExpression> projections, Map<String, ColumnHandle> assignments)
    {
        if (assignments.values().stream().noneMatch(column -> isPrunable((IcebergColumnHandle) column))) {
            return assignments;
        }
        ColumnUses uses = new ColumnUses(HashMultimap.create(), new HashSet<>());
        projections.forEach(projection -> collectColumnUses(projection, assignments, uses));
        return ImmutableMap.copyOf(Maps.transformValues(assignments, handle -> {
            IcebergColumnHandle column = (IcebergColumnHandle) handle;
            // Two variables can refer to the same column
            Set<VariantPath> paths = uses.variantPaths().get(column.getId());
            if (!isPrunable(column) || paths.isEmpty() || uses.wholeColumns().contains(column.getId())) {
                return column;
            }
            return column.withVariantPaths(removeNestedPaths(paths));
        }));
    }

    /// Finds the comparisons of variant fields with constants in the conjuncts of the expression. The expression is only true for
    /// rows that match all of them, but can be false for these rows too.
    static Set<VariantPredicate> extractVariantPredicates(ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        if (assignments.values().stream().noneMatch(column -> isVariantColumn((IcebergColumnHandle) column))) {
            return ImmutableSet.of();
        }
        return extractConjuncts(expression).stream()
                .flatMap(conjunct -> extractVariantPredicate(conjunct, assignments).stream())
                .collect(toImmutableSet());
    }

    private static Optional<VariantPredicate> extractVariantPredicate(ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        if (!(expression instanceof Call call)) {
            return Optional.empty();
        }
        FunctionName function = call.getFunctionName();
        if (call.getArguments().size() != (function.equals(BETWEEN_FUNCTION_NAME) ? 3 : 2)) {
            return Optional.empty();
        }
        List<ConnectorExpression> arguments = call.getArguments();
        if (FLIPPED_COMPARISONS.containsKey(function) && arguments.getFirst() instanceof Constant) {
            function = FLIPPED_COMPARISONS.get(function);
            arguments = arguments.reversed();
        }

        // The value is compared after a cast, because there is no order between variants. The predicate is only used for values that
        // already have the type of the cast, or a narrower integer type, so TRY_CAST has the same result as CAST.
        if (!(arguments.getFirst() instanceof Call cast)
                || !(cast.getFunctionName().equals(CAST_FUNCTION_NAME) || cast.getFunctionName().equals(TRY_CAST_FUNCTION_NAME))
                || cast.getArguments().size() != 1
                || !cast.getType().isOrderable()) {
            return Optional.empty();
        }
        Optional<VariantField> field = matchVariantField(cast.getArguments().getFirst(), assignments);
        if (field.isEmpty()) {
            return Optional.empty();
        }
        return extractValues(cast.getType(), function, arguments.subList(1, arguments.size()))
                .map(values -> new VariantPredicate(field.get().column().withoutVariantPaths(), field.get().path(), Domain.create(values, false)));
    }

    private static Optional<ValueSet> extractValues(Type type, FunctionName function, List<ConnectorExpression> operands)
    {
        if (function.equals(IN_PREDICATE_FUNCTION_NAME)) {
            if (!(operands.getFirst() instanceof Call array) || !array.getFunctionName().equals(ARRAY_CONSTRUCTOR_FUNCTION_NAME)) {
                return Optional.empty();
            }
            operands = array.getArguments();
        }
        List<Object> constants = operands.stream()
                .filter(operand -> operand instanceof Constant constant && isComparableConstant(type, constant))
                .map(operand -> ((Constant) operand).getValue())
                .collect(toImmutableList());
        if (constants.isEmpty() || constants.size() < operands.size()) {
            return Optional.empty();
        }
        Object first = constants.getFirst();
        if (function.equals(EQUAL_OPERATOR_FUNCTION_NAME) || function.equals(IN_PREDICATE_FUNCTION_NAME)) {
            return Optional.of(ValueSet.copyOf(type, constants));
        }
        if (function.equals(LESS_THAN_OPERATOR_FUNCTION_NAME)) {
            return Optional.of(ValueSet.ofRanges(Range.lessThan(type, first)));
        }
        if (function.equals(LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME)) {
            return Optional.of(ValueSet.ofRanges(Range.lessThanOrEqual(type, first)));
        }
        if (function.equals(GREATER_THAN_OPERATOR_FUNCTION_NAME)) {
            return Optional.of(ValueSet.ofRanges(Range.greaterThan(type, first)));
        }
        if (function.equals(GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME)) {
            return Optional.of(ValueSet.ofRanges(Range.greaterThanOrEqual(type, first)));
        }
        if (function.equals(BETWEEN_FUNCTION_NAME)) {
            return Optional.of(ValueSet.ofRanges(Range.greaterThanOrEqual(type, first))
                    .intersect(ValueSet.ofRanges(Range.lessThanOrEqual(type, constants.getLast()))));
        }
        return Optional.empty();
    }

    private static boolean isComparableConstant(Type type, Constant constant)
    {
        return constant.getType().equals(type) && constant.getValue() != null && !isFloatingPointNaN(type, constant.getValue());
    }

    private static boolean isPrunable(IcebergColumnHandle column)
    {
        return isVariantColumn(column) && column.getVariantPaths().isEmpty();
    }

    private static boolean isVariantColumn(IcebergColumnHandle column)
    {
        return column.isBaseColumn() && column.getType().equals(VARIANT);
    }

    private static void collectColumnUses(ConnectorExpression expression, Map<String, ColumnHandle> assignments, ColumnUses uses)
    {
        Optional<VariantField> field = matchVariantField(expression, assignments);
        if (field.isPresent()) {
            uses.variantPaths().put(field.get().column().getId(), field.get().path());
            return;
        }
        if (expression instanceof Variable variable) {
            if (assignments.get(variable.getName()) instanceof IcebergColumnHandle column) {
                uses.wholeColumns().add(column.getId());
            }
            return;
        }
        if (expression instanceof Lambda lambda) {
            // The body is not a child of the lambda. An argument hides a column with the same name.
            Set<String> arguments = lambda.getArguments().stream()
                    .map(Variable::getName)
                    .collect(toImmutableSet());
            collectColumnUses(lambda.getBody(), Maps.filterKeys(assignments, name -> !arguments.contains(name)), uses);
            return;
        }
        expression.getChildren().forEach(child -> collectColumnUses(child, assignments, uses));
    }

    /// Matches a chain of subscripts with constant names over a top-level variant column.
    private static Optional<VariantField> matchVariantField(ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        List<String> fieldNames = new ArrayList<>();
        while (expression instanceof Call call
                && call.getFunctionName().equals(SUBSCRIPT_FUNCTION_NAME)
                && call.getArguments().size() == 2
                && call.getArguments().getFirst().getType().equals(VARIANT)
                && call.getArguments().get(1) instanceof Constant constant
                && constant.getType() instanceof VarcharType
                && constant.getValue() instanceof Slice name
                // A name that is not valid UTF-8 does not survive the round trip. It cannot be the name of a Parquet field, which is a string.
                && utf8Slice(name.toStringUtf8()).equals(name)) {
            fieldNames.add(name.toStringUtf8());
            expression = call.getArguments().getFirst();
        }
        if (fieldNames.isEmpty()
                || !(expression instanceof Variable variable)
                || !(assignments.get(variable.getName()) instanceof IcebergColumnHandle column)
                || !column.isBaseColumn()) {
            return Optional.empty();
        }
        return Optional.of(new VariantField(column, new VariantPath(fieldNames.reversed())));
    }

    private record VariantField(IcebergColumnHandle column, VariantPath path)
    {
        private VariantField
        {
            requireNonNull(column, "column is null");
            requireNonNull(path, "path is null");
        }
    }

    /// @param variantPaths the fields of variant columns by the id of the column
    /// @param wholeColumns the ids of the columns with any other use
    private record ColumnUses(SetMultimap<Integer, VariantPath> variantPaths, Set<Integer> wholeColumns) {}
}
