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
import com.google.common.collect.Maps;
import com.google.common.collect.SetMultimap;
import io.airlift.slice.Slice;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.Lambda;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.VarcharType;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.iceberg.VariantPath.removeNestedPaths;
import static io.trino.spi.expression.StandardFunctions.SUBSCRIPT_FUNCTION_NAME;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.util.Objects.requireNonNull;

/// Finds the fields of variant columns that expressions use.
final class VariantExpressions
{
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

    private static boolean isPrunable(IcebergColumnHandle column)
    {
        return column.isBaseColumn() && column.getType().equals(VARIANT) && column.getVariantPaths().isEmpty();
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
