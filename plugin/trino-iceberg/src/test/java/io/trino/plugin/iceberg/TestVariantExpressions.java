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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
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
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.plugin.iceberg.ColumnIdentity.TypeCategory.STRUCT;
import static io.trino.plugin.iceberg.ColumnIdentity.primitiveColumnIdentity;
import static io.trino.plugin.iceberg.VariantExpressions.extractVariantPredicates;
import static io.trino.plugin.iceberg.VariantExpressions.pruneVariantColumns;
import static io.trino.spi.expression.StandardFunctions.ARRAY_CONSTRUCTOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.BETWEEN_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.CAST_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.IN_PREDICATE_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.NOT_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.OR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.SUBSCRIPT_FUNCTION_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.type.JsonType.JSON;
import static java.lang.Double.NaN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestVariantExpressions
{
    private static final Variable COLUMN = new Variable("v", VARIANT);
    private static final Variable NESTED_COLUMN = new Variable("nested", VARIANT);
    private static final Map<String, ColumnHandle> ASSIGNMENTS = ImmutableMap.of(
            COLUMN.getName(), IcebergColumnHandle.optional(primitiveColumnIdentity(1, "v")).columnType(VARIANT).build(),
            NESTED_COLUMN.getName(), IcebergColumnHandle.optional(new ColumnIdentity(2, "r", STRUCT, ImmutableList.of(primitiveColumnIdentity(3, "nested"))))
                    .fieldType(rowType(field("nested", VARIANT)), VARIANT)
                    .path(3)
                    .build());

    @Test
    void testPruneVariantColumns()
    {
        assertPrunedPaths(ImmutableList.of(subscript(COLUMN, "a"), subscript(COLUMN, "b", "c")), "a", "b.c");
        // A field of a field that is read as a whole
        assertPrunedPaths(ImmutableList.of(subscript(COLUMN, "a", "b", "c"), subscript(COLUMN, "a"), subscript(COLUMN, "ab")), "a", "ab");

        // Uses of the whole column
        assertPrunedPaths(ImmutableList.of(subscript(COLUMN, "a"), COLUMN));
        assertPrunedPaths(ImmutableList.of(subscript(COLUMN, "a"), subscript(COLUMN, new Constant(1L, BIGINT))));
        assertPrunedPaths(ImmutableList.of(subscript(COLUMN, "a"), subscript(COLUMN, invalidName())));
        assertPrunedPaths(ImmutableList.of(subscript(COLUMN, "a"), subscript(subscript(COLUMN, invalidName()), "b")));

        // An argument with the name of the column hides it
        assertPrunedPaths(ImmutableList.of(subscript(COLUMN, "a"), lambda(new Variable("x", VARIANT), subscript(COLUMN, "b"))), "a", "b");
        assertPrunedPaths(ImmutableList.of(subscript(COLUMN, "a"), lambda(COLUMN, subscript(COLUMN, "b"))), "a");

        assertPrunedPaths(ImmutableList.of(subscript(NESTED_COLUMN, "a")));

        assertThatThrownBy(() -> new VariantPath(ImmutableList.of()))
                .hasMessage("fieldNames is empty");
    }

    /// @param paths the paths with a dot between the names. Empty if the whole column is read.
    private static void assertPrunedPaths(List<ConnectorExpression> projections, String... paths)
    {
        Map<String, ColumnHandle> pruned = pruneVariantColumns(projections, ASSIGNMENTS);
        assertThat(((IcebergColumnHandle) pruned.get(COLUMN.getName())).getVariantPaths().stream()
                .map(path -> String.join(".", path.fieldNames())))
                .containsExactlyInAnyOrder(paths);
        assertThat(pruned).containsEntry(NESTED_COLUMN.getName(), ASSIGNMENTS.get(NESTED_COLUMN.getName()));
    }

    @Test
    void testExtractVariantPredicates()
    {
        ConnectorExpression field = cast(subscript(COLUMN, "a"), BIGINT);
        ConnectorExpression five = new Constant(5L, BIGINT);
        ConnectorExpression nine = new Constant(9L, BIGINT);

        assertPredicate(call(EQUAL_OPERATOR_FUNCTION_NAME, field, five), Range.equal(BIGINT, 5L));
        assertPredicate(call(EQUAL_OPERATOR_FUNCTION_NAME, five, field), Range.equal(BIGINT, 5L));
        assertPredicate(call(LESS_THAN_OPERATOR_FUNCTION_NAME, field, five), Range.lessThan(BIGINT, 5L));
        assertPredicate(call(LESS_THAN_OPERATOR_FUNCTION_NAME, five, field), Range.greaterThan(BIGINT, 5L));
        assertPredicate(call(LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, field, five), Range.lessThanOrEqual(BIGINT, 5L));
        assertPredicate(call(LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, five, field), Range.greaterThanOrEqual(BIGINT, 5L));
        assertPredicate(call(GREATER_THAN_OPERATOR_FUNCTION_NAME, field, five), Range.greaterThan(BIGINT, 5L));
        assertPredicate(call(GREATER_THAN_OPERATOR_FUNCTION_NAME, five, field), Range.lessThan(BIGINT, 5L));
        assertPredicate(call(GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, field, five), Range.greaterThanOrEqual(BIGINT, 5L));
        assertPredicate(call(GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, five, field), Range.lessThanOrEqual(BIGINT, 5L));
        assertPredicate(call(BETWEEN_FUNCTION_NAME, field, five, nine), Range.range(BIGINT, 5L, true, 9L, true));
        assertPredicate(call(IN_PREDICATE_FUNCTION_NAME, field, array(five, nine)), Range.equal(BIGINT, 5L), Range.equal(BIGINT, 9L));

        ConnectorExpression equal = call(EQUAL_OPERATOR_FUNCTION_NAME, field, five);
        assertNoPredicate(call(OR_FUNCTION_NAME, equal, equal));
        assertNoPredicate(call(NOT_EQUAL_OPERATOR_FUNCTION_NAME, field, five));
        assertNoPredicate(call(EQUAL_OPERATOR_FUNCTION_NAME, field, new Constant(null, BIGINT)));
        assertNoPredicate(call(IN_PREDICATE_FUNCTION_NAME, field, array(five, new Constant(null, BIGINT))));
        assertNoPredicate(call(EQUAL_OPERATOR_FUNCTION_NAME, cast(subscript(COLUMN, "a"), DOUBLE), new Constant(NaN, DOUBLE)));
        // JSON values do not have an order
        assertNoPredicate(call(EQUAL_OPERATOR_FUNCTION_NAME, cast(subscript(COLUMN, "a"), JSON), new Constant(utf8Slice("5"), JSON)));
        assertNoPredicate(call(EQUAL_OPERATOR_FUNCTION_NAME, cast(COLUMN, BIGINT), five));
        assertNoPredicate(call(EQUAL_OPERATOR_FUNCTION_NAME, cast(subscript(NESTED_COLUMN, "a"), BIGINT), five));
        // The wrong number of arguments
        assertNoPredicate(call(BETWEEN_FUNCTION_NAME, field, five));
        assertNoPredicate(call(LESS_THAN_OPERATOR_FUNCTION_NAME, field, five, nine));
    }

    private static void assertPredicate(ConnectorExpression expression, Range... ranges)
    {
        assertThat(extractVariantPredicates(expression, ASSIGNMENTS))
                .containsExactly(new VariantPredicate(
                        (IcebergColumnHandle) ASSIGNMENTS.get(COLUMN.getName()),
                        new VariantPath(ImmutableList.of("a")),
                        Domain.create(ValueSet.copyOfRanges(BIGINT, ImmutableList.copyOf(ranges)), false)));
    }

    private static void assertNoPredicate(ConnectorExpression expression)
    {
        assertThat(extractVariantPredicates(expression, ASSIGNMENTS)).isEmpty();
    }

    private static ConnectorExpression call(FunctionName function, ConnectorExpression... arguments)
    {
        return new Call(BOOLEAN, function, ImmutableList.copyOf(arguments));
    }

    private static ConnectorExpression cast(ConnectorExpression expression, Type type)
    {
        return new Call(type, CAST_FUNCTION_NAME, ImmutableList.of(expression));
    }

    private static ConnectorExpression array(ConnectorExpression... elements)
    {
        return new Call(new ArrayType(BIGINT), ARRAY_CONSTRUCTOR_FUNCTION_NAME, ImmutableList.copyOf(elements));
    }

    private static ConnectorExpression subscript(ConnectorExpression variant, String... names)
    {
        for (String name : names) {
            variant = subscript(variant, new Constant(utf8Slice(name), VARCHAR));
        }
        return variant;
    }

    private static ConnectorExpression subscript(ConnectorExpression variant, Constant key)
    {
        return new Call(VARIANT, SUBSCRIPT_FUNCTION_NAME, ImmutableList.of(variant, key));
    }

    private static Constant invalidName()
    {
        Slice invalidUtf8 = wrappedBuffer((byte) 0xFF);
        return new Constant(invalidUtf8, VARCHAR);
    }

    private static ConnectorExpression lambda(Variable argument, ConnectorExpression body)
    {
        return new Lambda(new FunctionType(ImmutableList.of(argument.getType()), body.getType()), ImmutableList.of(argument), body);
    }
}
