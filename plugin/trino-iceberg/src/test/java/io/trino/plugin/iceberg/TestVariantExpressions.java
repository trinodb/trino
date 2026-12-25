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
import io.trino.spi.expression.Lambda;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.FunctionType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.plugin.iceberg.ColumnIdentity.TypeCategory.STRUCT;
import static io.trino.plugin.iceberg.ColumnIdentity.primitiveColumnIdentity;
import static io.trino.plugin.iceberg.VariantExpressions.pruneVariantColumns;
import static io.trino.spi.expression.StandardFunctions.SUBSCRIPT_FUNCTION_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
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
