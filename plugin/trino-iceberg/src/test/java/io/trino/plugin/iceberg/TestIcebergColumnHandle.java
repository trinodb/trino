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
import com.google.common.collect.ImmutableSet;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.type.TypeDeserializer;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.Map;
import java.util.Set;

import static io.trino.plugin.iceberg.ColumnIdentity.TypeCategory.ARRAY;
import static io.trino.plugin.iceberg.ColumnIdentity.TypeCategory.PRIMITIVE;
import static io.trino.plugin.iceberg.ColumnIdentity.TypeCategory.STRUCT;
import static io.trino.plugin.iceberg.ColumnIdentity.primitiveColumnIdentity;
import static io.trino.plugin.iceberg.IcebergColumnHandle.mergeBaseColumns;
import static io.trino.plugin.iceberg.IcebergColumnHandle.partitionColumnHandle;
import static io.trino.plugin.iceberg.IcebergColumnHandle.pathColumnHandle;
import static io.trino.plugin.iceberg.IcebergMetadataColumn.FILE_PATH;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestIcebergColumnHandle
{
    // root row(inner row(leaf bigint, numbers array(bigint)), last bigint)
    private static final ColumnIdentity LEAF = primitiveColumnIdentity(3, "leaf");
    private static final ColumnIdentity NUMBERS = new ColumnIdentity(4, "numbers", ARRAY, ImmutableList.of(primitiveColumnIdentity(5, "element")));
    private static final ColumnIdentity INNER = struct(2, "inner", LEAF, NUMBERS);
    private static final ColumnIdentity LAST = primitiveColumnIdentity(6, "last");
    private static final ColumnIdentity ROOT = struct(1, "root", INNER, LAST);
    private static final RowType INNER_TYPE = rowType(RowType.field("leaf", BIGINT), RowType.field("numbers", new ArrayType(BIGINT)));
    private static final RowType ROOT_TYPE = rowType(RowType.field("inner", INNER_TYPE), RowType.field("last", BIGINT));

    @Test
    public void testRoundTrip()
    {
        testRoundTrip(IcebergColumnHandle.optional(primitiveColumnIdentity(12, "blah")).columnType(BIGINT).comment("this is a comment").build());

        // Nested column
        ColumnIdentity foo1 = new ColumnIdentity(1, "foo1", PRIMITIVE, ImmutableList.of());
        ColumnIdentity foo2 = new ColumnIdentity(2, "foo2", PRIMITIVE, ImmutableList.of());
        ColumnIdentity foo3 = new ColumnIdentity(3, "foo3", ARRAY, ImmutableList.of(foo1));
        Type nestedColumnType = RowType.from(ImmutableList.of(
                RowType.field("foo2", BIGINT),
                RowType.field("foo3", new ArrayType(BIGINT))));
        IcebergColumnHandle nestedColumn = IcebergColumnHandle.optional(new ColumnIdentity(
                        5,
                        "foo5",
                        STRUCT,
                        ImmutableList.of(foo2, foo3)))
                .columnType(nestedColumnType)
                .build();
        testRoundTrip(nestedColumn);

        IcebergColumnHandle partialColumn = IcebergColumnHandle.optional(new ColumnIdentity(
                        5,
                        "foo5",
                        STRUCT,
                        ImmutableList.of(foo2, foo3)))
                .fieldType(nestedColumnType, BIGINT)
                .path(2)
                .build();
        testRoundTrip(partialColumn);

        IcebergColumnHandle variantColumn = IcebergColumnHandle.optional(primitiveColumnIdentity(6, "v")).columnType(VARIANT).build()
                .withVariantPaths(ImmutableSet.of(new VariantPath(ImmutableList.of("b")), new VariantPath(ImmutableList.of("a", "it's"))));
        testRoundTrip(variantColumn);
        assertThat(variantColumn).hasToString("6:v:variant{['a']['it''s'], ['b']}");

        IcebergPartitionColumn partitionColumn = new IcebergPartitionColumn(
                RowType.from(ImmutableList.of(RowType.field("part_bucket", INTEGER), RowType.field("ds", DATE))),
                ImmutableList.of(1000, 1001));
        testRoundTrip(partitionColumnHandle(partitionColumn));
    }

    @Test
    public void testVariantPaths()
    {
        Set<VariantPath> paths = ImmutableSet.of(new VariantPath(ImmutableList.of("a")));
        IcebergColumnHandle column = IcebergColumnHandle.optional(primitiveColumnIdentity(1, "v")).columnType(VARIANT).build();
        assertThat(column.withVariantPaths(paths)).isNotEqualTo(column);
        assertThat(column.withVariantPaths(paths).withoutVariantPaths()).isEqualTo(column);

        IcebergColumnHandle numberColumn = IcebergColumnHandle.optional(primitiveColumnIdentity(1, "x")).columnType(BIGINT).build();
        assertThatThrownBy(() -> numberColumn.withVariantPaths(paths))
                .hasMessage("Variant paths require a top-level variant column: bigint");
        IcebergColumnHandle nestedColumn = IcebergColumnHandle.optional(struct(1, "r", primitiveColumnIdentity(2, "v")))
                .fieldType(rowType(RowType.field("v", VARIANT)), VARIANT)
                .path(2)
                .build();
        assertThatThrownBy(() -> nestedColumn.withVariantPaths(paths))
                .hasMessage("Variant paths require a top-level variant column: variant");
    }

    @Test
    public void testMetadataColumnPredicates()
    {
        IcebergColumnHandle dataColumn = IcebergColumnHandle.optional(primitiveColumnIdentity(1, "id")).columnType(BIGINT).build();
        assertThat(dataColumn.isMetadataColumn()).isFalse();

        // A projected field of a data column is not a metadata column, whatever its field id
        ColumnIdentity field = new ColumnIdentity(FILE_PATH.getId(), "field", PRIMITIVE, ImmutableList.of());
        IcebergColumnHandle projectedField = IcebergColumnHandle.optional(new ColumnIdentity(2, "root", STRUCT, ImmutableList.of(field)))
                .fieldType(RowType.from(ImmutableList.of(RowType.field("field", BIGINT))), BIGINT)
                .path(FILE_PATH.getId())
                .build();
        assertThat(projectedField.getId()).isEqualTo(FILE_PATH.getId());
        assertThat(projectedField.isMetadataColumn()).isFalse();

        assertThat(pathColumnHandle().isMetadataColumn()).isTrue();
        assertThat(pathColumnHandle().isPartitionColumn()).isFalse();

        IcebergPartitionColumn partitionColumn = new IcebergPartitionColumn(
                RowType.from(ImmutableList.of(RowType.field("part_bucket", INTEGER))),
                ImmutableList.of(1000));
        IcebergColumnHandle partition = partitionColumnHandle(partitionColumn);
        assertThat(partition.isMetadataColumn()).isTrue();
        assertThat(partition.isPartitionColumn()).isTrue();
        assertThat(partition.isPartitionField()).isFalse();

        // A projected partition field keeps the metadata column as its base column, while its id is the partition field id
        IcebergColumnHandle partitionField = IcebergColumnHandle.optional(partition.getBaseColumnIdentity())
                .fieldType(partition.getType(), INTEGER)
                .path(1000)
                .build();
        assertThat(partitionField.getId()).isEqualTo(1000);
        assertThat(partitionField.isMetadataColumn()).isTrue();
        assertThat(partitionField.isPartitionColumn()).isFalse();
        assertThat(partitionField.isPartitionField()).isTrue();
    }

    @Test
    public void testProjectedColumnKeepsOwnBranch()
    {
        IcebergColumnHandle leafColumn = IcebergColumnHandle.optional(ROOT)
                .fieldType(ROOT_TYPE, BIGINT)
                .path(2, 3)
                .build();
        assertThat(leafColumn.getBaseColumnIdentity())
                .isEqualTo(struct(1, "root", struct(2, "inner", LEAF)));
        assertThat(leafColumn.getBaseType())
                .isEqualTo(rowType(RowType.field("inner", rowType(RowType.field("leaf", BIGINT)))));
        assertThat(leafColumn.getQualifiedName()).isEqualTo("root.inner.leaf");
        assertThat(leafColumn.getColumnIdentity()).isEqualTo(LEAF);
        testRoundTrip(leafColumn);

        IcebergColumnHandle structColumn = IcebergColumnHandle.optional(ROOT)
                .fieldType(ROOT_TYPE, INNER_TYPE)
                .path(2)
                .build();
        assertThat(structColumn.getBaseColumnIdentity()).isEqualTo(struct(1, "root", INNER));
        assertThat(structColumn.getBaseType()).isEqualTo(rowType(RowType.field("inner", INNER_TYPE)));
        assertThat(structColumn.getColumnIdentity()).isEqualTo(INNER);

        IcebergColumnHandle elementColumn = IcebergColumnHandle.optional(ROOT)
                .fieldType(ROOT_TYPE, BIGINT)
                .path(2, 4, 5)
                .build();
        assertThat(elementColumn.getBaseColumnIdentity()).isEqualTo(struct(1, "root", struct(2, "inner", NUMBERS)));
        assertThat(elementColumn.getBaseType())
                .isEqualTo(rowType(RowType.field("inner", rowType(RowType.field("numbers", new ArrayType(BIGINT))))));

        assertThat(IcebergColumnHandle.optional(structColumn.getBaseColumnIdentity())
                .fieldType(structColumn.getBaseType(), BIGINT)
                .path(2, 3)
                .build())
                .isEqualTo(leafColumn);
    }

    @Test
    public void testMergeBaseColumns()
    {
        IcebergColumnHandle rootColumn = IcebergColumnHandle.optional(ROOT).columnType(ROOT_TYPE).build();
        IcebergColumnHandle innerColumn = IcebergColumnHandle.optional(ROOT).fieldType(ROOT_TYPE, INNER_TYPE).path(2).build();
        IcebergColumnHandle leafColumn = IcebergColumnHandle.optional(ROOT).fieldType(ROOT_TYPE, BIGINT).path(2, 3).build();
        IcebergColumnHandle numbersColumn = IcebergColumnHandle.optional(ROOT).fieldType(ROOT_TYPE, new ArrayType(BIGINT)).path(2, 4).build();
        IcebergColumnHandle lastColumn = IcebergColumnHandle.optional(ROOT).fieldType(ROOT_TYPE, BIGINT).path(6).build();
        IcebergColumnHandle otherColumn = IcebergColumnHandle.optional(primitiveColumnIdentity(7, "other")).columnType(BIGINT).build();

        Map<Integer, IcebergColumnHandle> siblings = mergeBaseColumns(ImmutableList.of(otherColumn, lastColumn, numbersColumn, leafColumn));
        assertThat(siblings.keySet()).containsExactly(7, 1);
        assertThat(siblings.get(7)).isEqualTo(otherColumn);
        IcebergColumnHandle mergedRoot = siblings.get(1);
        assertThat(mergedRoot.isBaseColumn()).isTrue();
        assertThat(mergedRoot.getColumnIdentity())
                .isEqualTo(struct(1, "root", LAST, struct(2, "inner", NUMBERS, LEAF)));
        assertThat(mergedRoot.getColumnIdentity().getChildren())
                .extracting(ColumnIdentity::getId)
                .containsExactly(6, 2);
        assertThat(mergedRoot.getColumnIdentity().getChildByFieldId(2).getChildren())
                .extracting(ColumnIdentity::getId)
                .containsExactly(4, 3);
        assertThat(mergedRoot.getType()).isEqualTo(rowType(
                RowType.field("last", BIGINT),
                RowType.field("inner", rowType(RowType.field("numbers", new ArrayType(BIGINT)), RowType.field("leaf", BIGINT)))));

        IcebergColumnHandle mergedInner = mergeBaseColumns(ImmutableList.of(leafColumn, innerColumn)).get(1);
        assertThat(mergedInner.getColumnIdentity()).isEqualTo(struct(1, "root", INNER));
        assertThat(mergedInner.getType()).isEqualTo(rowType(RowType.field("inner", INNER_TYPE)));

        assertThat(mergeBaseColumns(ImmutableList.of(leafColumn, lastColumn, rootColumn)).get(1)).isEqualTo(rootColumn);
    }

    private static ColumnIdentity struct(int id, String name, ColumnIdentity... children)
    {
        return new ColumnIdentity(id, name, STRUCT, ImmutableList.copyOf(children));
    }

    private void testRoundTrip(IcebergColumnHandle expected)
    {
        JsonMapper jsonMapper = new JsonMapperProvider()
                .withJsonDeserializers(ImmutableMap.of(Type.class, new TypeDeserializer(TESTING_TYPE_MANAGER)))
                .get();
        JsonCodec<IcebergColumnHandle> codec = new JsonCodecFactory(jsonMapper)
                .jsonCodec(IcebergColumnHandle.class);

        String json = codec.toJson(expected);
        IcebergColumnHandle actual = codec.fromJson(json);

        assertThat(actual).isEqualTo(expected);
        assertThat(actual.getBaseColumnIdentity()).isEqualTo(expected.getBaseColumnIdentity());
        assertThat(actual.getBaseType()).isEqualTo(expected.getBaseType());
        assertThat(actual.getQualifiedName()).isEqualTo(expected.getQualifiedName());
        assertThat(actual.getName()).isEqualTo(expected.getName());
        assertThat(actual.getColumnIdentity()).isEqualTo(expected.getColumnIdentity());
        assertThat(actual.getId()).isEqualTo(expected.getId());
        assertThat(actual.getType()).isEqualTo(expected.getType());
        assertThat(actual.getComment()).isEqualTo(expected.getComment());
    }
}
