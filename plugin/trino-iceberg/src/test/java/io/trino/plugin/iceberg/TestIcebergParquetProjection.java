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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.parquet.Field;
import io.trino.parquet.GroupField;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.PrimitiveField;
import io.trino.parquet.reader.ParquetReader;
import io.trino.plugin.iceberg.IcebergParquetColumnIOConverter.FieldContext;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.parquet.ParquetSchemaUtil;
import org.apache.iceberg.types.Types;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
import static io.trino.plugin.iceberg.IcebergColumnHandle.mergeBaseColumns;
import static io.trino.plugin.iceberg.IcebergUtil.getProjectedColumns;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;

class TestIcebergParquetProjection
{
    private static final ParquetDataSourceId DATA_SOURCE_ID = new ParquetDataSourceId("test");

    @Test
    void testNestedDefaultReusesProjectedParquetSibling()
            throws Exception
    {
        Types.NestedField payload = optional(2, "payload", Types.BinaryType.get());
        Types.NestedField key = optional(3, "k", Types.IntegerType.get());
        Types.NestedField meta = optional(1, "meta", Types.StructType.of(payload, key));
        Schema fileSchema = new Schema(optional(5, "root", Types.StructType.of(meta)));
        MessageType fileParquetSchema = ParquetSchemaUtil.convert(fileSchema, "test");
        GroupType root = fileParquetSchema.getType("root").asGroupType();
        GroupType group = root.getType("meta").asGroupType();
        Map<Integer, org.apache.parquet.schema.Type> fileFields = ImmutableMap.of(1, group, 2, group.getType("payload"), 3, group.getType("k"), 5, root);

        Types.NestedField extra = optional("extra")
                .withId(4)
                .ofType(Types.IntegerType.get())
                .withInitialDefault(Expressions.lit(77))
                .build();
        Types.NestedField updated = optional(1, "meta", Types.StructType.of(payload, key, extra));
        Schema tableSchema = new Schema(optional(5, "root", Types.StructType.of(updated)));
        List<IcebergColumnHandle> columns = getProjectedColumns(tableSchema, TESTING_TYPE_MANAGER, ImmutableSet.of(3, 4));
        Map<Integer, IcebergColumnHandle> bases = mergeBaseColumns(columns);
        IcebergInitialDefaultPlan defaults = IcebergInitialDefaultPlan.create(tableSchema, columns, bases, fileFields.keySet());
        assertThat(defaults.parentsWithDefaults()).contains(1);
        IcebergParquetProjection projection = IcebergParquetProjection.create("test", columns, fileFields, defaults.parentsWithDefaults());

        // Candidate leaf is offered to the converter, but only the projected sibling root.meta.k is actually read.
        MessageColumnIO columnIO = getColumnIO(fileParquetSchema, projection.requestedSchema());
        IcebergColumnHandle baseColumn = bases.get(5);
        GroupField rootField = (GroupField) IcebergParquetColumnIOConverter.constructField(
                        DATA_SOURCE_ID,
                        new FieldContext(baseColumn.getType(), baseColumn.getColumnIdentity()),
                        columnIO.getChild("root"),
                        projection.presenceColumns())
                .orElseThrow();
        GroupField metaField = (GroupField) rootField.getChildren().getFirst().orElseThrow();
        assertThat(metaField.getPresenceField()).isEmpty();
        assertThat(ParquetReader.getPrimitiveFields(List.of(rootField)).stream()
                .map(PrimitiveField::getDescriptor)
                .map(ColumnDescriptor::getPath))
                .containsExactly(new String[] {"root", "meta", "k"});
    }

    @Test
    void testNestedDefaultDoesNotReadUnusedPresenceCandidate()
            throws Exception
    {
        Types.NestedField flag = optional(2, "flag", Types.BooleanType.get());
        Types.NestedField key = optional(3, "k", Types.IntegerType.get());
        Types.NestedField meta = optional(1, "meta", Types.StructType.of(flag, key));
        Schema fileSchema = new Schema(meta);
        MessageType fileParquetSchema = ParquetSchemaUtil.convert(fileSchema, "test");
        GroupType group = fileParquetSchema.getType("meta").asGroupType();
        Map<Integer, org.apache.parquet.schema.Type> fileFields = ImmutableMap.of(
                1, group,
                2, group.getType("flag"),
                3, group.getType("k"));

        Types.NestedField extra = optional("extra")
                .withId(4)
                .ofType(Types.IntegerType.get())
                .withInitialDefault(Expressions.lit(77))
                .build();
        Schema tableSchema = new Schema(optional(1, "meta", Types.StructType.of(flag, key, extra)));
        List<IcebergColumnHandle> columns = getProjectedColumns(tableSchema, TESTING_TYPE_MANAGER, ImmutableSet.of(3, 4));
        Map<Integer, IcebergColumnHandle> bases = mergeBaseColumns(columns);
        IcebergInitialDefaultPlan defaults = IcebergInitialDefaultPlan.create(tableSchema, columns, bases, fileFields.keySet());
        IcebergParquetProjection projection = IcebergParquetProjection.create("test", columns, fileFields, defaults.parentsWithDefaults());

        // flag is the smallest candidate leaf, so it differs from the projected sibling k.
        assertThat(projection.presenceColumns().get(1).getName()).isEqualTo("flag");
        MessageColumnIO columnIO = getColumnIO(fileParquetSchema, projection.requestedSchema());
        IcebergColumnHandle baseColumn = bases.get(1);
        GroupField metaField = (GroupField) IcebergParquetColumnIOConverter.constructField(
                        DATA_SOURCE_ID,
                        new FieldContext(baseColumn.getType(), baseColumn.getColumnIdentity()),
                        columnIO.getChild("meta"),
                        projection.presenceColumns())
                .orElseThrow();
        assertThat(metaField.getPresenceField()).isEmpty();
        assertThat(ParquetReader.getPrimitiveFields(List.of(metaField)).stream()
                .map(PrimitiveField::getDescriptor)
                .map(ColumnDescriptor::getPath))
                .containsExactly(new String[] {"meta", "k"});
    }

    @Test
    void testNestedDefaultReusesProjectedVariantSibling()
            throws Exception
    {
        Types.NestedField payload = optional(2, "payload", Types.BinaryType.get());
        Types.NestedField variant = optional(3, "v", Types.VariantType.get());
        Types.NestedField meta = optional(1, "meta", Types.StructType.of(payload, variant));
        Schema fileSchema = new Schema(meta);
        MessageType fileParquetSchema = ParquetSchemaUtil.convert(fileSchema, "test");
        GroupType group = fileParquetSchema.getType("meta").asGroupType();
        Map<Integer, org.apache.parquet.schema.Type> fileFields = ImmutableMap.of(1, group, 2, group.getType("payload"), 3, group.getType("v"));

        Types.NestedField extra = optional("extra")
                .withId(4)
                .ofType(Types.IntegerType.get())
                .withInitialDefault(Expressions.lit(77))
                .build();
        Schema tableSchema = new Schema(optional(1, "meta", Types.StructType.of(payload, variant, extra)));
        List<IcebergColumnHandle> columns = getProjectedColumns(tableSchema, TESTING_TYPE_MANAGER, ImmutableSet.of(4, 3));
        Map<Integer, IcebergColumnHandle> bases = mergeBaseColumns(columns);
        IcebergInitialDefaultPlan defaults = IcebergInitialDefaultPlan.create(tableSchema, columns, bases, fileFields.keySet());
        IcebergParquetProjection projection = IcebergParquetProjection.create("test", columns, fileFields, defaults.parentsWithDefaults());

        MessageColumnIO columnIO = getColumnIO(fileParquetSchema, projection.requestedSchema());
        IcebergColumnHandle baseColumn = bases.get(1);
        GroupField metaField = (GroupField) IcebergParquetColumnIOConverter.constructField(
                        DATA_SOURCE_ID,
                        new FieldContext(baseColumn.getType(), baseColumn.getColumnIdentity()),
                        columnIO.getChild("meta"),
                        projection.presenceColumns())
                .orElseThrow();
        assertThat(metaField.getPresenceField()).isEmpty();
        assertThat(ParquetReader.getPrimitiveFields(List.of(metaField)).stream()
                .map(PrimitiveField::getDescriptor)
                .map(ColumnDescriptor::getPath))
                .containsExactly(
                        new String[] {"meta", "v", "metadata"},
                        new String[] {"meta", "v", "value"});
    }

    @Test
    void testNestedDefaultPrefersSmallPrimitivePresenceColumn()
    {
        Types.NestedField payload = optional(2, "payload", Types.BinaryType.get());
        Types.NestedField key = optional(3, "k", Types.IntegerType.get());
        Types.NestedField flag = optional(6, "flag", Types.BooleanType.get());
        Types.NestedField meta = optional(1, "meta", Types.StructType.of(payload, key, flag));
        Schema fileSchema = new Schema(optional(5, "root", Types.StructType.of(meta)));
        GroupType root = ParquetSchemaUtil.convert(fileSchema, "test").getType("root").asGroupType();
        GroupType group = root.getType("meta").asGroupType();
        Map<Integer, org.apache.parquet.schema.Type> fileFields = ImmutableMap.of(
                1, group,
                2, group.getType("payload"),
                3, group.getType("k"),
                6, group.getType("flag"),
                5, root);

        Types.NestedField extra = optional("extra")
                .withId(4)
                .ofType(Types.IntegerType.get())
                .withInitialDefault(Expressions.lit(77))
                .build();
        Types.NestedField updated = optional(1, "meta", Types.StructType.of(payload, key, flag, extra));
        Schema tableSchema = new Schema(optional(5, "root", Types.StructType.of(updated)));
        List<IcebergColumnHandle> columns = getProjectedColumns(tableSchema, TESTING_TYPE_MANAGER, ImmutableSet.of(4));
        IcebergInitialDefaultPlan defaults = IcebergInitialDefaultPlan.create(tableSchema, columns, mergeBaseColumns(columns), fileFields.keySet());
        IcebergParquetProjection projection = IcebergParquetProjection.create("test", columns, fileFields, defaults.parentsWithDefaults());

        assertThat(projection.requestedSchema().getPaths()).containsExactly(new String[] {"root", "meta", "flag"});
    }

    @Test
    void testNestedDefaultWithAbsentSiblingSubfield()
    {
        Types.NestedField inner = optional(2, "inner", Types.StructType.of(optional(3, "k", Types.IntegerType.get())));
        Types.NestedField meta = optional(1, "meta", Types.StructType.of(inner));
        Schema fileSchema = new Schema(meta);
        GroupType metaGroup = ParquetSchemaUtil.convert(fileSchema, "test").getType("meta").asGroupType();
        GroupType innerGroup = metaGroup.getType("inner").asGroupType();
        Map<Integer, org.apache.parquet.schema.Type> fileFields = ImmutableMap.of(
                1, metaGroup,
                2, innerGroup,
                3, innerGroup.getType("k"));

        Types.NestedField updatedInner = optional(2, "inner", Types.StructType.of(
                optional(3, "k", Types.IntegerType.get()),
                optional(5, "y", Types.IntegerType.get())));
        Types.NestedField extra = optional("x")
                .withId(4)
                .ofType(Types.IntegerType.get())
                .withInitialDefault(Expressions.lit(77))
                .build();
        Schema tableSchema = new Schema(optional(1, "meta", Types.StructType.of(updatedInner, extra)));
        List<IcebergColumnHandle> columns = getProjectedColumns(tableSchema, TESTING_TYPE_MANAGER, ImmutableSet.of(4, 5));
        IcebergInitialDefaultPlan defaults = IcebergInitialDefaultPlan.create(tableSchema, columns, mergeBaseColumns(columns), fileFields.keySet());
        IcebergParquetProjection projection = IcebergParquetProjection.create("test", columns, fileFields, defaults.parentsWithDefaults());

        // Sibling inner exists in the file, but its only projected subfield y is absent without a default.
        // meta.x must still request a presence column so meta's definition levels can be read.
        assertThat(projection.requestedSchema().getPaths()).containsExactly(new String[] {"meta", "inner", "k"});
    }

    @Test
    void testNestedDefaultWithUnmappedDroppedParquetChild()
            throws Exception
    {
        // Simulate a Parquet file with NameMapping where a dropped child has no Iceberg field ID.
        GroupType metaGroup = org.apache.parquet.schema.Types.optionalGroup()
                .id(1)
                .addField(org.apache.parquet.schema.Types.optional(PrimitiveType.PrimitiveTypeName.INT32).named("old"))
                .named("meta");
        MessageType fileParquetSchema = new MessageType("test", metaGroup);
        Map<Integer, org.apache.parquet.schema.Type> fileFields = ImmutableMap.of(1, metaGroup);

        Types.NestedField extra = optional("x")
                .withId(4)
                .ofType(Types.IntegerType.get())
                .withInitialDefault(Expressions.lit(77))
                .build();
        Schema tableSchema = new Schema(optional(1, "meta", Types.StructType.of(extra)));
        List<IcebergColumnHandle> columns = getProjectedColumns(tableSchema, TESTING_TYPE_MANAGER, ImmutableSet.of(4));
        Map<Integer, IcebergColumnHandle> bases = mergeBaseColumns(columns);
        IcebergInitialDefaultPlan defaults = IcebergInitialDefaultPlan.create(tableSchema, columns, bases, fileFields.keySet());
        IcebergParquetProjection projection = IcebergParquetProjection.create("test", columns, fileFields, defaults.parentsWithDefaults());

        MessageType requested = projection.requestedSchema();
        assertThat(requested.getPaths()).containsExactly(new String[] {"meta", "old"});

        MessageColumnIO columnIO = getColumnIO(fileParquetSchema, requested);
        IcebergColumnHandle baseColumn = bases.get(1);
        Field field = IcebergParquetColumnIOConverter.constructField(
                        DATA_SOURCE_ID,
                        new FieldContext(baseColumn.getType(), baseColumn.getColumnIdentity()),
                        columnIO.getChild("meta"),
                        projection.presenceColumns())
                .orElseThrow();
        GroupField groupField = (GroupField) field;
        assertThat(groupField.getType()).isEqualTo(baseColumn.getType());
        assertThat(groupField.getChildren()).containsExactly(Optional.empty());
        assertThat(groupField.getPresenceField()).isPresent();
        assertThat(groupField.getPresenceField().orElseThrow().descriptor().getPath()).containsExactly("meta", "old");
    }

    @Test
    void testNestedDefaultWithMissingAncestorFieldId()
    {
        // Simulate a file where meta exists, but the intermediate struct details has no matching Iceberg field ID.
        GroupType metaGroup = org.apache.parquet.schema.Types.optionalGroup()
                .id(1)
                .addField(org.apache.parquet.schema.Types.optional(PrimitiveType.PrimitiveTypeName.INT32).id(2).named("k"))
                .named("meta");
        Map<Integer, org.apache.parquet.schema.Type> fileFields = ImmutableMap.of(
                1, metaGroup,
                2, metaGroup.getType("k"));

        Types.NestedField details = optional(3, "details", Types.StructType.of(
                optional(4, "z", Types.IntegerType.get())));
        Schema tableSchema = new Schema(optional(1, "meta", Types.StructType.of(
                optional(2, "k", Types.IntegerType.get()),
                details)));
        List<IcebergColumnHandle> columns = getProjectedColumns(tableSchema, TESTING_TYPE_MANAGER, ImmutableSet.of(4));
        IcebergInitialDefaultPlan defaults = IcebergInitialDefaultPlan.create(tableSchema, columns, mergeBaseColumns(columns), fileFields.keySet());
        IcebergParquetProjection projection = IcebergParquetProjection.create("test", columns, fileFields, defaults.parentsWithDefaults());

        assertThat(projection.requestedSchema().getFields()).isEmpty();
        assertThat(projection.presenceColumns()).isEmpty();
    }
}
