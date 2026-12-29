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
import io.trino.parquet.Field;
import io.trino.parquet.GroupField;
import io.trino.parquet.PresenceField;
import io.trino.parquet.PrimitiveField;
import io.trino.parquet.VariantField;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import org.apache.parquet.io.ColumnIO;
import org.apache.parquet.io.GroupColumnIO;
import org.apache.parquet.io.PrimitiveColumnIO;
import org.apache.parquet.schema.GroupType;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.parquet.ParquetTypeUtils.getArrayElementColumn;
import static io.trino.parquet.ParquetTypeUtils.getMapKeyValueColumn;
import static io.trino.parquet.ParquetTypeUtils.lookupColumnById;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.util.Objects.requireNonNull;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;

public final class IcebergParquetColumnIOConverter
{
    private IcebergParquetColumnIOConverter() {}

    public static Optional<Field> constructField(FieldContext context, ColumnIO columnIO)
    {
        return constructField(context, columnIO, ImmutableMap.of());
    }

    static Optional<Field> constructField(FieldContext context, ColumnIO columnIO, Map<Integer, org.apache.parquet.schema.Type> presenceColumns)
    {
        requireNonNull(context, "context is null");
        requireNonNull(presenceColumns, "presenceColumns is null");
        if (columnIO == null) {
            return Optional.empty();
        }
        boolean required = columnIO.getType().getRepetition() != OPTIONAL;
        int repetitionLevel = columnIO.getRepetitionLevel();
        int definitionLevel = columnIO.getDefinitionLevel();
        Type type = context.type();
        if (type instanceof RowType rowType) {
            List<ColumnIdentity> subColumns = context.columnIdentity().getChildren();
            GroupColumnIO groupColumnIO = (GroupColumnIO) columnIO;
            ImmutableList.Builder<Optional<Field>> fieldsBuilder = ImmutableList.builder();
            List<RowType.Field> fields = rowType.getFields();
            boolean structHasParameters = false;
            for (int i = 0; i < fields.size(); i++) {
                RowType.Field rowField = fields.get(i);
                ColumnIdentity fieldIdentity = subColumns.get(i);
                Optional<Field> field = constructField(new FieldContext(rowField.getType(), fieldIdentity), lookupColumnById(groupColumnIO, fieldIdentity.getId()), presenceColumns);
                structHasParameters |= field.isPresent();
                fieldsBuilder.add(field);
            }
            if (!structHasParameters) {
                org.apache.parquet.schema.Type presenceColumn = presenceColumns.get(context.columnIdentity().getId());
                if (presenceColumn == null) {
                    return Optional.empty();
                }
                // All projected children are absent. Read only the definition/repetition levels of a physical leaf.
                return Optional.of(new GroupField(type, repetitionLevel, definitionLevel, required, fieldsBuilder.build(), Optional.of(presenceField(groupColumnIO, presenceColumn))));
            }
            return Optional.of(new GroupField(type, repetitionLevel, definitionLevel, required, fieldsBuilder.build()));
        }
        if (type instanceof MapType mapType) {
            GroupColumnIO groupColumnIO = (GroupColumnIO) columnIO;
            GroupColumnIO keyValueColumnIO = getMapKeyValueColumn(groupColumnIO);
            if (keyValueColumnIO.getChildrenCount() != 2) {
                return Optional.empty();
            }
            List<ColumnIdentity> subColumns = context.columnIdentity().getChildren();
            checkArgument(subColumns.size() == 2, "Not a map: %s", context);
            ColumnIdentity keyIdentity = subColumns.get(0);
            ColumnIdentity valueIdentity = subColumns.get(1);
            // TODO validate column ID
            Optional<Field> keyField = constructField(new FieldContext(mapType.getKeyType(), keyIdentity), keyValueColumnIO.getChild(0), presenceColumns);
            if (keyField.isEmpty()) {
                return Optional.empty();
            }
            // TODO validate column ID
            Optional<Field> valueField = constructField(new FieldContext(mapType.getValueType(), valueIdentity), keyValueColumnIO.getChild(1), presenceColumns);
            return Optional.of(new GroupField(type, repetitionLevel, definitionLevel, required, ImmutableList.of(keyField, valueField)));
        }
        if (type instanceof ArrayType arrayType) {
            GroupColumnIO groupColumnIO = (GroupColumnIO) columnIO;
            if (groupColumnIO.getChildrenCount() != 1) {
                return Optional.empty();
            }
            List<ColumnIdentity> subColumns = context.columnIdentity().getChildren();
            checkArgument(subColumns.size() == 1, "Not an array: %s", context);
            ColumnIdentity elementIdentity = getOnlyElement(subColumns);
            // TODO validate column ID
            Optional<Field> field = constructField(new FieldContext(arrayType.getElementType(), elementIdentity), getArrayElementColumn(arrayType.getElementType(), groupColumnIO.getChild(0)), presenceColumns);
            if (field.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(new GroupField(type, repetitionLevel, definitionLevel, required, ImmutableList.of(field)));
        }
        if (type == VARIANT) {
            GroupColumnIO groupColumnIO = (GroupColumnIO) columnIO;

            // Expect the Iceberg VARIANT Parquet shape:
            // optional group variant (VARIANT) {
            //   required binary metadata;
            //   required binary value;
            // }
            if (groupColumnIO.getChildrenCount() != 2) {
                throw new IllegalArgumentException("Invalid VARIANT column, expected exactly 2 children but found: " + groupColumnIO.getChildrenCount());
            }

            // Both should be primitive binary columns
            PrimitiveColumnIO metadataPrimitive = getRequiredPrimitiveChild(groupColumnIO, "metadata");
            PrimitiveColumnIO valuePrimitive = getRequiredPrimitiveChild(groupColumnIO, "value");

            // metadata and value are required in unshredded form
            Field metadataField = new PrimitiveField(VARBINARY, true, metadataPrimitive.getColumnDescriptor(), metadataPrimitive.getId());
            Field valueField = new PrimitiveField(VARBINARY, true, valuePrimitive.getColumnDescriptor(), valuePrimitive.getId());

            return Optional.of(new VariantField(type, repetitionLevel, definitionLevel, required, valueField, metadataField));
        }
        PrimitiveColumnIO primitiveColumnIO = (PrimitiveColumnIO) columnIO;
        return Optional.of(new PrimitiveField(type, required, primitiveColumnIO.getColumnDescriptor(), primitiveColumnIO.getId()));
    }

    private static PresenceField presenceField(GroupColumnIO group, org.apache.parquet.schema.Type child)
    {
        ColumnIO current = group.getChild(child.getName());
        verify(current != null, "Presence child %s not found in Parquet group %s", child.getName(), group.getType().getName());
        while (child instanceof GroupType childGroup) {
            // selectPresenceLeaf prunes each intermediate group down to a single child.
            child = childGroup.getType(0);
            current = ((GroupColumnIO) current).getChild(child.getName());
            verify(current != null, "Presence child %s not found in Parquet group %s", child.getName(), childGroup.getName());
        }
        PrimitiveColumnIO leaf = (PrimitiveColumnIO) current;
        return new PresenceField(leaf.getId(), leaf.getColumnDescriptor());
    }

    private static PrimitiveColumnIO getRequiredPrimitiveChild(GroupColumnIO groupColumnIO, String childName)
    {
        ColumnIO child = groupColumnIO.getChild(childName);
        if (child == null) {
            throw new IllegalArgumentException("Invalid VARIANT column, missing child '%s' in parent group '%s'"
                    .formatted(childName, groupColumnIO.getType().getName()));
        }
        if (!(child instanceof PrimitiveColumnIO primitiveChild)) {
            throw new IllegalArgumentException("Invalid VARIANT column, child '%s' in parent group '%s' must be primitive but is %s"
                    .formatted(childName, groupColumnIO.getType().getName(), child.getClass().getSimpleName()));
        }
        return primitiveChild;
    }

    public record FieldContext(Type type, ColumnIdentity columnIdentity)
    {
        public FieldContext
        {
            requireNonNull(type, "type is null");
            requireNonNull(columnIdentity, "columnIdentity is null");
        }
    }
}
