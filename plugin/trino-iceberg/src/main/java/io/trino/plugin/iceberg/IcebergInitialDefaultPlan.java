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
import io.trino.plugin.hive.TransformConnectorPageSource;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types.NestedField;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.plugin.iceberg.ColumnIdentity.TypeCategory.PRIMITIVE;
import static io.trino.plugin.iceberg.IcebergTypes.convertIcebergValueToTrino;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static java.util.Objects.requireNonNull;

// Resolve defaults once per page source, before projecting individual dereferences of the same base column.
record IcebergInitialDefaultPlan(Map<Integer, Function<Block, Block>> transforms, Set<Integer> parentsWithDefaults)
{
    private static final IcebergInitialDefaultPlan EMPTY = new IcebergInitialDefaultPlan(ImmutableMap.of(), ImmutableSet.of());

    IcebergInitialDefaultPlan
    {
        transforms = ImmutableMap.copyOf(transforms);
        parentsWithDefaults = ImmutableSet.copyOf(parentsWithDefaults);
    }

    static Block missingColumn(Schema tableSchema, IcebergColumnHandle column)
    {
        // The Iceberg Java library currently rejects non-null struct defaults, so a missing base masks its descendants.
        if (!column.isBaseColumn()) {
            return column.getType().createNullBlock();
        }
        NestedField field = tableSchema.findField(column.getId());
        if (field == null) {
            return column.getType().createNullBlock();
        }
        return initialDefault(field, column.getType()).orElseGet(column.getType()::createNullBlock);
    }

    private static Optional<Block> initialDefault(NestedField field, Type type)
    {
        if (field.initialDefault() == null) {
            return Optional.empty();
        }
        return Optional.of(writeNativeValue(type, convertIcebergValueToTrino(field.type(), field.initialDefault())));
    }

    static IcebergInitialDefaultPlan create(
            Schema tableSchema,
            List<IcebergColumnHandle> columns,
            Map<Integer, IcebergColumnHandle> bases,
            Set<Integer> fileFieldIds)
    {
        Set<Integer> examinedBaseIds = new HashSet<>();
        Set<Integer> baseIdsWithDefaults = new HashSet<>();
        for (IcebergColumnHandle column : columns) {
            ColumnIdentity base = column.getBaseColumnIdentity();
            int baseId = base.getId();
            if (column.isMetadataColumn()
                    || base.getTypeCategory() == PRIMITIVE
                    || !fileFieldIds.contains(baseId)) {
                continue;
            }
            if (fileFieldIds.contains(column.getId()) && column.getColumnIdentity().getTypeCategory() == PRIMITIVE) {
                continue;
            }
            // Mark the base as examined only after skipping existing primitive fields, so a missing sibling can still trigger default planning.
            if (!examinedBaseIds.add(baseId)) {
                continue;
            }
            NestedField baseField = tableSchema.findField(baseId);
            if (baseField != null && hasNestedInitialDefault(baseField.type())) {
                baseIdsWithDefaults.add(baseId);
            }
        }
        if (baseIdsWithDefaults.isEmpty()) {
            return EMPTY;
        }

        Set<Integer> projectedIds = columns.stream()
                .filter(column -> baseIdsWithDefaults.contains(column.getBaseColumnId()))
                .map(IcebergColumnHandle::getId)
                .collect(toImmutableSet());
        Schema projection = TypeUtil.select(tableSchema, projectedIds);
        Planner planner = new Planner(fileFieldIds);
        ImmutableMap.Builder<Integer, Function<Block, Block>> transforms = ImmutableMap.builder();
        for (NestedField field : projection.columns()) {
            IcebergColumnHandle baseColumn = bases.get(field.fieldId());
            planner.plan(field, baseColumn.getType(), baseColumn.getColumnIdentity())
                    .ifPresent(transform -> transforms.put(field.fieldId(), transform::apply));
        }
        return new IcebergInitialDefaultPlan(transforms.buildOrThrow(), planner.parentsWithDefaults());
    }

    private static boolean hasNestedInitialDefault(org.apache.iceberg.types.Type type)
    {
        return switch (type.typeId()) {
            case STRUCT -> {
                for (NestedField field : type.asStructType().fields()) {
                    if (field.initialDefault() != null || (field.type().isNestedType() && hasNestedInitialDefault(field.type()))) {
                        yield true;
                    }
                }
                yield false;
            }
            case LIST -> {
                org.apache.iceberg.types.Type elementType = type.asListType().elementType();
                yield elementType.isNestedType() && hasNestedInitialDefault(elementType);
            }
            case MAP -> {
                org.apache.iceberg.types.Types.MapType mapType = type.asMapType();
                yield (mapType.keyType().isNestedType() && hasNestedInitialDefault(mapType.keyType()))
                        || (mapType.valueType().isNestedType() && hasNestedInitialDefault(mapType.valueType()));
            }
            default -> false;
        };
    }

    ConnectorPageSource apply(ConnectorPageSource source, Map<Integer, Integer> baseColumnIdToOrdinal, boolean appendRowNumberColumn)
    {
        if (transforms.isEmpty()) {
            return source;
        }
        // Only physical reader channels need transforms. Partition constants have no input ordinal.
        int[] fieldIds = new int[baseColumnIdToOrdinal.size()];
        baseColumnIdToOrdinal.forEach((id, ordinal) -> fieldIds[ordinal] = id);
        TransformConnectorPageSource.Builder builder = TransformConnectorPageSource.builder();
        for (int ordinal = 0; ordinal < fieldIds.length; ordinal++) {
            builder.column(ordinal, Optional.ofNullable(transforms.get(fieldIds[ordinal])));
        }
        if (appendRowNumberColumn) {
            builder.column(fieldIds.length);
        }
        return builder.build(source);
    }

    private static final class Planner
    {
        private final Set<Integer> fileFieldIds;
        private final Set<Integer> parents = new HashSet<>();

        public Planner(Set<Integer> fileFieldIds)
        {
            this.fileFieldIds = requireNonNull(fileFieldIds, "fileFieldIds is null");
        }

        public Set<Integer> parentsWithDefaults()
        {
            return ImmutableSet.copyOf(parents);
        }

        public Optional<BlockTransform> plan(NestedField field, Type type, ColumnIdentity column)
        {
            if (type instanceof RowType rowType) {
                return planRow(field, rowType, column);
            }
            if (type instanceof ArrayType arrayType) {
                NestedField element = field.type().asListType().fields().getFirst();
                if (!fileFieldIds.contains(element.fieldId())) {
                    return Optional.empty();
                }
                return plan(element, arrayType.getElementType(), column.getChildren().getFirst())
                        .map(transform -> block -> {
                            ArrayBlock array = (ArrayBlock) block;
                            return array.createProjection(transform.apply(array.getElementsBlock()));
                        });
            }
            if (type instanceof MapType mapType) {
                List<NestedField> fields = field.type().asMapType().fields();
                NestedField key = fields.getFirst();
                NestedField value = fields.getLast();
                Optional<BlockTransform> keys = fileFieldIds.contains(key.fieldId())
                        ? plan(key, mapType.getKeyType(), column.getChildren().getFirst())
                        : Optional.empty();
                Optional<BlockTransform> values = fileFieldIds.contains(value.fieldId())
                        ? plan(value, mapType.getValueType(), column.getChildren().getLast())
                        : Optional.empty();
                if (keys.isPresent() || values.isPresent()) {
                    return Optional.of(mapTransform(mapType, keys, values));
                }
            }
            return Optional.empty();
        }

        private Optional<BlockTransform> planRow(NestedField field, RowType type, ColumnIdentity column)
        {
            ImmutableMap.Builder<Integer, Function<RowBlock, Block>> replacements = ImmutableMap.builder();
            for (NestedField child : field.type().asStructType().fields()) {
                // Match by field id because the merged reader row can order fields differently from the projected schema.
                int index = column.getChildIndexByFieldId(child.fieldId());
                Type childType = type.getFields().get(index).getType();
                if (!fileFieldIds.contains(child.fieldId())) {
                    // Use the first absent field's own default and skip its descendants.
                    initialDefault(child, childType).ifPresent(value -> {
                        parents.add(field.fieldId());
                        replacements.put(index, defaultValue(value));
                    });
                }
                else if (child.type().isNestedType()) {
                    plan(child, childType, column.getChildByFieldId(child.fieldId()))
                            .ifPresent(transform -> replacements.put(index, row -> transform.apply(row.getFieldBlock(index))));
                }
            }
            Map<Integer, Function<RowBlock, Block>> fields = replacements.buildOrThrow();
            if (fields.isEmpty()) {
                return Optional.empty();
            }
            int fieldCount = type.getFields().size();
            return Optional.of(block -> {
                RowBlock row = (RowBlock) block;
                Block[] result = new Block[fieldCount];
                for (int index = 0; index < fieldCount; index++) {
                    Function<RowBlock, Block> replacement = fields.get(index);
                    result[index] = replacement == null ? row.getFieldBlock(index) : replacement.apply(row);
                }
                return row.createProjection(result);
            });
        }
    }

    private static BlockTransform mapTransform(MapType type, Optional<BlockTransform> keys, Optional<BlockTransform> values)
    {
        return block -> {
            MapBlock map = (MapBlock) block;
            Block keyBlock = map.getRawKeyBlock();
            Block valueBlock = map.getRawValueBlock();
            // The raw element blocks and offsets include any prefix before the visible region.
            return MapBlock.fromKeyValueBlock(
                    Optional.ofNullable(map.getRawValueIsValid()),
                    map.getRawOffsets(),
                    map.getOffsetBase() + map.getPositionCount(),
                    keys.map(transform -> transform.apply(keyBlock)).orElse(keyBlock),
                    values.map(transform -> transform.apply(valueBlock)).orElse(valueBlock),
                    type).getRegion(map.getOffsetBase(), map.getPositionCount());
        };
    }

    @FunctionalInterface
    private interface BlockTransform
    {
        ValueBlock transform(ValueBlock block);

        default Block apply(Block block)
        {
            return switch (block) {
                case DictionaryBlock dictionary -> dictionary.createProjection(transform(dictionary.getDictionary()));
                case RunLengthEncodedBlock repeated -> RunLengthEncodedBlock.create(transform(repeated.getValue()), repeated.getPositionCount());
                case ValueBlock values -> transform(values);
            };
        }
    }

    private static Function<RowBlock, Block> defaultValue(Block value)
    {
        Block dictionary = value.copyWithAppendedNull();
        return parent -> {
            int positions = parent.getPositionCount();
            if (!parent.mayHaveNull()) {
                return RunLengthEncodedBlock.create(value, positions);
            }
            // Trino requires the field of a null row to be null, including when read via dereference.
            int[] ids = new int[positions];
            for (int position = 0; position < positions; position++) {
                ids[position] = parent.isNull(position) ? 1 : 0;
            }
            return DictionaryBlock.create(positions, dictionary, ids);
        };
    }
}
