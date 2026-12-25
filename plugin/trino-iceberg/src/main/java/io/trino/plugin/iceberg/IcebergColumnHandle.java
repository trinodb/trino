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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import io.airlift.slice.SizeOf;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;

import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.plugin.iceberg.ColumnIdentity.TypeCategory.PRIMITIVE;
import static io.trino.plugin.iceberg.ColumnIdentity.TypeCategory.STRUCT;
import static io.trino.plugin.iceberg.IcebergMetadataColumn.FILE_MODIFIED_TIME;
import static io.trino.plugin.iceberg.IcebergMetadataColumn.FILE_PATH;
import static io.trino.plugin.iceberg.IcebergMetadataColumn.LAST_UPDATED_SEQUENCE_NUMBER;
import static io.trino.plugin.iceberg.IcebergMetadataColumn.PARTITION;
import static io.trino.plugin.iceberg.IcebergMetadataColumn.ROW_ID;
import static io.trino.plugin.iceberg.IcebergMetadataColumn.isMetadataColumnId;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.joining;
import static org.apache.iceberg.MetadataColumns.IS_DELETED;
import static org.apache.iceberg.MetadataColumns.ROW_POSITION;

public class IcebergColumnHandle
        implements ColumnHandle
{
    private static final int INSTANCE_SIZE = instanceSize(IcebergColumnHandle.class);

    // Iceberg reserved row ids begin at INTEGER.MAX_VALUE and count down. Starting with MIN_VALUE here to avoid conflicts.
    public static final int TRINO_MERGE_ROW_ID = Integer.MIN_VALUE;
    public static final String TRINO_MERGE_ROW_ID_NAME = "$merge_row_id";

    public static final int TRINO_MERGE_PARTITION_SPEC_ID = Integer.MIN_VALUE + 1;
    public static final int TRINO_MERGE_PARTITION_DATA = Integer.MIN_VALUE + 2;

    public static final String DATA_CHANGE_TYPE_NAME = "_change_type";
    public static final int DATA_CHANGE_TYPE_ID = Integer.MIN_VALUE + 3;
    public static final String DATA_CHANGE_VERSION_NAME = "_change_version_id";
    public static final int DATA_CHANGE_VERSION_ID = Integer.MIN_VALUE + 4;
    public static final String DATA_CHANGE_TIMESTAMP_NAME = "_change_timestamp";
    public static final int DATA_CHANGE_TIMESTAMP_ID = Integer.MIN_VALUE + 5;
    public static final String DATA_CHANGE_ORDINAL_NAME = "_change_ordinal";
    public static final int DATA_CHANGE_ORDINAL_ID = Integer.MIN_VALUE + 6;

    public static final int TRINO_MERGE_SOURCE_ROW_ID = Integer.MIN_VALUE + 7;
    public static final int TRINO_MERGE_FILE_RECORD_COUNT = Integer.MIN_VALUE + 8;
    public static final int TRINO_MERGE_FILE_SIZE = Integer.MIN_VALUE + 9;
    public static final int TRINO_MERGE_FILE_FORMAT = Integer.MIN_VALUE + 10;

    // The top-level column. A projected column keeps the row fields on its path and every field below the projected field.
    // Fields below an array or a map on the path are all kept.
    private final ColumnIdentity baseColumnIdentity;
    private final Type baseType;
    // The list of field ids to indicate the projected part of the top-level column represented by baseColumnIdentity
    private final List<Integer> path;
    private final Type type;
    private final boolean nullable;
    private final Optional<String> comment;
    // The fields of a top-level variant column that the query uses. The data source may return variants without the other fields.
    // Empty if the query uses the whole column.
    private final Set<VariantPath> variantPaths;
    // Cache of ColumnIdentity#getId to ensure quick access, even with dereferences
    private final int id;

    /**
     * @deprecated This constructor is intended to be used by JSON deserialization only.
     *         Use {@link #builder(ColumnIdentity)}, {@link #required(ColumnIdentity)} or {@link #optional(ColumnIdentity)} instead.
     */
    @Deprecated
    @JsonCreator
    public IcebergColumnHandle(
            @JsonProperty("baseColumnIdentity") ColumnIdentity baseColumnIdentity,
            @JsonProperty("baseType") Type baseType,
            @JsonProperty("path") List<Integer> path,
            @JsonProperty("type") Type type,
            @JsonProperty("nullable") boolean nullable,
            @JsonProperty("comment") Optional<String> comment,
            @JsonProperty("variantPaths") Set<VariantPath> variantPaths)
    {
        this.baseColumnIdentity = requireNonNull(baseColumnIdentity, "baseColumnIdentity is null");
        this.baseType = requireNonNull(baseType, "baseType is null");
        this.path = ImmutableList.copyOf(requireNonNull(path, "path is null"));
        this.type = requireNonNull(type, "type is null");
        this.nullable = nullable;
        this.comment = requireNonNull(comment, "comment is null");
        this.variantPaths = ImmutableSet.copyOf(requireNonNull(variantPaths, "variantPaths is null"));
        checkArgument(variantPaths.isEmpty() || (path.isEmpty() && type.equals(VARIANT)), "Variant paths require a top-level variant column: %s", type);
        this.id = path.isEmpty() ? baseColumnIdentity.getId() : Iterables.getLast(path);
    }

    @JsonIgnore
    public ColumnIdentity getColumnIdentity()
    {
        ColumnIdentity columnIdentity = baseColumnIdentity;
        for (int fieldId : path) {
            columnIdentity = columnIdentity.getChildByFieldId(fieldId);
        }
        return columnIdentity;
    }

    @JsonProperty
    public Type getType()
    {
        return type;
    }

    /**
     * The identity of the top-level column. A projected column keeps only the row fields on its path and every field below the projected field.
     * Fields below an array or a map on the path are all kept.
     */
    @JsonProperty
    public ColumnIdentity getBaseColumnIdentity()
    {
        return baseColumnIdentity;
    }

    /**
     * The type of the top-level column, with the same fields as {@link #getBaseColumnIdentity()}.
     */
    @JsonProperty
    public Type getBaseType()
    {
        return baseType;
    }

    @JsonProperty
    public boolean isNullable()
    {
        return nullable;
    }

    @JsonProperty
    public Optional<String> getComment()
    {
        return comment;
    }

    @JsonProperty
    public Set<VariantPath> getVariantPaths()
    {
        return variantPaths;
    }

    @JsonIgnore
    public int getId()
    {
        return id;
    }

    @JsonIgnore
    public int getBaseColumnId()
    {
        return baseColumnIdentity.getId();
    }

    /**
     * For nested columns, this is the unqualified name of the last field in the path
     */
    @JsonIgnore
    public String getName()
    {
        return getColumnIdentity().getName();
    }

    @JsonProperty
    public List<Integer> getPath()
    {
        return path;
    }

    /**
     * The dot separated path components used to address this column, including all dereferences and the column name.
     */
    @JsonIgnore
    public String getQualifiedName()
    {
        ImmutableList.Builder<String> pathNames = ImmutableList.builder();
        ColumnIdentity columnIdentity = baseColumnIdentity;
        pathNames.add(columnIdentity.getName());
        for (int fieldId : path) {
            columnIdentity = columnIdentity.getChildByFieldId(fieldId);
            pathNames.add(columnIdentity.getName());
        }
        // Iceberg tables are guaranteed not to have ambiguous column names so joining them like this must uniquely identify a single column.
        return String.join(".", pathNames.build());
    }

    @JsonIgnore
    public boolean isBaseColumn()
    {
        return path.isEmpty();
    }

    @JsonIgnore
    public boolean isRowIdColumn()
    {
        return id == ROW_ID.getId();
    }

    @JsonIgnore
    public boolean isLastUpdatedSequenceNumberColumn()
    {
        return id == LAST_UPDATED_SEQUENCE_NUMBER.getId();
    }

    @JsonIgnore
    public boolean isRowPositionColumn()
    {
        return id == ROW_POSITION.fieldId();
    }

    @JsonIgnore
    public boolean isMergeRowIdColumn()
    {
        return id == TRINO_MERGE_ROW_ID;
    }

    /**
     * Marker column used by the Iceberg DeleteFilter to indicate rows which are deleted by equality deletes.
     */
    @JsonIgnore
    public boolean isIsDeletedColumn()
    {
        return id == IS_DELETED.fieldId();
    }

    @JsonIgnore
    public boolean isMetadataColumn()
    {
        return isMetadataColumnId(baseColumnIdentity.getId());
    }

    @JsonIgnore
    public boolean isPartitionColumn()
    {
        return baseColumnIdentity.getId() == PARTITION.getId() && path.isEmpty();
    }

    /**
     * Whether this is a single partition field projected out of the {@code $partition} column. The column id is the partition field id.
     */
    @JsonIgnore
    public boolean isPartitionField()
    {
        return baseColumnIdentity.getId() == PARTITION.getId() && !path.isEmpty();
    }

    @JsonIgnore
    public boolean isFileModifiedTimeColumn()
    {
        return id == FILE_MODIFIED_TIME.getId();
    }

    public IcebergColumnHandle withVariantPaths(Set<VariantPath> variantPaths)
    {
        return new IcebergColumnHandle(baseColumnIdentity, baseType, path, type, nullable, comment, variantPaths);
    }

    /**
     * Returns the column with all fields of the variant.
     */
    public IcebergColumnHandle withoutVariantPaths()
    {
        if (variantPaths.isEmpty()) {
            return this;
        }
        return withVariantPaths(ImmutableSet.of());
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(baseColumnIdentity, baseType, path, type, nullable, comment, variantPaths);
    }

    @Override
    public boolean equals(Object obj)
    {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        IcebergColumnHandle other = (IcebergColumnHandle) obj;
        return Objects.equals(this.baseColumnIdentity, other.baseColumnIdentity) &&
                Objects.equals(this.baseType, other.baseType) &&
                Objects.equals(this.path, other.path) &&
                Objects.equals(this.type, other.type) &&
                this.nullable == other.nullable &&
                Objects.equals(this.comment, other.comment) &&
                Objects.equals(this.variantPaths, other.variantPaths);
    }

    @Override
    public String toString()
    {
        String column = getId() + ":" + getName() + ":" + type.getDisplayName();
        if (variantPaths.isEmpty()) {
            return column;
        }
        return column + variantPaths.stream()
                .map(VariantPath::toString)
                .sorted()
                .collect(joining(", ", "[", "]"));
    }

    public long getRetainedSizeInBytes()
    {
        // type is not accounted for as the instances are cached (by TypeRegistry) and shared
        return INSTANCE_SIZE
                + baseColumnIdentity.getRetainedSizeInBytes()
                + estimatedSizeOf(path, SizeOf::sizeOf)
                + sizeOf(nullable)
                + sizeOf(comment, SizeOf::estimatedSizeOf)
                + estimatedSizeOf(variantPaths, VariantPath::getRetainedSizeInBytes)
                + sizeOf(id);
    }

    public static IcebergColumnHandle rowIdColumnHandle()
    {
        return IcebergColumnHandle.required(columnIdentity(ROW_ID))
                .columnType(ROW_ID.getType())
                .build();
    }

    public static ColumnMetadata rowIdColumnMetadata()
    {
        return ColumnMetadata.builder()
                .setName(ROW_ID.getColumnName())
                .setType(ROW_ID.getType())
                .setHidden(true)
                .build();
    }

    public static IcebergColumnHandle lastUpdatedSequenceNumberColumnHandle()
    {
        return IcebergColumnHandle.required(columnIdentity(LAST_UPDATED_SEQUENCE_NUMBER))
                .columnType(LAST_UPDATED_SEQUENCE_NUMBER.getType())
                .build();
    }

    public static ColumnMetadata lastUpdatedSequenceNumberColumnMetadata()
    {
        return ColumnMetadata.builder()
                .setName(LAST_UPDATED_SEQUENCE_NUMBER.getColumnName())
                .setType(LAST_UPDATED_SEQUENCE_NUMBER.getType())
                .setHidden(true)
                .build();
    }

    public static IcebergColumnHandle partitionColumnHandle(IcebergPartitionColumn partitionColumn)
    {
        return IcebergColumnHandle.required(partitionColumnIdentity(partitionColumn))
                .columnType(partitionColumn.rowType())
                .build();
    }

    public static ColumnMetadata partitionColumnMetadata(IcebergPartitionColumn partitionColumn)
    {
        return ColumnMetadata.builder()
                .setName(PARTITION.getColumnName())
                .setType(partitionColumn.rowType())
                .setHidden(true)
                .build();
    }

    private static ColumnIdentity partitionColumnIdentity(IcebergPartitionColumn partitionColumn)
    {
        List<RowType.Field> fields = partitionColumn.rowType().getFields();
        ImmutableList.Builder<ColumnIdentity> children = ImmutableList.builderWithExpectedSize(fields.size());
        for (int i = 0; i < fields.size(); i++) {
            // Child ids are partition field ids, which are stable across spec evolution
            children.add(new ColumnIdentity(partitionColumn.fieldIds().get(i), fields.get(i).getName().orElseThrow(), PRIMITIVE, ImmutableList.of()));
        }
        return new ColumnIdentity(PARTITION.getId(), PARTITION.getColumnName(), PARTITION.getTypeCategory(), children.build());
    }

    public static IcebergColumnHandle pathColumnHandle()
    {
        return IcebergColumnHandle.required(columnIdentity(FILE_PATH))
                .columnType(FILE_PATH.getType())
                .build();
    }

    public static ColumnMetadata pathColumnMetadata()
    {
        return ColumnMetadata.builder()
                .setName(FILE_PATH.getColumnName())
                .setType(FILE_PATH.getType())
                .setHidden(true)
                .build();
    }

    public static IcebergColumnHandle fileModifiedTimeColumnHandle()
    {
        return IcebergColumnHandle.required(columnIdentity(FILE_MODIFIED_TIME))
                .columnType(FILE_MODIFIED_TIME.getType())
                .build();
    }

    public static ColumnMetadata fileModifiedTimeColumnMetadata()
    {
        return ColumnMetadata.builder()
                .setName(FILE_MODIFIED_TIME.getColumnName())
                .setType(FILE_MODIFIED_TIME.getType())
                .setTimeZone(Optional.of(UTC_KEY))
                .setHidden(true)
                .build();
    }

    private static ColumnIdentity columnIdentity(IcebergMetadataColumn metadata)
    {
        return new ColumnIdentity(metadata.getId(), metadata.getColumnName(), metadata.getTypeCategory(), ImmutableList.of());
    }

    public boolean isPathColumn()
    {
        return getColumnIdentity().getId() == FILE_PATH.getId();
    }

    /**
     * Merges the base columns of the given columns into one base column per base column id.
     * A merged base column contains the fields of every given column with that base column id.
     * It describes what to read from a data file and is not a column of the table to plan with.
     */
    public static Map<Integer, IcebergColumnHandle> mergeBaseColumns(Collection<IcebergColumnHandle> columns)
    {
        Map<Integer, ImmutableList<IcebergColumnHandle>> columnsByBaseId = columns.stream()
                .collect(groupingBy(IcebergColumnHandle::getBaseColumnId, LinkedHashMap::new, toImmutableList()));
        return columnsByBaseId.entrySet().stream()
                .collect(toImmutableMap(Map.Entry::getKey, entry -> mergeBaseColumn(entry.getValue())));
    }

    private static IcebergColumnHandle mergeBaseColumn(List<IcebergColumnHandle> columns)
    {
        ColumnBranch merged = merge(columns.stream()
                .map(column -> new ColumnBranch(column.baseColumnIdentity, RowType.field(column.baseType), column.path))
                .collect(toImmutableList()));
        Type mergedType = merged.field().getType();
        return optional(merged.identity())
                .columnType(mergedType)
                .build();
    }

    // Keeps the row fields on the path of the branch and every field below the end of the path
    private static ColumnBranch prune(ColumnBranch branch)
    {
        if (branch.isComplete()) {
            return branch;
        }
        return branch.withChildren(ImmutableList.of(prune(branch.child())));
    }

    // Merges branches of the same node. A complete branch is returned as is.
    // Fields keep the order in which the branches first reach them.
    private static ColumnBranch merge(List<ColumnBranch> branches)
    {
        Optional<ColumnBranch> complete = branches.stream()
                .filter(ColumnBranch::isComplete)
                .findFirst();
        if (complete.isPresent()) {
            return complete.get();
        }
        Map<Integer, ImmutableList<ColumnBranch>> childrenByFieldId = branches.stream()
                .map(ColumnBranch::child)
                .collect(groupingBy(child -> child.identity().getId(), LinkedHashMap::new, toImmutableList()));
        return branches.getFirst().withChildren(childrenByFieldId.values().stream()
                .map(IcebergColumnHandle::merge)
                .collect(toImmutableList()));
    }

    public static Builder builder(ColumnIdentity columnIdentity)
    {
        return new Builder(columnIdentity);
    }

    public static Builder optional(ColumnIdentity columnIdentity)
    {
        return new Builder(columnIdentity)
                .nullable(true);
    }

    public static Builder required(ColumnIdentity columnIdentity)
    {
        return new Builder(columnIdentity)
                .nullable(false);
    }

    public static final class Builder
    {
        private ColumnIdentity baseColumnIdentity;
        private Type baseType;
        private List<Integer> path = ImmutableList.of();
        private Type type;
        private boolean nullable = true;
        private Optional<String> comment = Optional.empty();

        public Builder(ColumnIdentity columnIdentity)
        {
            this.baseColumnIdentity = requireNonNull(columnIdentity, "columnIdentity is null");
        }

        public Builder baseColumnIdentity(ColumnIdentity baseColumnIdentity)
        {
            this.baseColumnIdentity = baseColumnIdentity;
            return this;
        }

        public Builder path(List<Integer> path)
        {
            this.path = path;
            return this;
        }

        public Builder path(Integer... path)
        {
            this.path = Arrays.asList(path);
            return this;
        }

        public Builder columnType(Type type)
        {
            this.baseType = type;
            this.type = type;
            return this;
        }

        public Builder fieldType(Type baseType, Type type)
        {
            this.baseType = baseType;
            this.type = type;
            return this;
        }

        public Builder nullable(boolean nullable)
        {
            this.nullable = nullable;
            return this;
        }

        public Builder comment(String comment)
        {
            this.comment = Optional.ofNullable(comment);
            return this;
        }

        public IcebergColumnHandle build()
        {
            if (path.isEmpty()) {
                return new IcebergColumnHandle(baseColumnIdentity, baseType, path, type, nullable, comment, ImmutableSet.of());
            }
            // A projected column keeps only its own branch of the base column
            ColumnBranch branch = prune(new ColumnBranch(baseColumnIdentity, RowType.field(baseType), path));
            return new IcebergColumnHandle(branch.identity(), branch.field().getType(), path, type, nullable, comment, ImmutableSet.of());
        }
    }

    // A node of a base column with the field ids leading from it to the projected field
    private record ColumnBranch(ColumnIdentity identity, RowType.Field field, List<Integer> path)
    {
        // The node is complete when its fields cannot be narrowed down by the path
        public boolean isComplete()
        {
            return path.isEmpty() || identity.getTypeCategory() != STRUCT;
        }

        public ColumnBranch child()
        {
            int fieldId = path.getFirst();
            RowType rowType = (RowType) field.getType();
            return new ColumnBranch(
                    identity.getChildByFieldId(fieldId),
                    rowType.getFields().get(identity.getChildIndexByFieldId(fieldId)),
                    path.subList(1, path.size()));
        }

        public ColumnBranch withChildren(List<ColumnBranch> children)
        {
            List<ColumnIdentity> childIdentities = children.stream()
                    .map(ColumnBranch::identity)
                    .collect(toImmutableList());
            List<RowType.Field> childFields = children.stream()
                    .map(ColumnBranch::field)
                    .collect(toImmutableList());
            return new ColumnBranch(
                    new ColumnIdentity(identity.getId(), identity.getName(), STRUCT, childIdentities),
                    new RowType.Field(field.getName(), RowType.from(childFields)),
                    ImmutableList.of());
        }
    }
}
