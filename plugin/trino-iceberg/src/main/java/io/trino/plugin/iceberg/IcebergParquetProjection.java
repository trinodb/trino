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

import com.google.common.collect.AbstractIterator;
import com.google.common.collect.BiMap;
import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static java.util.Objects.requireNonNull;
import static org.apache.parquet.schema.Type.Repetition.REPEATED;

record IcebergParquetProjection(
        MessageType requestedSchema,
        Map<Integer, Type> presenceColumns)
{
    IcebergParquetProjection
    {
        requireNonNull(requestedSchema, "requestedSchema is null");
        presenceColumns = ImmutableMap.copyOf(requireNonNull(presenceColumns, "presenceColumns is null"));
    }

    static IcebergParquetProjection create(
            String fileSchemaName,
            List<IcebergColumnHandle> regularColumns,
            Map<Integer, Type> fileFields,
            Set<Integer> parentsWithDefaults)
    {
        Map<Integer, Type> presenceColumns = selectPresenceColumns(parentsWithDefaults, fileFields);
        MessageType requestedSchema = getMessageType(fileSchemaName, regularColumns, fileFields, presenceColumns);
        return new IcebergParquetProjection(requestedSchema, presenceColumns);
    }

    private static Map<Integer, Type> selectPresenceColumns(
            Set<Integer> parentsWithDefaults,
            Map<Integer, Type> fileFields)
    {
        if (parentsWithDefaults.isEmpty()) {
            return ImmutableMap.of();
        }
        ImmutableMap.Builder<Integer, Type> presenceColumns = ImmutableMap.builder();
        for (int parentId : parentsWithDefaults) {
            // Pick a candidate for every parent with defaults; IcebergParquetColumnIOConverter attaches it only when all projected children are absent.
            presenceColumns.put(parentId, selectPresenceLeaf(fileFields.get(parentId).asGroupType()));
        }
        return presenceColumns.buildOrThrow();
    }

    private static Type selectPresenceLeaf(GroupType parent)
    {
        Type best = null;
        int bestRank = Integer.MAX_VALUE;
        for (Type child : parent.getFields()) {
            int rank = presenceChildRank(child);
            if (rank < bestRank) {
                best = child;
                bestRank = rank;
                if (rank == 0) {
                    break;
                }
            }
        }
        verify(best != null, "Parquet group %s has no children", parent.getName());
        if (best instanceof GroupType group) {
            return group.withNewFields(selectPresenceLeaf(group));
        }
        return best;
    }

    private static int presenceChildRank(Type type)
    {
        // Prefer direct primitive children, using the physical type as a size heuristic;
        // prefer non-repeated, unannotated groups over the rest.
        if (type instanceof PrimitiveType primitive) {
            return switch (primitive.getPrimitiveTypeName()) {
                case BOOLEAN -> 0;
                case INT32, FLOAT -> 1;
                case INT64, DOUBLE -> 2;
                case FIXED_LEN_BYTE_ARRAY, INT96 -> 3;
                case BINARY -> 4;
            };
        }
        GroupType group = type.asGroupType();
        return group.getRepetition() != REPEATED && group.getLogicalTypeAnnotation() == null ? 5 : 6;
    }

    private static MessageType getMessageType(
            String fileSchemaName,
            List<IcebergColumnHandle> regularColumns,
            Map<Integer, Type> fileFields,
            Map<Integer, Type> presenceColumns)
    {
        return projectSufficientColumns(regularColumns).stream()
                .map(column -> getColumnType(column, fileFields, presenceColumns))
                .flatMap(Optional::stream)
                .map(type -> new MessageType(fileSchemaName, type))
                .reduce(MessageType::union)
                .orElseGet(() -> new MessageType(fileSchemaName, ImmutableList.of()));
    }

    private static Optional<Type> getColumnType(
            IcebergColumnHandle column,
            Map<Integer, Type> fileFields,
            Map<Integer, Type> presenceColumns)
    {
        int baseId = column.getBaseColumnId();
        Type base = fileFields.get(baseId);
        if (base == null || column.isBaseColumn()) {
            return Optional.ofNullable(base);
        }

        List<Integer> ancestors = column.getPath().subList(0, column.getPath().size() - 1);
        Type type = fileFields.get(column.getId());
        if (type == null) {
            int parentId = ancestors.isEmpty() ? baseId : ancestors.getLast();
            type = presenceColumns.get(parentId);
            if (type == null) {
                return Optional.empty();
            }
        }
        for (int id : ancestors.reversed()) {
            Type ancestor = fileFields.get(id);
            if (ancestor == null) {
                return Optional.empty();
            }
            type = ancestor.asGroupType().withNewFields(type);
        }
        return Optional.of(base.asGroupType().withNewFields(type));
    }

    /**
     * Returns the minimal set of columns covering the input projected columns.
     * For example, if the input includes "a.b" and "a.b.c", only "a.b" is returned.
     */
    private static List<IcebergColumnHandle> projectSufficientColumns(List<IcebergColumnHandle> columns)
    {
        requireNonNull(columns, "columns is null");

        if (columns.stream().allMatch(IcebergColumnHandle::isBaseColumn)) {
            return columns;
        }

        ImmutableBiMap.Builder<DereferenceChain, IcebergColumnHandle> dereferenceChainsBuilder = ImmutableBiMap.builder();
        for (IcebergColumnHandle column : columns) {
            dereferenceChainsBuilder.put(new DereferenceChain(column.getBaseColumnId(), column.getPath()), column);
        }
        BiMap<DereferenceChain, IcebergColumnHandle> dereferenceChains = dereferenceChainsBuilder.build();

        List<IcebergColumnHandle> sufficientColumns = new ArrayList<>();
        Set<DereferenceChain> pickedColumns = new HashSet<>();
        for (IcebergColumnHandle columnHandle : columns) {
            DereferenceChain dereferenceChain = requireNonNull(dereferenceChains.inverse().get(columnHandle));
            DereferenceChain chosenColumn = null;
            for (DereferenceChain prefix : dereferenceChain.orderedPrefixes()) {
                if (dereferenceChains.containsKey(prefix)) {
                    chosenColumn = prefix;
                    break;
                }
            }
            checkState(chosenColumn != null, "chosenColumn is null");
            if (pickedColumns.add(chosenColumn)) {
                sufficientColumns.add(dereferenceChains.get(chosenColumn));
            }
        }
        return sufficientColumns;
    }

    private record DereferenceChain(int baseColumnId, List<Integer> path)
    {
        private DereferenceChain
        {
            path = ImmutableList.copyOf(requireNonNull(path, "path is null"));
        }

        public Iterable<DereferenceChain> orderedPrefixes()
        {
            return () -> new AbstractIterator<>()
            {
                private int prefixLength;

                @Override
                public DereferenceChain computeNext()
                {
                    if (prefixLength > path.size()) {
                        return endOfData();
                    }
                    return new DereferenceChain(baseColumnId, path.subList(0, prefixLength++));
                }
            };
        }
    }
}
