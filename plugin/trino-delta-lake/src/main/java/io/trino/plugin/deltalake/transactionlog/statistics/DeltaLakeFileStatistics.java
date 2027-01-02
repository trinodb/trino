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
package io.trino.plugin.deltalake.transactionlog.statistics;

import io.trino.plugin.deltalake.DeltaLakeColumnHandle;
import io.trino.plugin.deltalake.transactionlog.CanonicalColumnName;
import io.trino.spi.block.Block;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogAccess.canonicalizeColumnName;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static java.util.function.UnaryOperator.identity;

public interface DeltaLakeFileStatistics
{
    Optional<Long> getNumRecords();

    Optional<Map<String, Object>> getMinValues();

    Optional<Map<String, Object>> getMaxValues();

    Optional<Map<String, Object>> getNullCount();

    Optional<Boolean> getTightBounds();

    Optional<Long> getNullCount(String columnName);

    default Optional<Long> getNullCount(DeltaLakeColumnHandle columnHandle)
    {
        if (!columnHandle.isBaseColumn()) {
            return Optional.empty();
        }
        return getNullCount(columnHandle.basePhysicalColumnName());
    }

    Optional<Object> getMinColumnValue(DeltaLakeColumnHandle columnHandle);

    Optional<Object> getMaxColumnValue(DeltaLakeColumnHandle columnHandle);

    long getRetainedSizeInBytes();

    static Optional<Object> getNestedValue(Object value, DeltaLakeColumnHandle columnHandle)
    {
        return getNestedValue(value, columnHandle, columnHandle.basePhysicalType());
    }

    static Optional<Object> getNestedValue(Object value, DeltaLakeColumnHandle columnHandle, Type basePhysicalType)
    {
        if (value == null || columnHandle.isBaseColumn()) {
            return Optional.ofNullable(value);
        }

        List<Integer> dereferenceIndices = columnHandle.projectionInfo().orElseThrow().dereferenceIndices();
        List<String> dereferenceNames = columnHandle.projectionInfo().orElseThrow().dereferencePhysicalNames();
        Type currentType = basePhysicalType;

        for (int i = 0; i < dereferenceIndices.size(); i++) {
            int dereferenceIndex = dereferenceIndices.get(i);
            if (value instanceof Map<?, ?> map) {
                value = findMapValue(map, dereferenceNames.get(i));
                if (value == null) {
                    return Optional.empty();
                }
                if (currentType instanceof RowType rowType) {
                    if (dereferenceIndex >= rowType.getFields().size()) {
                        return Optional.empty();
                    }
                    currentType = rowType.getFields().get(dereferenceIndex).getType();
                }
            }
            else if (value instanceof SqlRow row) {
                if (!(currentType instanceof RowType rowType) || dereferenceIndex >= rowType.getFields().size()) {
                    return Optional.empty();
                }
                int rawIndex = row.getRawIndex();
                Block fieldBlock = row.getRawFieldBlock(dereferenceIndex);
                if (fieldBlock.isNull(rawIndex)) {
                    return Optional.empty();
                }
                Type fieldType = rowType.getFields().get(dereferenceIndex).getType();
                value = readNativeValue(fieldType, fieldBlock, rawIndex);
                currentType = fieldType;
            }
            else {
                return Optional.empty();
            }
        }

        return Optional.ofNullable(value);
    }

    private static Object findMapValue(Map<?, ?> map, String fieldName)
    {
        String canonicalFieldName = canonicalizeColumnName(fieldName);
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            if (entry.getKey() instanceof String key && canonicalizeColumnName(key).equals(canonicalFieldName)) {
                return entry.getValue();
            }
        }
        return null;
    }

    static Map<String, CanonicalColumnName> getCanonicalColumnNames(
            Optional<Map<String, Object>> minValues,
            Optional<Map<String, Object>> maxValues,
            Optional<Map<String, Object>> nullCount)
    {
        return Stream.of(minValues, maxValues, nullCount)
                .flatMap(Optional::stream)
                .flatMap(map -> map.keySet().stream())
                .collect(toImmutableMap(
                        identity(),
                        CanonicalColumnName::new,
                        // Ignore duplicate Strings
                        (name1, _) -> name1));
    }
}
