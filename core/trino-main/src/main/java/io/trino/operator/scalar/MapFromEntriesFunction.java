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
package io.trino.operator.scalar;

import com.google.common.collect.ImmutableList;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BufferedMapValueBuilder;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.DuplicateMapKeyException;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.ColumnarScalar;
import io.trino.spi.function.Convention;
import io.trino.spi.function.Description;
import io.trino.spi.function.OperatorDependency;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.type.BlockTypeOperators.BlockPositionHashCode;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;

import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.findDuplicateKey;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.function.OperatorType.IDENTICAL;
import static java.lang.Math.addExact;

@ScalarFunction("map_from_entries")
@Description("Construct a map from an array of entries")
public final class MapFromEntriesFunction
{
    private final BufferedMapValueBuilder mapValueBuilder;

    @ColumnarScalar
    @TypeParameter("K")
    @TypeParameter("V")
    @SqlType("map(K,V)")
    public static Block mapFromEntriesColumnar(
            @OperatorDependency(
                    operator = IDENTICAL,
                    argumentTypes = {"K", "K"},
                    convention = @Convention(arguments = {BLOCK_POSITION, BLOCK_POSITION}, result = FAIL_ON_NULL))
            BlockPositionIsIdentical keysIdenticalOperator,
            @OperatorDependency(
                    operator = HASH_CODE,
                    argumentTypes = "K",
                    convention = @Convention(arguments = BLOCK_POSITION_NOT_NULL, result = FAIL_ON_NULL))
            BlockPositionHashCode keyHashCode,
            @TypeParameter("map(K,V)") MapType mapType,
            ConnectorSession session,
            SelectedPositions selectedPositions,
            @SqlType("array(row(K,V))") Block entriesColumn)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(entriesColumn)) {
            return RunLengthEncodedBlock.create(mapType, null, positionCount);
        }

        ColumnarArray arrays = ColumnarArray.toColumnarArray(entriesColumn.getUnderlyingValueBlock());
        Block elements = arrays.getElementsBlock();
        RowBlock entryRows = (RowBlock) elements.getUnderlyingValueBlock();
        Block keysBlock = entryRows.getFieldBlock(0);
        Block valuesBlock = entryRows.getFieldBlock(1);

        int[] offsets = new int[positionCount + 1];
        long[] valueIsValid = arrays.mayHaveNull() ? allocateWords(positionCount, false) : null;
        for (int index = 0; index < positionCount; index++) {
            int arrayPosition = entriesColumn.getUnderlyingValuePosition(selectedPositions.position(index));
            if (arrays.isNull(arrayPosition)) {
                offsets[index + 1] = offsets[index];
                continue;
            }
            offsets[index + 1] = addExact(offsets[index], arrays.getLength(arrayPosition));
            if (valueIsValid != null) {
                set(valueIsValid, 0, index);
            }
        }

        int totalEntries = offsets[positionCount];
        int[] ids = new int[totalEntries];
        boolean identityIds = elements == entryRows && totalEntries == keysBlock.getPositionCount();
        int nextId = 0;
        for (int index = 0; index < positionCount; index++) {
            int arrayPosition = entriesColumn.getUnderlyingValuePosition(selectedPositions.position(index));
            if (arrays.isNull(arrayPosition)) {
                continue;
            }
            int start = arrays.getOffset(arrayPosition);
            int length = arrays.getLength(arrayPosition);
            int rowStart = nextId;
            for (int element = 0; element < length; element++) {
                int rowPosition = elements.getUnderlyingValuePosition(start + element);
                if (entryRows.isNull(rowPosition)) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "map entry cannot be null");
                }
                if (keysBlock.isNull(rowPosition)) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "map key cannot be null");
                }
                if (identityIds && rowPosition != nextId) {
                    identityIds = false;
                }
                ids[nextId++] = rowPosition;
            }
            int duplicatePosition = findDuplicateKey(keysBlock, ids, rowStart, length, keysIdenticalOperator, keyHashCode);
            if (duplicatePosition >= 0) {
                throw new DuplicateMapKeyException(keysBlock, duplicatePosition).withDetailedMessage(mapType.getKeyType(), session);
            }
        }

        Block outputKeys = identityIds ? keysBlock : DictionaryBlock.create(ids.length, keysBlock, ids);
        Block outputValues = identityIds ? valuesBlock : DictionaryBlock.create(ids.length, valuesBlock, ids);
        return MapBlock.fromKeyValueBlock(compactValidBitmap(valueIsValid, positionCount), offsets, outputKeys, outputValues, mapType);
    }

    @TypeParameter("K")
    @TypeParameter("V")
    public MapFromEntriesFunction(@TypeParameter("map(K,V)") Type mapType)
    {
        mapValueBuilder = BufferedMapValueBuilder.createBufferedDistinctStrict((MapType) mapType);
    }

    @TypeParameter("K")
    @TypeParameter("V")
    @SqlType("map(K,V)")
    @SqlNullable
    public SqlMap mapFromEntries(
            @OperatorDependency(
                    operator = IDENTICAL,
                    argumentTypes = {"K", "K"},
                    convention = @Convention(arguments = {BLOCK_POSITION, BLOCK_POSITION}, result = FAIL_ON_NULL))
            BlockPositionIsIdentical keysIdenticalOperator,
            @OperatorDependency(
                    operator = HASH_CODE,
                    argumentTypes = "K",
                    convention = @Convention(arguments = BLOCK_POSITION_NOT_NULL, result = FAIL_ON_NULL))
            BlockPositionHashCode keyHashCode,
            @TypeParameter("map(K,V)") MapType mapType,
            ConnectorSession session,
            @SqlType("array(row(K,V))") Block mapEntries)
    {
        Type keyType = mapType.getKeyType();
        Type valueType = mapType.getValueType();
        RowType mapEntryType = RowType.anonymous(ImmutableList.of(keyType, valueType));

        int entryCount = mapEntries.getPositionCount();

        try {
            return mapValueBuilder.build(entryCount, (keyBuilder, valueBuilder) -> {
                for (int i = 0; i < entryCount; i++) {
                    if (mapEntries.isNull(i)) {
                        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "map entry cannot be null");
                    }
                    SqlRow entry = mapEntryType.getObject(mapEntries, i);
                    int rawIndex = entry.getRawIndex();

                    Block keyBlock = entry.getRawFieldBlock(0);
                    if (keyBlock.isNull(rawIndex)) {
                        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "map key cannot be null");
                    }
                    keyBuilder.append(keyBlock.getUnderlyingValueBlock(), keyBlock.getUnderlyingValuePosition(rawIndex));

                    Block rawValueBlock = entry.getRawFieldBlock(1);
                    valueBuilder.append(rawValueBlock.getUnderlyingValueBlock(), rawValueBlock.getUnderlyingValuePosition(rawIndex));
                }
            });
        }
        catch (DuplicateMapKeyException e) {
            throw e.withDetailedMessage(mapType.getKeyType(), session);
        }
    }
}
