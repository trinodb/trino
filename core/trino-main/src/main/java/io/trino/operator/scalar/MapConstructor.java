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
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.metadata.SqlScalarFunction;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BufferedMapValueBuilder;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.DuplicateMapKeyException;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.SqlMap;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.ColumnarScalarFunction;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionDependencyDeclaration;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.Signature;
import io.trino.spi.type.MapType;
import io.trino.type.BlockTypeOperators.BlockPositionHashCode;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;

import java.lang.invoke.MethodHandle;
import java.util.Optional;

import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.findDuplicateKey;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.MapHashTables.HashBuildMode.STRICT_NOT_DISTINCT_FROM;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.function.OperatorType.IDENTICAL;
import static io.trino.spi.function.OperatorType.INDETERMINATE;
import static io.trino.spi.type.TypeTemplates.arrayType;
import static io.trino.spi.type.TypeTemplates.mapType;
import static io.trino.spi.type.TypeTemplates.typeVariable;
import static io.trino.util.Failures.checkCondition;
import static io.trino.util.Failures.internalError;
import static io.trino.util.Reflection.constructorMethodHandle;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.Math.addExact;

public final class MapConstructor
        extends SqlScalarFunction
{
    public static final MapConstructor MAP_CONSTRUCTOR = new MapConstructor();

    private static final MethodHandle METHOD_HANDLE = methodHandle(
            MapConstructor.class,
            "createMap",
            MapType.class,
            MethodHandle.class,
            State.class,
            ConnectorSession.class,
            Block.class,
            Block.class);

    private static final String DESCRIPTION = "Constructs a map from the given key/value arrays";

    public MapConstructor()
    {
        super(FunctionMetadata.scalarBuilder("map")
                .signature(Signature.builder()
                        .comparableTypeParameter("K")
                        .typeVariable("V")
                        .returnType(mapType(typeVariable("K"), typeVariable("V")))
                        .argumentType(arrayType(typeVariable("K")))
                        .argumentType(arrayType(typeVariable("V")))
                        .build())
                .description(DESCRIPTION)
                .build());
    }

    @Override
    public FunctionDependencyDeclaration getFunctionDependencies()
    {
        return FunctionDependencyDeclaration.builder()
                .addOperatorSignature(HASH_CODE, ImmutableList.of(typeVariable("K")))
                .addOperatorSignature(EQUAL, ImmutableList.of(typeVariable("K"), typeVariable("K")))
                .addOperatorSignature(IDENTICAL, ImmutableList.of(typeVariable("K"), typeVariable("K")))
                .addOperatorSignature(INDETERMINATE, ImmutableList.of(typeVariable("K")))
                .build();
    }

    @Override
    public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        MapType mapType = (MapType) boundSignature.getReturnType();
        MethodHandle keyIndeterminate = functionDependencies.getOperatorImplementation(
                INDETERMINATE,
                ImmutableList.of(mapType.getKeyType()),
                simpleConvention(FAIL_ON_NULL, BLOCK_POSITION)).getMethodHandle();
        MethodHandle instanceFactory = constructorMethodHandle(State.class, MapType.class).bindTo(mapType);

        MethodHandle methodHandle = METHOD_HANDLE.bindTo(mapType).bindTo(keyIndeterminate);
        return new ChoicesSpecializedSqlScalarFunction(
                boundSignature,
                FAIL_ON_NULL,
                ImmutableList.of(NEVER_NULL, NEVER_NULL),
                methodHandle,
                Optional.of(instanceFactory));
    }

    @Override
    public Optional<ColumnarScalarFunction> getColumnarScalarFunction(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        MapType mapType = (MapType) boundSignature.getReturnType();
        MethodHandle keyIndeterminate = functionDependencies.getOperatorImplementation(
                INDETERMINATE,
                ImmutableList.of(mapType.getKeyType()),
                simpleConvention(FAIL_ON_NULL, BLOCK_POSITION)).getMethodHandle();
        MethodHandle identicalHandle = functionDependencies.getOperatorImplementation(
                IDENTICAL,
                ImmutableList.of(mapType.getKeyType(), mapType.getKeyType()),
                simpleConvention(FAIL_ON_NULL, BLOCK_POSITION, BLOCK_POSITION)).getMethodHandle();
        MethodHandle hashCodeHandle = functionDependencies.getOperatorImplementation(
                HASH_CODE,
                ImmutableList.of(mapType.getKeyType()),
                simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL)).getMethodHandle();
        BlockPositionIsIdentical keysIdentical = (leftBlock, leftPosition, rightBlock, rightPosition) -> {
            try {
                return (boolean) identicalHandle.invokeExact(leftBlock, leftPosition, rightBlock, rightPosition);
            }
            catch (Throwable t) {
                throw internalError(t);
            }
        };
        BlockPositionHashCode keyHashCode = (block, position) -> {
            try {
                return (long) hashCodeHandle.invokeExact(block, position);
            }
            catch (Throwable t) {
                throw internalError(t);
            }
        };
        return Optional.of((session, arguments, selectedPositions) ->
                createMapColumnar(mapType, keyIndeterminate, keysIdentical, keyHashCode, session, selectedPositions, arguments.getBlock(0), arguments.getBlock(1)));
    }

    private static Block createMapColumnar(
            MapType mapType,
            MethodHandle keyIndeterminate,
            BlockPositionIsIdentical keysIdentical,
            BlockPositionHashCode keyHashCode,
            ConnectorSession session,
            SelectedPositions selectedPositions,
            Block keysColumn,
            Block valuesColumn)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(keysColumn) || isNullRun(valuesColumn)) {
            return RunLengthEncodedBlock.create(mapType, null, positionCount);
        }

        ColumnarArray keyArrays = ColumnarArray.toColumnarArray(keysColumn.getUnderlyingValueBlock());
        ColumnarArray valueArrays = ColumnarArray.toColumnarArray(valuesColumn.getUnderlyingValueBlock());
        Block keyElements = keyArrays.getElementsBlock();
        Block valueElements = valueArrays.getElementsBlock();

        int[] offsets = new int[positionCount + 1];
        long[] valueIsValid = keyArrays.mayHaveNull() || valueArrays.mayHaveNull() ? allocateWords(positionCount, false) : null;
        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int keyArrayPosition = keysColumn.getUnderlyingValuePosition(position);
            int valueArrayPosition = valuesColumn.getUnderlyingValuePosition(position);
            if (keyArrays.isNull(keyArrayPosition) || valueArrays.isNull(valueArrayPosition)) {
                offsets[index + 1] = offsets[index];
                continue;
            }
            offsets[index + 1] = addExact(offsets[index], keyArrays.getLength(keyArrayPosition));
            if (valueIsValid != null) {
                set(valueIsValid, 0, index);
            }
        }

        int totalEntries = offsets[positionCount];
        int[] keyIds = new int[totalEntries];
        int[] valueIds = new int[totalEntries];
        boolean identityKeys = totalEntries == keyElements.getPositionCount();
        boolean identityValues = totalEntries == valueElements.getPositionCount();
        int nextId = 0;
        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int keyArrayPosition = keysColumn.getUnderlyingValuePosition(position);
            int valueArrayPosition = valuesColumn.getUnderlyingValuePosition(position);
            if (keyArrays.isNull(keyArrayPosition) || valueArrays.isNull(valueArrayPosition)) {
                continue;
            }
            int length = keyArrays.getLength(keyArrayPosition);
            int valueLength = valueArrays.getLength(valueArrayPosition);
            checkCondition(length == valueLength, INVALID_FUNCTION_ARGUMENT, "Key and value arrays must be the same length");
            int keyStart = keyArrays.getOffset(keyArrayPosition);
            int valueStart = valueArrays.getOffset(valueArrayPosition);
            for (int element = 0; element < length; element++) {
                int keyPosition = keyStart + element;
                int valuePosition = valueStart + element;
                if (keyElements.isNull(keyPosition)) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "map key cannot be null");
                }
                try {
                    if ((boolean) keyIndeterminate.invokeExact(keyElements, keyPosition)) {
                        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "map key cannot be indeterminate: " + mapType.getKeyType().getObjectValue(keyElements, keyPosition));
                    }
                }
                catch (Throwable t) {
                    throw internalError(t);
                }
                if (identityKeys && keyPosition != nextId) {
                    identityKeys = false;
                }
                if (identityValues && valuePosition != nextId) {
                    identityValues = false;
                }
                keyIds[nextId] = keyPosition;
                valueIds[nextId] = valuePosition;
                nextId++;
            }
            int duplicatePosition = findDuplicateKey(keyElements, keyStart, length, keysIdentical, keyHashCode);
            if (duplicatePosition >= 0) {
                throw new DuplicateMapKeyException(keyElements, duplicatePosition).withDetailedMessage(mapType.getKeyType(), session);
            }
        }

        Block outputKeys = identityKeys ? keyElements : DictionaryBlock.create(keyIds.length, keyElements, keyIds);
        Block outputValues = identityValues ? valueElements : DictionaryBlock.create(valueIds.length, valueElements, valueIds);
        return MapBlock.fromKeyValueBlock(compactValidBitmap(valueIsValid, positionCount), offsets, outputKeys, outputValues, mapType);
    }

    @UsedByGeneratedCode
    public static SqlMap createMap(
            MapType mapType,
            MethodHandle keyIndeterminate,
            State state,
            ConnectorSession session,
            Block keyBlock,
            Block valueBlock)
    {
        checkCondition(keyBlock.getPositionCount() == valueBlock.getPositionCount(), INVALID_FUNCTION_ARGUMENT, "Key and value arrays must be the same length");
        for (int i = 0; i < keyBlock.getPositionCount(); i++) {
            if (keyBlock.isNull(i)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "map key cannot be null");
            }
            try {
                if ((boolean) keyIndeterminate.invoke(keyBlock, i)) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "map key cannot be indeterminate: " + mapType.getKeyType().getObjectValue(keyBlock, i));
                }
            }
            catch (Throwable t) {
                throw internalError(t);
            }
        }

        try {
            return new SqlMap(mapType, STRICT_NOT_DISTINCT_FROM, keyBlock, valueBlock);
        }
        catch (DuplicateMapKeyException e) {
            throw e.withDetailedMessage(mapType.getKeyType(), session);
        }
    }

    public static final class State
    {
        private final BufferedMapValueBuilder mapValueBuilder;

        public State(MapType mapType)
        {
            mapValueBuilder = BufferedMapValueBuilder.createBufferedStrict(mapType);
        }

        public BufferedMapValueBuilder getMapValueBuilder()
        {
            return mapValueBuilder;
        }
    }
}
