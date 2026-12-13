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

import io.trino.annotation.UsedByGeneratedCode;
import io.trino.metadata.SqlScalarFunction;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.ColumnarScalarFunction;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.Signature;
import io.trino.spi.function.TypeVariableConstraint;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TemplateParameter;
import io.trino.spi.type.Type;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.operator.scalar.ArrayElementBlockProjection.selectElements;
import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.type.TypeTemplates.arrayType;
import static io.trino.spi.type.TypeTemplates.rowType;
import static io.trino.spi.type.TypeTemplates.typeVariable;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.Math.addExact;
import static java.lang.invoke.MethodType.methodType;
import static java.util.Collections.nCopies;

public final class ZipFunction
        extends SqlScalarFunction
{
    public static final int MIN_ARITY = 2;
    public static final int MAX_ARITY = 5;
    public static final ZipFunction[] ZIP_FUNCTIONS;

    private static final MethodHandle METHOD_HANDLE = methodHandle(ZipFunction.class, "zip", List.class, Block[].class);

    static {
        ZIP_FUNCTIONS = new ZipFunction[MAX_ARITY - MIN_ARITY + 1];
        for (int arity = MIN_ARITY; arity <= MAX_ARITY; arity++) {
            ZIP_FUNCTIONS[arity - MIN_ARITY] = new ZipFunction(arity);
        }
    }

    private ZipFunction(int arity)
    {
        this(IntStream.rangeClosed(1, arity).mapToObj(s -> "T" + s).collect(toImmutableList()));
    }

    private ZipFunction(List<String> typeParameters)
    {
        super(FunctionMetadata.scalarBuilder("zip")
                .signature(Signature.builder()
                        .typeVariableConstraints(typeParameters.stream().map(TypeVariableConstraint::typeVariable).collect(toImmutableList()))
                        .returnType(arrayType(rowType(typeParameters.stream()
                                .map(name -> new TemplateParameter.TypeArgument(Optional.empty(), typeVariable(name)))
                                .collect(toImmutableList()))))
                        .argumentTypes(typeParameters.stream()
                                .map(name -> arrayType(typeVariable(name)))
                                .collect(toImmutableList()))
                        .build())
                .description("Merges the given arrays, element-wise, into a single array of rows.")
                .build());
    }

    @Override
    public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        List<Type> types = boundSignature.getArgumentTypes().stream()
                .map(ArrayType.class::cast)
                .map(ArrayType::getElementType)
                .collect(toImmutableList());
        List<Class<?>> javaArgumentTypes = nCopies(types.size(), Block.class);
        MethodHandle methodHandle = METHOD_HANDLE.bindTo(types).asVarargsCollector(Block[].class).asType(methodType(Block.class, javaArgumentTypes));
        return new ChoicesSpecializedSqlScalarFunction(
                boundSignature,
                FAIL_ON_NULL,
                nCopies(types.size(), NEVER_NULL),
                methodHandle);
    }

    @Override
    public Optional<ColumnarScalarFunction> getColumnarScalarFunction(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        Type returnType = boundSignature.getReturnType();
        List<Type> elementTypes = boundSignature.getArgumentTypes().stream()
                .map(ArrayType.class::cast)
                .map(ArrayType::getElementType)
                .collect(toImmutableList());
        return Optional.of((_, arguments, selectedPositions) -> zipColumnar(returnType, elementTypes, selectedPositions, arguments));
    }

    private static Block zipColumnar(Type returnType, List<Type> elementTypes, SelectedPositions selectedPositions, SourcePage arguments)
    {
        int positionCount = selectedPositions.size();
        int arity = elementTypes.size();
        Block[] columns = new Block[arity];
        ColumnarArray[] arrays = new ColumnarArray[arity];
        boolean mayHaveNull = false;
        for (int arg = 0; arg < arity; arg++) {
            Block column = arguments.getBlock(arg);
            if (isNullRun(column)) {
                return RunLengthEncodedBlock.create(returnType, null, positionCount);
            }
            columns[arg] = column;
            arrays[arg] = ColumnarArray.toColumnarArray(column.getUnderlyingValueBlock());
            mayHaveNull |= arrays[arg].mayHaveNull();
        }

        int[] offsets = new int[positionCount + 1];
        long[] valueIsValid = mayHaveNull ? allocateWords(positionCount, false) : null;
        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int maxLength = 0;
            boolean isNull = false;
            for (int arg = 0; arg < arity; arg++) {
                int arrayPosition = columns[arg].getUnderlyingValuePosition(position);
                if (arrays[arg].isNull(arrayPosition)) {
                    isNull = true;
                    break;
                }
                maxLength = Math.max(maxLength, arrays[arg].getLength(arrayPosition));
            }
            if (isNull) {
                offsets[index + 1] = offsets[index];
            }
            else {
                offsets[index + 1] = addExact(offsets[index], maxLength);
                if (valueIsValid != null) {
                    set(valueIsValid, 0, index);
                }
            }
        }

        int totalElements = offsets[positionCount];
        Block[] fieldBlocks = new Block[arity];
        for (int arg = 0; arg < arity; arg++) {
            Block elements = arrays[arg].getElementsBlock();
            int[] ids = new int[totalElements];
            int missingCount = 0;
            boolean identity = totalElements == elements.getPositionCount();
            for (int index = 0; index < positionCount; index++) {
                int outputStart = offsets[index];
                int rowLength = offsets[index + 1] - outputStart;
                if (rowLength == 0) {
                    continue;
                }
                int arrayPosition = columns[arg].getUnderlyingValuePosition(selectedPositions.position(index));
                int sourceStart = arrays[arg].getOffset(arrayPosition);
                int sourceLength = arrays[arg].getLength(arrayPosition);
                for (int element = 0; element < sourceLength; element++) {
                    int sourcePosition = sourceStart + element;
                    if (identity && sourcePosition != outputStart + element) {
                        identity = false;
                    }
                    ids[outputStart + element] = sourcePosition;
                }
                for (int element = sourceLength; element < rowLength; element++) {
                    ids[outputStart + element] = -1;
                    missingCount++;
                    identity = false;
                }
            }
            if (identity) {
                fieldBlocks[arg] = elements;
            }
            else if (missingCount == totalElements) {
                fieldBlocks[arg] = RunLengthEncodedBlock.create(elementTypes.get(arg), null, totalElements);
            }
            else {
                fieldBlocks[arg] = selectElements(elements, ids, missingCount);
            }
        }

        Block rowBlock = RowBlock.fromFieldBlocks(totalElements, fieldBlocks);
        return ArrayBlock.fromElementBlock(positionCount, compactValidBitmap(valueIsValid, positionCount), offsets, rowBlock);
    }

    @UsedByGeneratedCode
    public static Block zip(List<Type> types, Block... arrays)
    {
        int biggestCardinality = 0;
        for (Block array : arrays) {
            biggestCardinality = Math.max(biggestCardinality, array.getPositionCount());
        }
        RowType rowType = RowType.anonymous(types);
        RowBlockBuilder outputBuilder = rowType.createBlockBuilder(null, biggestCardinality);
        for (int outputPosition = 0; outputPosition < biggestCardinality; outputPosition++) {
            buildRow(outputBuilder, outputPosition, arrays);
        }
        return outputBuilder.build();
    }

    private static void buildRow(RowBlockBuilder outputBuilder, int outputPosition, Block[] arrays)
    {
        outputBuilder.buildEntry(fieldBuilders -> {
            for (int fieldIndex = 0; fieldIndex < arrays.length; fieldIndex++) {
                if (arrays[fieldIndex].getPositionCount() <= outputPosition) {
                    fieldBuilders.get(fieldIndex).appendNull();
                }
                else {
                    Block block = arrays[fieldIndex];
                    fieldBuilders.get(fieldIndex).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(outputPosition));
                }
            }
        });
    }
}
