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
package io.trino.operator.aggregation;

import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Variable;
import io.airlift.slice.SizeOf;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.spi.Page;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import jakarta.annotation.Nullable;

import java.lang.reflect.Constructor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Verify.verify;
import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantNull;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.newArray;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;

public final class AggregationMaskCompiler
{
    private AggregationMaskCompiler() {}

    public static Constructor<? extends AggregationMaskBuilder> generateAggregationMaskBuilder(int... nonNullArgumentChannels)
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc(AggregationMaskBuilder.class.getSimpleName()))
                .access(PUBLIC, FINAL)
                .addInterface(AggregationMaskBuilder.class);

        FieldDefinition selectedPositionsField = definition.field("selectedPositions", int[].class).access(PRIVATE).build();
        FieldDefinition validitiesField = definition.field("validities", Bitmap[].class).access(PRIVATE, FINAL).build();

        MethodDefinition constructor = definition.constructor().access(PUBLIC);
        constructor.body()
                .invokeSuperConstructor()
                .append(constructor.thisVariable().setField(selectedPositionsField, newArray(int[].class, 0)))
                .append(constructor.thisVariable().setField(validitiesField, newArray(Bitmap[].class, nonNullArgumentChannels.length)))
                .ret();

        Parameter argumentsParameter = arg("arguments", Page.class);
        Parameter maskBlockParameter = arg("optionalMaskBlock", Optional.class);
        MethodDefinition method = definition.method(
                        "buildAggregationMask",
                        AggregationMask.class,
                        argumentsParameter,
                        maskBlockParameter)
                .access(PUBLIC);

        CodeBlock.Builder body = method.body();
        Variable positionCount = body.declare("positionCount", argumentsParameter.invoke("getPositionCount", int.class));

        // if page is empty, return select none
        body.append(IfStatement.builder()
                .condition(positionCount.equal(constantInt(0)))
                .then(block(invokeStatic(AggregationMask.class, "createSelectNone", AggregationMask.class, positionCount).ret()))
                .build());

        Variable maskBlock = body.declare("maskBlock", maskBlockParameter.invoke("orElse", Object.class, constantNull(Object.class)).cast(Block.class));
        Variable hasMaskBlock = body.declare("hasMaskBlock", maskBlock.isNotNull());
        Variable maskBlockMayHaveNull = body.declare(
                "maskBlockMayHaveNull",
                hasMaskBlock.and(maskBlock.invoke("mayHaveNull", boolean.class)));

        // if mask is RLE it will be, either all allowed, or all denied
        Variable rleValue = body.declare(BitArrayBlock.class, "rleValue");
        CodeBlock.Builder rleBody = blockBuilder()
                .append(rleValue.set(maskBlock.cast(RunLengthEncodedBlock.class).invoke("getValue", ValueBlock.class).cast(BitArrayBlock.class)))
                .append(IfStatement.builder()
                        .condition(testMaskBlock(rleValue, maskBlockMayHaveNull, constantInt(0)).not())
                        .then(block(invokeStatic(AggregationMask.class, "createSelectNone", AggregationMask.class, positionCount).ret()))
                        .build())
                .append(maskBlock.set(constantNull(Block.class)))
                .append(hasMaskBlock.set(constantFalse()))
                .append(maskBlockMayHaveNull.set(constantFalse()));
        body.append(IfStatement.builder()
                .condition(maskBlock.instanceOf(RunLengthEncodedBlock.class))
                .then(rleBody.build())
                .build());

        List<Variable> nonNullArgs = new ArrayList<>(nonNullArgumentChannels.length);
        List<Variable> nonNullArgMayHaveNulls = new ArrayList<>(nonNullArgumentChannels.length);
        for (int i = 0; i < nonNullArgumentChannels.length; i++) {
            int channel = nonNullArgumentChannels[i];
            Variable arg = body.declare("arg" + i, argumentsParameter.invoke("getBlock", Block.class, constantInt(channel)));
            body.append(IfStatement.builder()
                    .condition(invokeStatic(AggregationMaskCompiler.class, "isAlwaysNull", boolean.class, arg))
                    .then(block(invokeStatic(AggregationMask.class, "createSelectNone", AggregationMask.class, positionCount).ret()))
                    .build());
            Variable mayHaveNull = body.declare("arg" + i + "MayHaveNull", arg.invoke("mayHaveNull", boolean.class));
            nonNullArgs.add(arg);
            nonNullArgMayHaveNulls.add(mayHaveNull);
        }

        // if there is no mask block, and all non-null arguments do not have nulls, return selectAll
        BytecodeExpression isSelectAll = hasMaskBlock.not();
        for (Variable mayHaveNull : nonNullArgMayHaveNulls) {
            isSelectAll = isSelectAll.and(mayHaveNull.not());
        }
        body.append(IfStatement.builder()
                .condition(isSelectAll)
                .then(block(invokeStatic(AggregationMask.class, "createSelectAll", AggregationMask.class, positionCount).ret()))
                .build());

        // grow the selection array if necessary
        Variable selectedPositions = body.declare("selectedPositions", method.thisVariable().getField(selectedPositionsField));
        body.append(IfStatement.builder()
                .condition(selectedPositions.length().lessThan(positionCount))
                .then(blockBuilder()
                        .append(selectedPositions.set(newArray(int[].class, positionCount)))
                        .append(method.thisVariable().setField(selectedPositionsField, selectedPositions))
                        .build())
                .build());

        // create expression to test if a position is selected
        Variable maskValueBlock = body.declare(BitArrayBlock.class, "maskValueBlock");
        Variable maskValueBlockPosition = body.declare("maskValueBlockPosition", constantInt(0));
        BytecodeExpression isPositionSelected = testMaskBlock(maskValueBlock, maskBlockMayHaveNull, maskValueBlockPosition);

        Variable pagePosition = body.declare("pagePosition", constantInt(0));
        for (int i = 0; i < nonNullArgs.size(); i++) {
            Variable arg = nonNullArgs.get(i);
            Variable mayHaveNull = nonNullArgMayHaveNulls.get(i);
            isPositionSelected = isPositionSelected.and(testPositionIsNotNull(arg, mayHaveNull, pagePosition));
        }

        // add all positions that pass the tests
        // at this point the mask block can only be a DictionaryBlock, BitArrayBlock, or null
        Variable selectedPositionsIndex = body.declare("selectedPositionsIndex", constantInt(0));
        Variable rawIds = body.declare(int[].class, "rawIds");
        Variable rawIdsOffset = body.declare(int.class, "rawIdsOffset");
        CodeBlock dictionaryLoopBody = blockBuilder()
                .append(maskValueBlockPosition.set(rawIds.getElement(rawIdsOffset.add(pagePosition))))
                .append(IfStatement.builder()
                        .condition(isPositionSelected)
                        .then(blockBuilder()
                                .append(selectedPositions.setElement(selectedPositionsIndex, pagePosition))
                                .append(selectedPositionsIndex.increment())
                                .build())
                        .build())
                .build();
        CodeBlock dictionaryBody = blockBuilder()
                .append(maskValueBlock.set(maskBlock.cast(DictionaryBlock.class).invoke("getDictionary", ValueBlock.class).cast(BitArrayBlock.class)))
                .append(rawIds.set(maskBlock.cast(DictionaryBlock.class).invoke("getRawIds", int[].class)))
                .append(rawIdsOffset.set(maskBlock.cast(DictionaryBlock.class).invoke("getRawIdsOffset", int.class)))
                .append(ForLoop.builder()
                        .initialize(pagePosition.set(constantInt(0)))
                        .condition(pagePosition.lessThan(positionCount))
                        .update(pagePosition.increment())
                        .body(dictionaryLoopBody)
                        .build())
                .build();

        CodeBlock scalarLoopBody = blockBuilder()
                .append(maskValueBlockPosition.set(pagePosition))
                .append(IfStatement.builder()
                        .condition(isPositionSelected)
                        .then(blockBuilder()
                                .append(selectedPositions.setElement(selectedPositionsIndex, pagePosition))
                                .append(selectedPositionsIndex.increment())
                                .build())
                        .build())
                .build();
        CodeBlock scalarBody = blockBuilder()
                .append(maskValueBlock.set(maskBlock.cast(BitArrayBlock.class)))
                .append(selectedPositionsIndex.set(invokeStatic(
                        AggregationMaskCompiler.class,
                        "selectPositionsByWord",
                        int.class,
                        selectedPositions,
                        positionCount,
                        maskValueBlock,
                        argumentsParameter,
                        boundConstant(nonNullArgumentChannels.clone(), int[].class),
                        method.thisVariable().getField(validitiesField))))
                .append(IfStatement.builder()
                        .condition(selectedPositionsIndex.greaterThanOrEqual(constantInt(0)))
                        .then(block(invokeStatic(
                                AggregationMask.class,
                                "createSelectedPositions",
                                AggregationMask.class,
                                positionCount,
                                selectedPositions,
                                selectedPositionsIndex).ret()))
                        .build())
                .append(selectedPositionsIndex.set(constantInt(0)))
                .append(ForLoop.builder()
                        .initialize(pagePosition.set(constantInt(0)))
                        .condition(pagePosition.lessThan(positionCount))
                        .update(pagePosition.increment())
                        .body(scalarLoopBody)
                        .build())
                .build();

        body.append(IfStatement.builder()
                .condition(maskBlock.instanceOf(DictionaryBlock.class))
                .then(dictionaryBody)
                .otherwise(scalarBody)
                .build());

        body.ret(invokeStatic(
                AggregationMask.class,
                "createSelectedPositions",
                AggregationMask.class,
                positionCount,
                selectedPositions,
                selectedPositionsIndex));

        MethodDefinition retainedSize = definition.method("getRetainedSizeInBytes", long.class).access(PUBLIC);
        retainedSize.body()
                .ret(invokeStatic(SizeOf.class, "sizeOf", long.class, retainedSize.thisVariable().getField(selectedPositionsField)));

        Class<? extends AggregationMaskBuilder> builderClass = defineHiddenClass(
                definition.build(),
                AggregationMaskBuilder.class);

        try {
            return builderClass.getConstructor();
        }
        catch (NoSuchMethodException e) {
            throw new RuntimeException(e);
        }
    }

    private static BytecodeExpression testPositionIsNotNull(BytecodeExpression block, BytecodeExpression mayHaveNulls, BytecodeExpression position)
    {
        return mayHaveNulls.not().or(block.invoke("isNull", boolean.class, position).not());
    }

    private static BytecodeExpression testMaskBlock(BytecodeExpression block, BytecodeExpression mayHaveNulls, BytecodeExpression position)
    {
        verify(block.type().equals(classDesc(BitArrayBlock.class)));
        return block.isNull().or(
                testPositionIsNotNull(block, mayHaveNulls, position)
                        .and(block.invoke("getBoolean", boolean.class, position)));
    }

    @UsedByGeneratedCode
    public static boolean isAlwaysNull(Block block)
    {
        if (block instanceof RunLengthEncodedBlock rle) {
            return rle.getValue().isNull(0);
        }
        return false;
    }

    @UsedByGeneratedCode
    public static int selectPositionsByWord(int[] selectedPositions, int positionCount, @Nullable BitArrayBlock maskBlock, Page arguments, int[] nonNullArgumentChannels, Bitmap[] validities)
    {
        try {
            return selectPositionsByValidity(selectedPositions, positionCount, maskBlock, arguments, nonNullArgumentChannels, validities);
        }
        finally {
            // clear references to previous inputs' validity bitmaps so the reusable array does not retain them
            Arrays.fill(validities, null);
        }
    }

    private static int selectPositionsByValidity(int[] selectedPositions, int positionCount, @Nullable BitArrayBlock maskBlock, Page arguments, int[] nonNullArgumentChannels, Bitmap[] validities)
    {
        for (int index = 0; index < nonNullArgumentChannels.length; index++) {
            Block block = arguments.getBlock(nonNullArgumentChannels[index]);
            if (!block.mayHaveNull()) {
                continue;
            }
            if (!(block instanceof ValueBlock valueBlock)) {
                return -1;
            }
            validities[index] = valueBlock.getValidityBitmap().orElse(null);
            if (validities[index] == null) {
                return -1;
            }
        }

        int selectedPositionsIndex = 0;
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            int bitsInWord = Math.min(Long.SIZE, positionCount - position);
            long selected = bitsInWord == Long.SIZE ? -1L : (1L << bitsInWord) - 1;
            if (maskBlock != null) {
                selected &= Bitmap.getBits(maskBlock.getRawValues(), maskBlock.getRawValuesOffset(), position, bitsInWord);
                long[] maskValidity = maskBlock.getRawValueIsValid();
                if (maskValidity != null) {
                    selected &= Bitmap.getBits(maskValidity, maskBlock.getRawValuesOffset(), position, bitsInWord);
                }
            }
            for (Bitmap validity : validities) {
                if (validity != null) {
                    selected &= Bitmap.getBits(validity.getRawWords(), validity.getRawBitOffset(), position, bitsInWord);
                }
            }

            while (selected != 0) {
                selectedPositions[selectedPositionsIndex++] = position + Long.numberOfTrailingZeros(selected);
                selected &= selected - 1;
            }
        }
        return selectedPositionsIndex;
    }
}
