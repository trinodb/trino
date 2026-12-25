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
package io.trino.type;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.operator.AppendOnlyVariableWidthData;
import io.trino.operator.FlatHashStrategy;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.type.TypeOperatorDeclaration;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Variant;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.operator.FlatHashStrategyCompiler.compileFlatHashStrategy;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestVariantType
        extends AbstractTestType
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();

    TestVariantType()
    {
        super(VARIANT, Variant.class, createTestBlock());
    }

    public static ValueBlock createTestBlock()
    {
        BlockBuilder blockBuilder = VARIANT.createBlockBuilder(null, 15);
        VARIANT.writeObject(blockBuilder, Variant.NULL_VALUE);
        VARIANT.writeObject(blockBuilder, Variant.NULL_VALUE);
        VARIANT.writeObject(blockBuilder, Variant.ofBoolean(false));
        VARIANT.writeObject(blockBuilder, Variant.ofBoolean(false));
        VARIANT.writeObject(blockBuilder, Variant.ofBoolean(true));
        VARIANT.writeObject(blockBuilder, Variant.ofBoolean(true));
        VARIANT.writeObject(blockBuilder, Variant.ofInt(11));
        VARIANT.writeObject(blockBuilder, Variant.ofInt(11));
        VARIANT.writeObject(blockBuilder, Variant.ofString("hello"));
        VARIANT.writeObject(blockBuilder, Variant.ofString("hello"));
        VARIANT.writeObject(blockBuilder, Variant.ofDouble(44.44));
        return blockBuilder.buildValueBlock();
    }

    @Override
    protected Object getGreaterValue(Object value)
    {
        throw new UnsupportedOperationException();
    }

    @Test
    public void testRange()
    {
        assertThat(type.getRange())
                .isEmpty();
    }

    @Test
    public void testPreviousValue()
    {
        assertThatThrownBy(() -> type.getPreviousValue(getSampleValue()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Type is not orderable: " + type);
    }

    @Test
    public void testNextValue()
    {
        assertThatThrownBy(() -> type.getNextValue(getSampleValue()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Type is not orderable: " + type);
    }

    @Test
    public void testFlatWithRegion()
    {
        BlockBuilder blockBuilder = VARIANT.createBlockBuilder(null, 6);
        VARIANT.writeObject(blockBuilder, Variant.ofString("value before the region"));
        VARIANT.writeObject(blockBuilder, Variant.ofObject(ImmutableMap.of(utf8Slice("skipped"), Variant.ofInt(1))));
        VARIANT.writeObject(blockBuilder, Variant.ofInt(7));
        VARIANT.writeObject(blockBuilder, Variant.ofObject(ImmutableMap.of(
                utf8Slice("key"), Variant.ofString("value"),
                utf8Slice("another key"), Variant.ofArray(ImmutableList.of(Variant.ofLong(42), Variant.ofBoolean(true))))));
        VARIANT.writeObject(blockBuilder, Variant.ofString("hello"));
        VARIANT.writeObject(blockBuilder, Variant.ofArray(ImmutableList.of(Variant.ofObject(ImmutableMap.of(utf8Slice("nested"), Variant.ofDouble(1.5))))));
        ValueBlock block = blockBuilder.buildValueBlock();

        int offset = 2;
        ValueBlock region = block.getRegion(offset, block.getPositionCount() - offset);
        Block[] blocks = {region};
        FlatHashStrategy flatHashStrategy = compileFlatHashStrategy(ImmutableList.of(VARIANT), TYPE_OPERATORS);
        for (int position = 0; position < region.getPositionCount(); position++) {
            int variableWidth = VARIANT.getFlatVariableWidthSize(region, position);
            assertThat(variableWidth).isEqualTo(VARIANT.getFlatVariableWidthSize(block, offset + position));
            assertThat(flatHashStrategy.getTotalVariableWidth(blocks, position)).isEqualTo(variableWidth);

            AppendOnlyVariableWidthData variableWidthData = new AppendOnlyVariableWidthData();
            byte[] fixedChunk = new byte[flatHashStrategy.getTotalFlatFixedLength()];
            byte[] variableChunk = new byte[variableWidth];
            flatHashStrategy.writeFlat(blocks, position, fixedChunk, 0, variableWidthData, variableChunk, 0);
            assertThat(flatHashStrategy.valueIdentical(fixedChunk, 0, variableWidthData, variableChunk, 0, blocks, position)).isTrue();
            assertThat(flatHashStrategy.hash(fixedChunk, 0, variableWidthData, variableChunk, 0)).isEqualTo(flatHashStrategy.hash(blocks, position));

            BlockBuilder[] blockBuilders = {VARIANT.createBlockBuilder(null, 1)};
            flatHashStrategy.readFlat(fixedChunk, 0, variableWidthData, variableChunk, 0, blockBuilders);
            assertThat(VARIANT.getObject(blockBuilders[0].build(), 0)).isEqualTo(VARIANT.getObject(region, position));
        }
    }

    @Test
    public void testFlatWriteFromStackMatchesBlock()
            throws Throwable
    {
        MethodHandle writeFlatFromStack = TYPE_OPERATORS.getReadValueOperator(VARIANT, simpleConvention(FLAT_RETURN, NEVER_NULL));
        MethodHandle writeFlatFromBlock = TYPE_OPERATORS.getReadValueOperator(VARIANT, simpleConvention(FLAT_RETURN, VALUE_BLOCK_POSITION_NOT_NULL));

        // a container without field names uses the shared empty metadata instance
        Variant arrayWithoutFieldNames = Variant.ofArray(ImmutableList.of(Variant.ofInt(1), Variant.ofString("two")));
        assertThat(arrayWithoutFieldNames.metadata()).isSameAs(EMPTY_METADATA);

        ImmutableList<Variant> values = ImmutableList.of(
                Variant.ofInt(7),
                Variant.ofString("hello"),
                arrayWithoutFieldNames,
                Variant.ofObject(ImmutableMap.of(utf8Slice("key"), Variant.ofString("value"))));
        for (Variant value : values) {
            BlockBuilder blockBuilder = VARIANT.createBlockBuilder(null, 1);
            VARIANT.writeObject(blockBuilder, value);
            ValueBlock block = blockBuilder.buildValueBlock();
            int variableWidth = VARIANT.getFlatVariableWidthSize(block, 0);

            byte[] stackFixed = new byte[VARIANT.getFlatFixedSize()];
            byte[] stackVariable = new byte[variableWidth];
            writeFlatFromStack.invoke(value, stackFixed, 0, stackVariable, 0);
            assertThat(VARIANT.getFlatVariableWidthLength(stackFixed, 0)).isEqualTo(variableWidth);

            byte[] blockFixed = new byte[VARIANT.getFlatFixedSize()];
            byte[] blockVariable = new byte[variableWidth];
            writeFlatFromBlock.invoke(block, 0, blockFixed, 0, blockVariable, 0);
            assertThat(stackFixed).isEqualTo(blockFixed);
            assertThat(stackVariable).isEqualTo(blockVariable);
        }
    }

    @Test
    public void testNativeBlockPositionTypeOperatorsDeclared()
    {
        TypeOperatorDeclaration declaration = VARIANT.getTypeOperatorDeclaration(TYPE_OPERATORS);
        assertThat(declaration.getEqualOperators())
                .extracting(operator -> operator.getCallingConvention().getArgumentConventions())
                .contains(
                        List.of(NEVER_NULL, NEVER_NULL),
                        List.of(VALUE_BLOCK_POSITION_NOT_NULL, VALUE_BLOCK_POSITION_NOT_NULL),
                        List.of(VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL),
                        List.of(NEVER_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
        assertThat(declaration.getXxHash64Operators())
                .extracting(operator -> operator.getCallingConvention().getArgumentConventions())
                .contains(
                        List.of(NEVER_NULL),
                        List.of(VALUE_BLOCK_POSITION_NOT_NULL));
    }

    @Test
    public void testBlockPositionEqualAndHashWithSharedMetadata()
            throws Throwable
    {
        Variant firstObject = Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofInt(1), utf8Slice("b"), Variant.ofString("hello")));
        Variant secondObject = Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofInt(2), utf8Slice("b"), Variant.ofString("world")));
        Variant primitive = Variant.ofLong(42);

        VariableWidthBlockBuilder singleMetadata = new VariableWidthBlockBuilder(null, 1, 32);
        singleMetadata.writeEntry(firstObject.metadata().toSlice());
        Block rleMetadata = RunLengthEncodedBlock.create(singleMetadata.buildValueBlock(), 4);

        VariableWidthBlockBuilder valuesBuilder = new VariableWidthBlockBuilder(null, 4, 64);
        valuesBuilder.writeEntry(firstObject.data());
        valuesBuilder.writeEntry(secondObject.data());
        valuesBuilder.writeEntry(primitive.data());
        valuesBuilder.writeEntry(firstObject.data());
        Block values = valuesBuilder.buildValueBlock();

        VariantBlock rleBlock = VariantBlock.create(4, rleMetadata, values, Optional.empty());
        VariantBlock dictionaryBlock = VariantBlock.create(
                3,
                DictionaryBlock.create(3, singleMetadata.buildValueBlock(), new int[] {0, 0, 0}),
                DictionaryBlock.create(3, values, new int[] {2, 0, 1}),
                Optional.empty());
        VariantBlock region = rleBlock.getRegion(1, 3);

        // Warm shared Metadata cache and verify both positions share the same sorted Metadata instance
        assertThat(rleBlock.getMetadata(0).isSorted()).isTrue();
        assertThat(rleBlock.getMetadata(0)).isSameAs(rleBlock.getMetadata(3));
        assertThat(rleBlock.getMetadata(0)).isSameAs(region.getMetadata(0));

        MethodHandle equalBlockBlock = TYPE_OPERATORS.getEqualOperator(VARIANT, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
        MethodHandle equalBlockStack = TYPE_OPERATORS.getEqualOperator(VARIANT, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL));
        MethodHandle equalStackBlock = TYPE_OPERATORS.getEqualOperator(VARIANT, simpleConvention(FAIL_ON_NULL, NEVER_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
        MethodHandle hashBlock = TYPE_OPERATORS.getXxHash64Operator(VARIANT, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL));

        // Same-block and cross-region comparisons exercise the sorted shared-metadata field-ID shortcut
        assertThat((boolean) equalBlockBlock.invokeExact((ValueBlock) rleBlock, 0, (ValueBlock) rleBlock, 3)).isTrue();
        assertThat((boolean) equalBlockBlock.invokeExact((ValueBlock) rleBlock, 0, (ValueBlock) region, 2)).isTrue();
        assertThat((boolean) equalBlockBlock.invokeExact((ValueBlock) rleBlock, 0, (ValueBlock) region, 0)).isFalse();
        assertThat((boolean) equalBlockBlock.invokeExact((ValueBlock) rleBlock, 2, (ValueBlock) region, 1)).isTrue();

        // Dictionary-encoded values permutation {2, 0, 1} exercises getValueOffset/getMetadata position mapping
        assertThat((boolean) equalBlockBlock.invokeExact((ValueBlock) rleBlock, 0, (ValueBlock) dictionaryBlock, 1)).isTrue();
        assertThat((boolean) equalBlockBlock.invokeExact((ValueBlock) rleBlock, 0, (ValueBlock) dictionaryBlock, 2)).isFalse();
        assertThat((boolean) equalBlockBlock.invokeExact((ValueBlock) region, 0, (ValueBlock) dictionaryBlock, 2)).isTrue();
        assertThat((boolean) equalBlockBlock.invokeExact((ValueBlock) region, 1, (ValueBlock) dictionaryBlock, 0)).isTrue();
        assertThat((boolean) equalBlockStack.invokeExact((ValueBlock) dictionaryBlock, 0, primitive)).isTrue();

        assertThat((boolean) equalBlockStack.invokeExact((ValueBlock) region, 0, secondObject)).isTrue();
        assertThat((boolean) equalStackBlock.invokeExact(secondObject, (ValueBlock) region, 0)).isTrue();
        assertThat((boolean) equalBlockStack.invokeExact((ValueBlock) rleBlock, 2, primitive)).isTrue();
        assertThat((boolean) equalBlockStack.invokeExact((ValueBlock) region, 0, firstObject)).isFalse();
        // Comparing a container against a primitive must not populate the metadata cache
        VariantBlock coldContainerBlock = VariantBlock.create(1, RunLengthEncodedBlock.create(singleMetadata.buildValueBlock(), 1), valuesBuilder.buildValueBlock().getRegion(0, 1), Optional.empty());
        long coldRetainedSize = coldContainerBlock.getRetainedSizeInBytes();
        assertThat((boolean) equalBlockStack.invokeExact((ValueBlock) coldContainerBlock, 0, primitive)).isFalse();
        assertThat(coldContainerBlock.getRetainedSizeInBytes()).isEqualTo(coldRetainedSize);

        assertThat((long) hashBlock.invokeExact((ValueBlock) rleBlock, 0)).isEqualTo(firstObject.longHashCode());
        assertThat((long) hashBlock.invokeExact((ValueBlock) dictionaryBlock, 1)).isEqualTo(firstObject.longHashCode());
        assertThat((long) hashBlock.invokeExact((ValueBlock) dictionaryBlock, 0)).isEqualTo(primitive.longHashCode());
        assertThat((long) hashBlock.invokeExact((ValueBlock) region, 0)).isEqualTo(secondObject.longHashCode());
        assertThat((long) hashBlock.invokeExact((ValueBlock) rleBlock, 2)).isEqualTo(primitive.longHashCode());
    }

    @Test
    public void testEqualOperatorHandlesNaN()
            throws Throwable
    {
        MethodHandle equalStackStack = TYPE_OPERATORS.getEqualOperator(VARIANT, simpleConvention(FAIL_ON_NULL, NEVER_NULL, NEVER_NULL));
        MethodHandle equalBlockBlock = TYPE_OPERATORS.getEqualOperator(VARIANT, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, VALUE_BLOCK_POSITION_NOT_NULL));

        List<Variant> nanValues = List.of(
                Variant.ofDouble(Double.NaN),
                Variant.ofFloat(Float.NaN),
                Variant.ofArray(ImmutableList.of(Variant.ofDouble(Double.NaN))),
                Variant.ofObject(ImmutableMap.of(utf8Slice("n"), Variant.ofDouble(Double.NaN))));

        BlockBuilder nanBuilder = VARIANT.createBlockBuilder(null, nanValues.size());
        for (Variant nanValue : nanValues) {
            // Same Variant instance on both sides of plain SQL equal must still return false for NaN
            assertThat((boolean) equalStackStack.invokeExact(nanValue, nanValue)).isFalse();
            VARIANT.writeObject(nanBuilder, nanValue);
        }
        ValueBlock nanBlock = nanBuilder.buildValueBlock();
        for (int position = 0; position < nanBlock.getPositionCount(); position++) {
            assertThat((boolean) equalBlockBlock.invokeExact(nanBlock, position, nanBlock, position)).isFalse();
        }
    }

    @Test
    public void testBlockPositionEqualHandlesUnsortedDuplicateMetadata()
            throws Throwable
    {
        MethodHandle equalBlockBlock = TYPE_OPERATORS.getEqualOperator(VARIANT, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, VALUE_BLOCK_POSITION_NOT_NULL));

        // Unsorted metadata dictionary with duplicate field name "a" at IDs 0 and 1
        Slice duplicateNameMetadata = Slices.wrappedBuffer(
                Header.metadataHeader(false, 1),
                (byte) 2, // dictionarySize = 2
                (byte) 0,
                (byte) 1,
                (byte) 2, // offsets: [0, 1, 2]
                (byte) 'a',
                (byte) 'a');
        Slice objectWithFieldId0 = Slices.wrappedBuffer(
                Header.objectHeader(1, 1, false),
                (byte) 1, // count = 1
                (byte) 0, // fieldId = 0 ("a")
                (byte) 0,
                (byte) 2, // value offsets: [0, 2]
                Header.primitiveHeader(Header.PrimitiveType.INT8),
                (byte) 7);
        Slice objectWithFieldId1 = Slices.wrappedBuffer(
                Header.objectHeader(1, 1, false),
                (byte) 1, // count = 1
                (byte) 1, // fieldId = 1 ("a")
                (byte) 0,
                (byte) 2, // value offsets: [0, 2]
                Header.primitiveHeader(Header.PrimitiveType.INT8),
                (byte) 7);

        VariableWidthBlockBuilder singleMetadata = new VariableWidthBlockBuilder(null, 1, 16);
        singleMetadata.writeEntry(duplicateNameMetadata);
        Block rleMetadata = RunLengthEncodedBlock.create(singleMetadata.buildValueBlock(), 2);

        VariableWidthBlockBuilder valuesBuilder = new VariableWidthBlockBuilder(null, 2, 16);
        valuesBuilder.writeEntry(objectWithFieldId0);
        valuesBuilder.writeEntry(objectWithFieldId1);
        VariantBlock block = VariantBlock.create(2, rleMetadata, valuesBuilder.buildValueBlock(), Optional.empty());

        assertThat((boolean) equalBlockBlock.invokeExact((ValueBlock) block, 0, (ValueBlock) block, 1)).isTrue();
    }

    @Test
    public void testBlockPositionEqualHashAndFlatEnforcePerRowBounds()
            throws Throwable
    {
        VariantBlock truncatedBlock = createTruncatedShortStringBlock();

        MethodHandle equalBlockStack = TYPE_OPERATORS.getEqualOperator(VARIANT, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL));
        MethodHandle hashBlock = TYPE_OPERATORS.getXxHash64Operator(VARIANT, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL));

        assertThatThrownBy(() -> {
            boolean _ = (boolean) equalBlockStack.invokeExact((ValueBlock) truncatedBlock, 0, Variant.ofString("abc"));
        }).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> {
            long _ = (long) hashBlock.invokeExact((ValueBlock) truncatedBlock, 0);
        }).isInstanceOf(IndexOutOfBoundsException.class);

        // Empty non-null row followed by a valid container row must not read into the next row in flat sizing/writing
        VariableWidthBlockBuilder metadataBuilder = new VariableWidthBlockBuilder(null, 2, 16);
        metadataBuilder.writeEntry(EMPTY_METADATA.toSlice());
        metadataBuilder.writeEntry(EMPTY_METADATA.toSlice());
        VariableWidthBlockBuilder valuesBuilder = new VariableWidthBlockBuilder(null, 2, 16);
        valuesBuilder.writeEntry(Slices.EMPTY_SLICE);
        valuesBuilder.writeEntry(Variant.ofArray(ImmutableList.of(Variant.ofInt(1))).data());
        VariantBlock emptyRowBlock = VariantBlock.create(2, metadataBuilder.buildValueBlock(), valuesBuilder.buildValueBlock(), Optional.empty());

        // Empty row (such as a NULL position) returns 0 from getFlatVariableWidthSize without reading the next row,
        // while a non-null empty row still fails in writeFlatFromBlock.
        assertThat(VARIANT.getFlatVariableWidthSize(emptyRowBlock, 0)).isEqualTo(0);

        MethodHandle writeFlatFromBlock = TYPE_OPERATORS.getReadValueOperator(VARIANT, simpleConvention(FLAT_RETURN, VALUE_BLOCK_POSITION_NOT_NULL));
        byte[] fixed = new byte[VARIANT.getFlatFixedSize()];
        byte[] variable = new byte[16];
        assertThatThrownBy(() -> writeFlatFromBlock.invoke(emptyRowBlock, 0, fixed, 0, variable, 0))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    static VariantBlock createTruncatedShortStringBlock()
    {
        // Row 0 is a malformed short string claiming length 6 with only 3 payload bytes ("abc"),
        // followed by row 1 ("xy") on the same backing page slice.
        Slice truncatedShortString = Slices.wrappedBuffer(Header.shortStringHeader(6), (byte) 'a', (byte) 'b', (byte) 'c');
        Slice nextRow = Variant.ofString("xy").data();

        VariableWidthBlockBuilder metadataBuilder = new VariableWidthBlockBuilder(null, 2, 16);
        metadataBuilder.writeEntry(EMPTY_METADATA.toSlice());
        metadataBuilder.writeEntry(EMPTY_METADATA.toSlice());

        VariableWidthBlockBuilder valuesBuilder = new VariableWidthBlockBuilder(null, 2, 16);
        valuesBuilder.writeEntry(truncatedShortString);
        valuesBuilder.writeEntry(nextRow);
        return VariantBlock.create(2, metadataBuilder.buildValueBlock(), valuesBuilder.buildValueBlock(), Optional.empty());
    }
}
