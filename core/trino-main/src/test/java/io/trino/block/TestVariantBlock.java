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
package io.trino.block;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.array.BlockBigArray;
import io.trino.operator.AppendOnlyVariableWidthData;
import io.trino.operator.FlatHashStrategy;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ArrayNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.ShreddedVariantNode.UntypedNode;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantBlock.VariantNestedBlocks;
import io.trino.spi.block.VariantBlockBuilder;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Header.PrimitiveType;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.ShreddedVariantTesting.assertNotConvertedAndConvert;
import static io.trino.block.ShreddedVariantTesting.randomShreddingSchema;
import static io.trino.block.ShreddedVariantTesting.randomVariant;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.operator.FlatHashStrategyCompiler.compileFlatHashStrategy;
import static io.trino.spi.block.VariantBlock.getNullSuppressedNestedFields;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.LongTimestampWithTimeZone.fromEpochMillisAndFraction;
import static io.trino.spi.type.TimeType.createTimeType;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA_SLICE;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.util.Arrays.copyOfRange;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestVariantBlock
        extends AbstractTestBlock
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final FlatHashStrategy FLAT_HASH_STRATEGY = compileFlatHashStrategy(ImmutableList.of(VARIANT), TYPE_OPERATORS);
    private static final MethodHandle EQUAL_BLOCK_BLOCK = TYPE_OPERATORS.getEqualOperator(VARIANT, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
    private static final MethodHandle EQUAL_BLOCK_STACK = TYPE_OPERATORS.getEqualOperator(VARIANT, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL));
    private static final MethodHandle HASH_BLOCK = TYPE_OPERATORS.getXxHash64Operator(VARIANT, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL));

    @Test
    void test()
    {
        Variant[] expectedValues = createTestValue(17);
        assertFixedWithValues(expectedValues);
        assertFixedWithValues(alternatingNullValues(expectedValues));
    }

    @Test
    void testCopyRegion()
    {
        Variant[] expectedValues = createTestValue(100);
        Block block = createBlockBuilderWithValues(expectedValues).build();
        Block actual = block.copyRegion(10, 10);
        Block expected = createBlockBuilderWithValues(copyOfRange(expectedValues, 10, 20)).build();
        assertThat(actual.getPositionCount()).isEqualTo(expected.getPositionCount());
        assertThat(actual.getSizeInBytes()).isEqualTo(expected.getSizeInBytes());
    }

    @Test
    void testCopyPositions()
    {
        Variant[] expectedValues = alternatingNullValues(createTestValue(17));
        BlockBuilder blockBuilder = createBlockBuilderWithValues(expectedValues);
        assertBlockFilteredPositions(expectedValues, blockBuilder.build(), 0, 2, 4, 6, 7, 9, 10, 16);
    }

    @Test
    void testPositionAccessorsBounds()
    {
        VariantBlock block = (VariantBlock) createBlockBuilderWithValues(createTestValue(4)).build();
        VariantBlock region = block.getRegion(1, 2);

        assertThatThrownBy(() -> region.getValueOffset(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position -1 in block with 2 positions");
        assertThatThrownBy(() -> region.getValueOffset(2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position 2 in block with 2 positions");
        assertThatThrownBy(() -> region.getValueLength(2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position 2 in block with 2 positions");
        assertThatThrownBy(() -> region.getMetadataOffset(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position -1 in block with 2 positions");
        assertThatThrownBy(() -> region.getMetadataOffset(2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position 2 in block with 2 positions");
        assertThatThrownBy(() -> region.getMetadataLength(2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position 2 in block with 2 positions");
        assertThatThrownBy(() -> region.getMetadata(2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position 2 in block with 2 positions");
    }

    @Test
    void testVariantRegionsWithSharedMetadataCacheInBlockBigArray()
    {
        Variant objectA = Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofInt(1)));
        Variant objectB = Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofInt(2)));
        VariantBlock variantBlock = (VariantBlock) createBlockBuilderWithValues(new Variant[] {objectA, objectB, objectA, objectB}).build();
        ArrayBlock arrayBlock = ArrayBlock.fromElementBlock(2, Optional.empty(), new int[] {0, 2, 4}, variantBlock);

        // Extract regions before reading metadata so both share the parent block's VariantMetadataCache
        VariantBlock firstRegion = (VariantBlock) arrayBlock.getArray(0);
        VariantBlock secondRegion = (VariantBlock) arrayBlock.getArray(1);

        BlockBigArray bigArray = new BlockBigArray();
        bigArray.ensureCapacity(2);
        long initialSize = bigArray.sizeOf();

        // Filling the cache of a tracked region must not change the size that is released with it
        bigArray.set(0, firstRegion);
        assertThat(bigArray.sizeOf()).isGreaterThan(initialSize);
        assertThat(firstRegion.getMetadata(0)).isSameAs(secondRegion.getMetadata(0));
        bigArray.set(0, null);
        assertThat(bigArray.sizeOf()).isEqualTo(initialSize);

        // Warmed regions sharing VariantMetadataCache count the cache once and return sizeOf() to initialSize on clear
        bigArray.set(0, firstRegion);
        long sizeWithOneRegion = bigArray.sizeOf();
        bigArray.set(1, secondRegion);
        assertThat(bigArray.sizeOf() - sizeWithOneRegion).isEqualTo(instanceSize(VariantBlock.class));

        bigArray.set(0, null);
        bigArray.set(1, null);
        assertThat(bigArray.sizeOf()).isEqualTo(initialSize);
    }

    @Test
    void testShreddedMatchesUnshredded()
            throws Throwable
    {
        for (int seed = 0; seed < 300; seed++) {
            try {
                assertShreddedMatchesUnshredded(new Random(seed));
            }
            catch (Throwable e) {
                throw new AssertionError("Failed for seed " + seed, e);
            }
        }
    }

    private static void assertShreddedMatchesUnshredded(Random random)
            throws Throwable
    {
        VariantShreddingSchema schema = randomShreddingSchema(random, 3);
        Variant[] values = new Variant[random.nextInt(1, 100)];
        for (int position = 0; position < values.length; position++) {
            values[position] = random.nextInt(8) == 0 ? null : randomVariant(random, schema);
        }
        // Reconstruction is byte for byte identical when the stored metadata holds all names of the row
        boolean completeMetadata = random.nextInt(4) != 0;
        VariantBlock shredded = shred(Arrays.asList(values), schema, completeMetadata);
        VariantBlock unshredded = (VariantBlock) createBlockBuilderWithValues(values).buildValueBlock();
        assertSameVariants(shredded, unshredded, completeMetadata);

        // Block operations keep the typed columns, also for a block that was converted to binary form
        boolean convertBetweenOperations = random.nextBoolean();
        for (int i = 0; i < 8 && shredded.getPositionCount() > 0; i++) {
            int offset = random.nextInt(shredded.getPositionCount());
            int length = random.nextInt(shredded.getPositionCount() - offset + 1);
            switch (random.nextInt(8)) {
                // Regions of regions share the columns of the first block
                case 0, 6, 7 -> {
                    shredded = shredded.getRegion(offset, length);
                    unshredded = unshredded.getRegion(offset, length);
                }
                case 1 -> {
                    long regionSize = shredded.getRegionSizeInBytes(offset, length);
                    shredded = shredded.copyRegion(offset, length);
                    unshredded = unshredded.copyRegion(offset, length);
                    assertThat(shredded.getSizeInBytes()).isEqualTo(regionSize);
                }
                case 2 -> {
                    int[] positions = random.ints(20, 0, shredded.getPositionCount()).toArray();
                    shredded = shredded.copyPositions(positions, 3, 15);
                    unshredded = unshredded.copyPositions(positions, 3, 15);
                }
                case 3 -> {
                    VariantBlock singleValue = shredded.getSingleValueBlock(offset);
                    assertSameVariants(singleValue, unshredded.getSingleValueBlock(offset), completeMetadata);
                    assertThat(shredded.getEstimatedDataSizeForStats(offset)).isEqualTo(singleValue.getEstimatedDataSizeForStats(0));
                }
                case 4 -> {
                    shredded = shredded.copyWithAppendedNull();
                    unshredded = unshredded.copyWithAppendedNull();
                }
                case 5 -> {
                    shredded = (VariantBlock) copyBlockViaBlockSerde(shredded);
                    assertThat(shredded.getShreddingSchema()).isEqualTo(schema);
                }
            }
            assertThat(shredded.isShredded()).isTrue();
            assertSameVariants(shredded, unshredded, completeMetadata);
            if (random.nextBoolean()) {
                // The columns, metadata and validity of a region belong together
                assertSameVariants(
                        VariantBlock.createShredded(shredded.getPositionCount(), shredded.getShreddedMetadata(), schema, shredded.getShreddedRoot(), Optional.ofNullable(shredded.getRawValueIsValid())),
                        unshredded,
                        completeMetadata);
            }
            if (convertBetweenOperations && random.nextBoolean()) {
                assertBinaryFormMatchesVariants(shredded);
            }
        }

        if (shredded.getPositionCount() > 0) {
            assertSameBuilderAppends(random, shredded, unshredded, completeMetadata);
            assertSameEqualAndHash(random, shredded, unshredded);
            assertSameFlat(shredded, unshredded, completeMetadata);

            int[] ids = random.ints(20, 0, shredded.getPositionCount()).toArray();
            assertSameFlat(DictionaryBlock.create(ids.length, shredded, ids), DictionaryBlock.create(ids.length, unshredded, ids), completeMetadata);
            assertSameFlat(
                    RunLengthEncodedBlock.create(shredded.getSingleValueBlock(ids[0]), 3),
                    RunLengthEncodedBlock.create(unshredded.getSingleValueBlock(ids[0]), 3),
                    completeMetadata);
        }

        assertSameFields(shredded);
        if (!convertBetweenOperations) {
            assertNotConvertedAndConvert(shredded);
        }
        assertBinaryFormMatchesVariants(shredded);

        // Code that is not aware of shredding reads the binary metadata and values
        VariantNestedBlocks nestedBlocks = getNullSuppressedNestedFields(shredded);
        int nonNullCount = nestedBlocks.valueBlock().getPositionCount();
        VariantNestedBlocks expectedNestedBlocks = getNullSuppressedNestedFields(unshredded);
        assertSameVariants(
                VariantBlock.create(nonNullCount, nestedBlocks.metadataBlock(), nestedBlocks.valueBlock(), Optional.empty()),
                VariantBlock.create(nonNullCount, expectedNestedBlocks.metadataBlock(), expectedNestedBlocks.valueBlock(), Optional.empty()),
                completeMetadata);
    }

    /// Verifies that all accessors of the binary form agree with the rows, which are read from the columns.
    private static void assertBinaryFormMatchesVariants(VariantBlock block)
    {
        long[] rawValueIsValid = block.getRawValueIsValid();
        for (int position = 0; position < block.getPositionCount(); position++) {
            int rawPosition = block.getRawOffset() + position;
            assertThat(rawValueIsValid == null || Bitmap.isSet(rawValueIsValid, 0, rawPosition)).isEqualTo(!block.isNull(position));
            assertThat(block.getRawValues().isNull(rawPosition)).isEqualTo(block.isNull(position));
            if (block.isNull(position)) {
                continue;
            }
            Variant value = block.getVariant(position);
            assertThat(block.getBasicType(rawPosition)).isEqualTo(value.basicType());
            assertThat(block.getRawValueSlice().slice(block.getValueOffset(position), block.getValueLength(position))).isEqualTo(value.data());
            assertThat(VARBINARY.getSlice(block.getRawValues(), rawPosition)).isEqualTo(value.data());
            assertThat(block.getMetadata(position)).isEqualTo(value.metadata());
            if (value.basicType().isContainer()) {
                assertThat(block.getRawMetadataSlice().slice(block.getMetadataOffset(position), block.getMetadataLength(position))).isEqualTo(value.metadata().toSlice());
                assertThat(VARBINARY.getSlice(block.getRawMetadata(), rawPosition)).isEqualTo(value.metadata().toSlice());
            }
        }
    }

    private static void assertSameVariants(VariantBlock actual, VariantBlock expected, boolean sameBytes)
    {
        assertThat(actual.getPositionCount()).isEqualTo(expected.getPositionCount());
        for (int position = 0; position < expected.getPositionCount(); position++) {
            assertThat(actual.isNull(position)).isEqualTo(expected.isNull(position));
            if (!expected.isNull(position)) {
                Variant actualValue = actual.getVariant(position);
                Variant expectedValue = expected.getVariant(position);
                // Variant equality ignores differences such as the width of integers, and NaN is not equal to itself
                assertThat(actualValue.toObject()).isEqualTo(expectedValue.toObject());
                if (sameBytes) {
                    assertThat(actualValue.data()).isEqualTo(expectedValue.data());
                    assertThat(actualValue.metadata()).isEqualTo(expectedValue.metadata());
                }
            }
        }
    }

    /// Verifies that reading a field as a block returns the same values as reading it one row at a time.
    private static void assertSameFields(VariantBlock block)
    {
        if (!(block.getShreddedRoot() instanceof ObjectNode objectNode)) {
            return;
        }
        List<ObjectSchema.Field> fields = ((ObjectSchema) block.getShreddingSchema()).fields();
        for (int fieldIndex = 0; fieldIndex < fields.size(); fieldIndex++) {
            VariantBlock fieldBlock = block.getShreddedObjectFieldBlock(fieldIndex);
            assertThat(fieldBlock.getPositionCount()).isEqualTo(block.getPositionCount());
            for (int position = 0; position < block.getPositionCount(); position++) {
                Optional<Variant> expected = Optional.empty();
                if (!block.isNull(position) && objectNode.hasTypedValue(position)) {
                    expected = block.getShreddedObjectField(position, fields.get(fieldIndex).name());
                }
                assertThat(fieldBlock.isNull(position)).isEqualTo(expected.isEmpty());
                if (expected.isPresent()) {
                    assertThat(fieldBlock.getVariant(position).data()).isEqualTo(expected.orElseThrow().data());
                    assertThat(fieldBlock.getVariant(position).metadata()).isEqualTo(expected.orElseThrow().metadata());
                }
            }
            assertSameFields(fieldBlock);
        }
    }

    @Test
    void testShreddedObjectFieldBlock()
    {
        // Encoded columns with nulls, for values that are typed, untyped, and in a field without a typed column
        ObjectSchema schema = new ObjectSchema(
                ImmutableList.of(
                        new ObjectSchema.Field(utf8Slice("a"), new PrimitiveSchema(INTEGER, true)),
                        new ObjectSchema.Field(utf8Slice("b"), new PrimitiveSchema(INTEGER, true)),
                        new ObjectSchema.Field(utf8Slice("c"), UntypedSchema.INSTANCE)),
                true);
        ObjectNode root = new ObjectNode(3, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {
                new PrimitiveNode(Optional.empty(), DictionaryBlock.create(3, createIntsBlock(1, null), new int[] {0, 0, 1})),
                new PrimitiveNode(Optional.of(untypedBlock(null, Variant.ofString("x"), null)), RunLengthEncodedBlock.create(createIntsBlock((Integer) null), 3)),
                new UntypedNode(DictionaryBlock.create(3, untypedBlock(Variant.ofInt(1), null), new int[] {0, 0, 1})),
        });
        List<Long> sizes = new ArrayList<>();
        for (String name : ImmutableList.of("n", "n".repeat(1000))) {
            Variant names = Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofInt(1), utf8Slice("b"), Variant.ofInt(1), utf8Slice("c"), Variant.ofInt(1), utf8Slice(name), Variant.ofInt(1)));
            VariantBlock block = VariantBlock.createShredded(3, metadataBlock(names, names, names), schema, root, Optional.empty());
            assertSameFields(block);
            IntStream.range(0, 3).forEach(field -> sizes.add(block.getShreddedObjectFieldBlock(field).getSizeInBytes()));
        }
        // The names of the other fields do not count towards the size of a field
        assertThat(sizes.subList(0, 3)).isEqualTo(sizes.subList(3, 6));

        // Arrays and objects that are present wherever their parent is an object, below SQL null and a value that is not an object
        ObjectSchema containerSchema = new ObjectSchema(
                ImmutableList.of(
                        new ObjectSchema.Field(utf8Slice("a"), new ArraySchema(new PrimitiveSchema(INTEGER, true), true)),
                        new ObjectSchema.Field(utf8Slice("o"), new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("x"), new PrimitiveSchema(INTEGER, true))), true))),
                true);
        ShreddedVariantNode[] containers = {
                new ArrayNode(3, Optional.empty(), Optional.empty(), new int[] {0, 0, 0, 1}, new PrimitiveNode(Optional.empty(), createIntsBlock(1))),
                new ObjectNode(3, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {new PrimitiveNode(Optional.empty(), createIntsBlock(null, null, 1))}),
        };
        for (ObjectNode containerRoot : ImmutableList.of(
                new ObjectNode(3, Optional.empty(), Optional.empty(), containers),
                new ObjectNode(3, Optional.of(untypedBlock(null, Variant.ofInt(7), null)), Optional.of(bitmap(0, 0, 1)), containers))) {
            assertSameFields(VariantBlock.createShredded(3, RunLengthEncodedBlock.create(VARBINARY, EMPTY_METADATA_SLICE, 3), containerSchema, containerRoot, Optional.of(bitmap(0, 1, 1))));
        }

        for (Block block : ImmutableList.of(
                shreddedRow(EMPTY_METADATA_SLICE, new PrimitiveSchema(INTEGER, true), new PrimitiveNode(Optional.empty(), createIntsBlock(1))),
                createBlockBuilderWithValues(new Variant[] {Variant.EMPTY_OBJECT}).build())) {
            assertThatThrownBy(() -> ((VariantBlock) block).getShreddedObjectFieldBlock(0))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Block is not shredded into objects");
        }
    }

    private static void assertSameBuilderAppends(Random random, VariantBlock shredded, VariantBlock unshredded, boolean sameBytes)
    {
        int offset = random.nextInt(shredded.getPositionCount());
        int length = random.nextInt(shredded.getPositionCount() - offset + 1);
        int[] positions = random.ints(20, 0, shredded.getPositionCount()).toArray();
        VariantBlock[] blocks = new VariantBlock[2];
        for (int i = 0; i < blocks.length; i++) {
            VariantBlock source = i == 0 ? shredded : unshredded;
            VariantBlockBuilder blockBuilder = new VariantBlockBuilder(null, 1);
            blockBuilder.append(source, offset);
            blockBuilder.appendRange(source, offset, length);
            blockBuilder.appendRepeated(source, offset, 3);
            blockBuilder.appendPositions(source, positions, 3, 15);
            blocks[i] = blockBuilder.buildValueBlock();
        }
        assertThat(blocks[0].isShredded()).isFalse();
        assertSameVariants(blocks[0], blocks[1], sameBytes);
    }

    private static void assertSameEqualAndHash(Random random, VariantBlock shredded, VariantBlock unshredded)
            throws Throwable
    {
        for (int left = 0; left < shredded.getPositionCount(); left++) {
            if (shredded.isNull(left)) {
                continue;
            }
            assertThat((long) HASH_BLOCK.invokeExact((ValueBlock) shredded, left)).isEqualTo((long) HASH_BLOCK.invokeExact((ValueBlock) unshredded, left));

            for (int right : new int[] {left, random.nextInt(shredded.getPositionCount())}) {
                if (shredded.isNull(right)) {
                    continue;
                }
                boolean expected = (boolean) EQUAL_BLOCK_BLOCK.invokeExact((ValueBlock) unshredded, left, (ValueBlock) unshredded, right);
                assertThat((boolean) EQUAL_BLOCK_BLOCK.invokeExact((ValueBlock) shredded, left, (ValueBlock) shredded, right)).isEqualTo(expected);
                assertThat((boolean) EQUAL_BLOCK_BLOCK.invokeExact((ValueBlock) shredded, left, (ValueBlock) unshredded, right)).isEqualTo(expected);
                assertThat((boolean) EQUAL_BLOCK_BLOCK.invokeExact((ValueBlock) unshredded, left, (ValueBlock) shredded, right)).isEqualTo(expected);
                assertThat((boolean) EQUAL_BLOCK_STACK.invokeExact((ValueBlock) shredded, left, unshredded.getVariant(right))).isEqualTo(expected);
            }
        }
    }

    private static void assertSameFlat(Block shredded, Block unshredded, boolean sameBytes)
    {
        Block[] shreddedBlocks = {shredded};
        Block[] unshreddedBlocks = {unshredded};
        for (int position = 0; position < shredded.getPositionCount(); position++) {
            int variableWidth = FLAT_HASH_STRATEGY.getTotalVariableWidth(shreddedBlocks, position);
            assertThat(shredded.isNull(position)).isEqualTo(unshredded.isNull(position));
            if (shredded.isNull(position)) {
                assertThat(VARIANT.getFlatVariableWidthSize(shredded, position)).isEqualTo(0);
            }
            else {
                // NaN is not equal to itself
                assertThat(((Variant) VARIANT.getObject(shredded, position)).toObject()).isEqualTo(((Variant) VARIANT.getObject(unshredded, position)).toObject());
            }

            AppendOnlyVariableWidthData variableWidthData = new AppendOnlyVariableWidthData();
            byte[] fixedChunk = new byte[FLAT_HASH_STRATEGY.getTotalFlatFixedLength()];
            byte[] variableChunk = new byte[variableWidth];
            FLAT_HASH_STRATEGY.writeFlat(shreddedBlocks, position, fixedChunk, 0, variableWidthData, variableChunk, 0);
            if (sameBytes) {
                assertThat(variableWidth).isEqualTo(FLAT_HASH_STRATEGY.getTotalVariableWidth(unshreddedBlocks, position));
                byte[] expectedFixedChunk = new byte[FLAT_HASH_STRATEGY.getTotalFlatFixedLength()];
                byte[] expectedVariableChunk = new byte[variableWidth];
                FLAT_HASH_STRATEGY.writeFlat(unshreddedBlocks, position, expectedFixedChunk, 0, variableWidthData, expectedVariableChunk, 0);
                assertThat(fixedChunk).isEqualTo(expectedFixedChunk);
                assertThat(variableChunk).isEqualTo(expectedVariableChunk);
            }
            // A variant holding NaN is not identical to itself, so compare with the unshredded block instead of expecting true
            assertThat(FLAT_HASH_STRATEGY.valueIdentical(fixedChunk, 0, variableWidthData, variableChunk, 0, shreddedBlocks, position))
                    .isEqualTo(FLAT_HASH_STRATEGY.valueIdentical(fixedChunk, 0, variableWidthData, variableChunk, 0, unshreddedBlocks, position));
        }
    }

    @Test
    void testShreddedObject()
    {
        Variant yes = Variant.ofBoolean(true);
        Slice a = utf8Slice("a");
        Slice z = utf8Slice("z");
        // {"a": 9, "z": true} is invalid as a residual object because "a" has its own column
        Variant residualWithColumnField = Variant.ofObject(ImmutableMap.of(a, Variant.ofInt(9), z, yes));
        Variant onlyZ = Variant.ofObject(ImmutableMap.of(z, yes));
        Variant onlyA = Variant.ofObject(ImmutableMap.of(a, Variant.ofInt(5)));

        // Metadata is only complete for the names used by untyped values, so the name "a" must be added to rows 4 to 7
        Block metadata = metadataBlock(onlyA, onlyA, onlyA, onlyA, yes, yes, yes, onlyZ, residualWithColumnField, onlyA);
        Block untypedValues = untypedBlock(null, null, Variant.ofInt(7), null, null, null, null, onlyZ, residualWithColumnField, onlyA);
        long[] objectIsPresent = bitmap(0, 0, 0, 1, 1, 1, 1, 1, 1, 0);
        Block typedA = createIntsBlock(null, null, null, null, 1, null, null, 1, null, null);
        Block untypedA = untypedBlock(null, null, null, null, null, Variant.ofString("x"), Variant.NULL_VALUE, null, null, null);
        VariantBlock block = VariantBlock.createShredded(
                10,
                metadata,
                new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(a, new PrimitiveSchema(INTEGER, true))), true),
                new ObjectNode(10, Optional.of(untypedValues), Optional.of(objectIsPresent), new ShreddedVariantNode[] {new PrimitiveNode(Optional.of(untypedA), typedA)}),
                Optional.of(bitmap(0, 1, 1, 1, 1, 1, 1, 1, 1, 1)));

        assertVariants(
                block,
                null, // SQL null, even though the row has metadata
                Variant.NULL_VALUE, // neither an object nor an untyped value
                Variant.ofInt(7), // not an object
                Variant.EMPTY_OBJECT,
                Variant.ofObject(ImmutableMap.of(a, Variant.ofInt(1))),
                Variant.ofObject(ImmutableMap.of(a, Variant.ofString("x"))),
                Variant.ofObject(ImmutableMap.of(a, Variant.NULL_VALUE)),
                Variant.ofObject(ImmutableMap.of(a, Variant.ofInt(1), z, yes)),
                onlyZ, // the column says that "a" is missing, and hides the residual field
                onlyA); // an object that is not shredded at all

        // Reading one field follows the same rules
        assertThat(block.getShreddedObjectField(3, a)).isEmpty();
        assertThat(block.getShreddedObjectField(6, a)).contains(Variant.NULL_VALUE);
        assertThat(block.getShreddedObjectField(7, z)).contains(yes);
        assertThat(block.getShreddedObjectField(8, a)).isEmpty();
        assertVariants(
                block.getShreddedObjectFieldBlock(0),
                null,
                null,
                null,
                null,
                Variant.ofInt(1),
                Variant.ofString("x"),
                Variant.NULL_VALUE,
                Variant.ofInt(1),
                null,
                null); // the object has the field, but is not shredded

        assertThatThrownBy(() -> block.getShreddedObjectField(0, a))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Position is null");
        for (int position : new int[] {1, 2}) {
            assertThatThrownBy(() -> block.getShreddedObjectField(position, a))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Position %d is not a shredded object".formatted(position));
        }
        assertThatThrownBy(() -> block.getShreddedObjectField(10, a))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position 10 in block with 10 positions");
        assertThatThrownBy(() -> ((VariantBlock) createBlockBuilderWithValues(new Variant[] {onlyA}).build()).getShreddedObjectField(0, a))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Position 0 is not a shredded object");

        // The size is the sum of all columns, and zero for SQL null even though the row has metadata
        assertThat(block.getEstimatedDataSizeForStats(0)).isEqualTo(0);
        assertThat(block.getEstimatedDataSizeForStats(2)).isEqualTo(onlyA.metadata().toSlice().length() + Variant.ofInt(7).data().length());
        assertThat(block.getEstimatedDataSizeForStats(7)).isEqualTo(onlyZ.metadata().toSlice().length() + onlyZ.data().length() + Integer.BYTES);
        VariantBlock untypedField = shreddedRow(
                onlyZ.metadata().toSlice(),
                new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(z, UntypedSchema.INSTANCE)), false),
                new ObjectNode(1, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {new UntypedNode(untypedBlock(yes))}));
        assertThat(untypedField.getEstimatedDataSizeForStats(0)).isEqualTo(onlyZ.metadata().toSlice().length() + yes.data().length());

        // The added names can need wider offsets than the stored metadata
        Slice longName = utf8Slice("n".repeat(300));
        assertVariants(
                VariantBlock.createShredded(
                        1,
                        metadataBlock(onlyZ),
                        new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(longName, new PrimitiveSchema(INTEGER, true))), true),
                        new ObjectNode(1, Optional.of(untypedBlock(onlyZ)), Optional.empty(), new ShreddedVariantNode[] {new PrimitiveNode(Optional.empty(), createIntsBlock(1))}),
                        Optional.empty()),
                Variant.ofObject(ImmutableMap.of(longName, Variant.ofInt(1), z, yes)));
    }

    @Test
    void testShreddedFieldsShareNode()
    {
        // The names of the nested fields come from the schema, so the same columns can hold {"x": 1} and {"y": 1}
        Slice a = utf8Slice("a");
        Slice b = utf8Slice("b");
        Slice x = utf8Slice("x");
        Slice y = utf8Slice("y");
        PrimitiveSchema integerSchema = new PrimitiveSchema(INTEGER, false);
        ShreddedVariantNode nested = new ObjectNode(3, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {new PrimitiveNode(Optional.empty(), createIntsBlock(1, 2, 3))});
        VariantBlock block = VariantBlock.createShredded(
                3,
                RunLengthEncodedBlock.create(VARBINARY, Metadata.of(ImmutableList.of(a, b, x, y)).toSlice(), 3),
                new ObjectSchema(
                        ImmutableList.of(
                                new ObjectSchema.Field(a, new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(x, integerSchema)), false)),
                                new ObjectSchema.Field(b, new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(y, integerSchema)), false))),
                        false),
                new ObjectNode(3, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {nested, nested}),
                Optional.empty());

        // Reads all rows of one field before the other field, so ids are remembered when the schema changes
        assertSameFields(block);
        assertVariants(
                block,
                IntStream.rangeClosed(1, 3)
                        .mapToObj(value -> Variant.ofObject(ImmutableMap.of(
                                a, Variant.ofObject(ImmutableMap.of(x, Variant.ofInt(value))),
                                b, Variant.ofObject(ImmutableMap.of(y, Variant.ofInt(value))))))
                        .toArray(Variant[]::new));
    }

    @Test
    void testShreddedArray()
    {
        // [1, "x", null, null], where the last element has neither a typed nor an untyped value, then [], null and SQL null
        PrimitiveNode elements = new PrimitiveNode(
                Optional.of(untypedBlock(null, Variant.ofString("x"), Variant.NULL_VALUE, null)),
                createIntsBlock(1, null, null, null));
        VariantBlock block = VariantBlock.createShredded(
                4,
                metadataBlock(Variant.NULL_VALUE, Variant.NULL_VALUE, Variant.NULL_VALUE, Variant.NULL_VALUE),
                new ArraySchema(new PrimitiveSchema(INTEGER, true), false),
                new ArrayNode(4, Optional.empty(), Optional.of(bitmap(1, 1, 0, 0)), new int[] {0, 4, 4, 4, 4}, elements),
                Optional.of(bitmap(1, 1, 1, 0)));

        assertVariants(
                block,
                Variant.ofArray(ImmutableList.of(Variant.ofInt(1), Variant.ofString("x"), Variant.NULL_VALUE, Variant.NULL_VALUE)),
                Variant.EMPTY_ARRAY,
                Variant.NULL_VALUE,
                null);

        // An array with more than 255 elements has a larger heading
        assertVariants(
                VariantBlock.createShredded(
                        1,
                        metadataBlock(Variant.NULL_VALUE),
                        new ArraySchema(new PrimitiveSchema(INTEGER, true), false),
                        new ArrayNode(1, Optional.empty(), Optional.empty(), new int[] {0, 256}, new PrimitiveNode(Optional.empty(), RunLengthEncodedBlock.create(INTEGER, 1L, 256))),
                        Optional.empty()),
                Variant.ofArray(nCopies(256, Variant.ofInt(1))));

        assertThat(block.getShreddedArrayLength(0)).isEqualTo(4);
        assertThat(block.hasShreddedValue(1)).isTrue();
        assertThat(block.hasShreddedValue(2)).isFalse();

        // Reading one element follows the same rules
        assertThat(block.getShreddedArrayElement(0, 1)).isEqualTo(Variant.ofString("x"));
        assertThat(block.getShreddedArrayElement(0, 3)).isEqualTo(Variant.NULL_VALUE);
        assertThatThrownBy(() -> block.getShreddedArrayElement(0, 4))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> block.getShreddedArrayElement(2, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Position 2 is not a shredded array");
        assertThatThrownBy(() -> block.getShreddedArrayElement(3, 0))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Position is null");
        assertThatThrownBy(() -> block.getShreddedArrayElement(4, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid position 4 in block with 4 positions");
        assertThatThrownBy(() -> ((VariantBlock) createBlockBuilderWithValues(new Variant[] {Variant.EMPTY_ARRAY}).build()).getShreddedArrayElement(0, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Position 0 is not a shredded array");

        // The metadata, then the integer, the string and the Variant null
        int metadataLength = EMPTY_METADATA_SLICE.length();
        assertThat(block.getEstimatedDataSizeForStats(0)).isEqualTo(metadataLength + Integer.BYTES + 2 + 1);
        assertThat(block.getEstimatedDataSizeForStats(1)).isEqualTo(metadataLength);
    }

    @Test
    void testShreddedCopyHasOwnObjectNodes()
    {
        // [{"a": 1}], then a large string that the copy of the first row leaves behind
        Slice a = utf8Slice("a");
        Variant array = Variant.ofArray(ImmutableList.of(Variant.ofObject(ImmutableMap.of(a, Variant.ofInt(1)))));
        Variant largeString = Variant.ofString("x".repeat(1000));
        PrimitiveNode field = new PrimitiveNode(Optional.empty(), new IntArrayBlock(1, Optional.empty(), new int[] {1}));
        ObjectNode element = new ObjectNode(1, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {field});
        VariantBlock block = VariantBlock.createShredded(
                2,
                metadataBlock(array, largeString),
                new ArraySchema(new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(a, new PrimitiveSchema(INTEGER, false))), false), true),
                new ArrayNode(2, Optional.of(untypedBlock(null, largeString)), Optional.of(bitmap(1, 0)), new int[] {0, 1, 1}, element),
                Optional.empty());
        assertThat(block.getVariant(0)).isEqualTo(array);

        // The object nodes remember the metadata they were read with, so a copy shares only the columns
        VariantBlock region = block.copyRegion(0, 1);
        VariantBlock appended = block.copyWithAppendedNull();
        for (VariantBlock copy : List.of(region, appended)) {
            ObjectNode copiedElement = (ObjectNode) ((ArrayNode) copy.getShreddedRoot()).getElementNode();
            assertThat(copiedElement).isNotSameAs(element);
            assertThat(((PrimitiveNode) copiedElement.getFieldNode(0)).getTypedValues()).isSameAs(field.getTypedValues());
        }
        assertVariants(region, array);
        assertVariants(appended, array, largeString, null);
        assertThat(region.copyRegion(0, 1)).isSameAs(region);
    }

    @Test
    void testShreddedTypedValueEncoding()
    {
        // The start of the range does not fit in a long while it is being converted, but the result does
        long microsOfMinNanos = floorDiv(Long.MIN_VALUE, NANOSECONDS_PER_MICROSECOND);
        int picosOfMinMicro = floorMod(Long.MIN_VALUE, NANOSECONDS_PER_MICROSECOND) * PICOSECONDS_PER_NANOSECOND;
        assertThat(readTypedValue(TIMESTAMP_NANOS, new LongTimestamp(microsOfMinNanos, picosOfMinMicro)))
                .isEqualTo(Variant.ofTimestampNanosNtz(Long.MIN_VALUE));
        assertThatThrownBy(() -> readTypedValue(TIMESTAMP_NANOS, new LongTimestamp(microsOfMinNanos, picosOfMinMicro - PICOSECONDS_PER_NANOSECOND)))
                .isInstanceOf(ArithmeticException.class);
        long microsOfMaxNanos = floorDiv(Long.MAX_VALUE, NANOSECONDS_PER_MICROSECOND);
        int picosOfMaxMicro = floorMod(Long.MAX_VALUE, NANOSECONDS_PER_MICROSECOND) * PICOSECONDS_PER_NANOSECOND;
        assertThat(readTypedValue(TIMESTAMP_NANOS, new LongTimestamp(microsOfMaxNanos, picosOfMaxMicro)))
                .isEqualTo(Variant.ofTimestampNanosNtz(Long.MAX_VALUE));
        assertThatThrownBy(() -> readTypedValue(TIMESTAMP_NANOS, new LongTimestamp(microsOfMaxNanos, picosOfMaxMicro + PICOSECONDS_PER_NANOSECOND)))
                .isInstanceOf(ArithmeticException.class);

        long millisOfMinNanos = floorDiv(Long.MIN_VALUE, NANOSECONDS_PER_MILLISECOND);
        int picosOfMinMilli = floorMod(Long.MIN_VALUE, NANOSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_NANOSECOND;
        assertThat(readTypedValue(TIMESTAMP_TZ_NANOS, fromEpochMillisAndFraction(millisOfMinNanos, picosOfMinMilli, UTC_KEY)))
                .isEqualTo(Variant.ofTimestampNanosUtc(Long.MIN_VALUE));
        assertThatThrownBy(() -> readTypedValue(TIMESTAMP_TZ_NANOS, fromEpochMillisAndFraction(millisOfMinNanos, picosOfMinMilli - PICOSECONDS_PER_NANOSECOND, UTC_KEY)))
                .isInstanceOf(ArithmeticException.class);
        long millisOfMaxNanos = floorDiv(Long.MAX_VALUE, NANOSECONDS_PER_MILLISECOND);
        int picosOfMaxMilli = floorMod(Long.MAX_VALUE, NANOSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_NANOSECOND;
        assertThat(readTypedValue(TIMESTAMP_TZ_NANOS, fromEpochMillisAndFraction(millisOfMaxNanos, picosOfMaxMilli, UTC_KEY)))
                .isEqualTo(Variant.ofTimestampNanosUtc(Long.MAX_VALUE));
        assertThatThrownBy(() -> readTypedValue(TIMESTAMP_TZ_NANOS, fromEpochMillisAndFraction(millisOfMaxNanos, picosOfMaxMilli + PICOSECONDS_PER_NANOSECOND, UTC_KEY)))
                .isInstanceOf(ArithmeticException.class);

        // All microseconds with time zone fit, because a block only has 52 bits for the milliseconds
        long minPackedMillis = unpackMillisUtc(Long.MIN_VALUE);
        long maxPackedMillis = unpackMillisUtc(Long.MAX_VALUE);
        assertThat(readTypedValue(TIMESTAMP_TZ_MICROS, fromEpochMillisAndFraction(minPackedMillis, 0, UTC_KEY)))
                .isEqualTo(Variant.ofTimestampMicrosUtc(minPackedMillis * MICROSECONDS_PER_MILLISECOND));
        assertThat(readTypedValue(TIMESTAMP_TZ_MICROS, fromEpochMillisAndFraction(maxPackedMillis, 999 * PICOSECONDS_PER_MICROSECOND, UTC_KEY)))
                .isEqualTo(Variant.ofTimestampMicrosUtc(maxPackedMillis * MICROSECONDS_PER_MILLISECOND + 999));

        // The width of a decimal comes from the precision of the column, even if the value would fit in fewer bytes
        Variant longDecimal = readTypedValue(createDecimalType(18, 2), 150L);
        assertThat(longDecimal.primitiveType()).isEqualTo(PrimitiveType.DECIMAL8);
        assertThat(longDecimal.getDecimal()).isEqualTo(new BigDecimal("1.50"));
        Variant int128Decimal = readTypedValue(createDecimalType(38, 2), Int128.valueOf(150));
        assertThat(int128Decimal.primitiveType()).isEqualTo(PrimitiveType.DECIMAL16);
        assertThat(int128Decimal.getDecimal()).isEqualTo(new BigDecimal("1.50"));
    }

    private static Variant readTypedValue(Type type, Object value)
    {
        return shreddedRow(EMPTY_METADATA_SLICE, new PrimitiveSchema(type, true), new PrimitiveNode(Optional.empty(), RunLengthEncodedBlock.create(type, value, 1))).getVariant(0);
    }

    @Test
    void testShreddedMalformedUntypedValue()
    {
        Slice a = utf8Slice("a");
        Slice b = utf8Slice("b");
        Slice metadata = Metadata.of(ImmutableList.of(a, b, utf8Slice("c"))).toSlice();
        PrimitiveSchema integerSchema = new PrimitiveSchema(INTEGER, true);
        ObjectSchema objectSchema = new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(a, integerSchema), new ObjectSchema.Field(b, integerSchema)), true);
        PrimitiveNode sibling = new PrimitiveNode(Optional.empty(), createIntsBlock(7));

        Slice truncatedObject = Slices.wrappedBuffer(Header.objectHeader(1, 1, false));
        Slice truncatedEmptyObject = Slices.wrappedBuffer(Header.objectHeader(1, 1, false), (byte) 0);
        // {"a": ""}, where the end offset of the values is 10 instead of 1
        Slice objectTruncatedValues = Slices.wrappedBuffer(
                Header.objectHeader(1, 1, false),
                (byte) 1,
                (byte) 0,
                (byte) 0,
                (byte) 10,
                Header.shortStringHeader(0));
        // An object that claims a number of fields that would not fit in memory
        Slice hugeObject = Slices.allocate(8);
        hugeObject.setByte(0, Header.objectHeader(1, 1, true));
        hugeObject.setInt(1, 1_500_000_000);

        // An untyped value that ends early must not continue into its sibling
        for (Slice truncatedValue : List.of(
                Slices.EMPTY_SLICE,
                Slices.wrappedBuffer(Header.primitiveHeader(PrimitiveType.DATE)),
                Slices.wrappedBuffer(Header.arrayHeader(1, false)),
                Slices.wrappedBuffer(Header.arrayHeader(1, false), (byte) 1),
                truncatedObject,
                truncatedEmptyObject,
                objectTruncatedValues,
                hugeObject)) {
            PrimitiveNode truncatedNode = new PrimitiveNode(Optional.of(RunLengthEncodedBlock.create(VARBINARY, truncatedValue, 1)), createIntsBlock((Integer) null));
            VariantBlock objectBlock = shreddedRow(metadata, objectSchema, new ObjectNode(1, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {truncatedNode, sibling}));
            assertMalformed(() -> objectBlock.getVariant(0));
            assertMalformed(objectBlock::getValues);
            assertMalformed(() -> objectBlock.getShreddedObjectField(0, a));
            assertThat(objectBlock.getShreddedObjectField(0, b)).contains(Variant.ofInt(7));
            // The value is only checked when it is read
            assertThat(objectBlock.getShreddedObjectFieldBlock(0).isNull(0)).isFalse();

            VariantBlock arrayBlock = shreddedRow(metadata, new ArraySchema(integerSchema, true), new ArrayNode(1, Optional.empty(), Optional.empty(), new int[] {0, 1}, truncatedNode));
            assertMalformed(() -> arrayBlock.getVariant(0));
        }

        // The residual object {"a": <short string of 6 bytes>, "c": "y"}, where the value of "a" has only one byte
        Slice residualTruncatedField = Slices.wrappedBuffer(
                Header.objectHeader(1, 1, false),
                (byte) 2,
                (byte) 0,
                (byte) 2,
                (byte) 0,
                (byte) 1,
                (byte) 3,
                Header.shortStringHeader(6),
                Header.shortStringHeader(1),
                (byte) 'y');
        ObjectSchema onlyB = new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(b, integerSchema)), true);
        // Bytes after the object must not complete its last field
        Slice residualTruncatedLastField = Slices.wrappedBuffer(
                Header.objectHeader(1, 1, false),
                (byte) 1,
                (byte) 0,
                (byte) 0,
                (byte) 1,
                Header.shortStringHeader(6),
                (byte) 'e',
                (byte) 'x',
                (byte) 't',
                (byte) 'r',
                (byte) 'a',
                (byte) '!');
        for (Slice truncatedResidual : List.of(truncatedObject, truncatedEmptyObject, objectTruncatedValues, hugeObject, residualTruncatedField, residualTruncatedLastField)) {
            VariantBlock objectBlock = shreddedRow(metadata, onlyB, new ObjectNode(1, Optional.of(RunLengthEncodedBlock.create(VARBINARY, truncatedResidual, 1)), Optional.empty(), new ShreddedVariantNode[] {sibling}));
            assertMalformed(() -> objectBlock.getVariant(0));
            assertMalformed(() -> objectBlock.getShreddedObjectField(0, a));
        }

        // Bytes after a complete value are ignored
        PrimitiveNode trailingBytes = new PrimitiveNode(Optional.of(RunLengthEncodedBlock.create(VARBINARY, Slices.wrappedBuffer(Header.shortStringHeader(1), (byte) 'x', (byte) 99), 1)), createIntsBlock((Integer) null));
        assertThat(shreddedRow(metadata, objectSchema, new ObjectNode(1, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {trailingBytes, sibling})).getVariant(0).toObject())
                .isEqualTo(ImmutableMap.of("a", "x", "b", 7));
    }

    private static VariantBlock shreddedRow(Slice metadata, VariantShreddingSchema schema, ShreddedVariantNode root)
    {
        return VariantBlock.createShredded(1, RunLengthEncodedBlock.create(VARBINARY, metadata, 1), schema, root, Optional.empty());
    }

    private static void assertMalformed(ThrowingCallable read)
    {
        assertThatThrownBy(read).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testCreateShreddedRejectsInconsistentColumns()
    {
        Slice a = utf8Slice("a");
        Block one = untypedBlock(Variant.ofInt(1));
        PrimitiveSchema integerSchema = new PrimitiveSchema(INTEGER, true);
        PrimitiveNode typedOne = new PrimitiveNode(Optional.empty(), createIntsBlock(1));
        ObjectSchema objectSchema = new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(a, integerSchema)), true);
        ArraySchema arraySchema = new ArraySchema(integerSchema, true);

        for (Type type : List.of(createVarcharType(10), createTimeType(3), TIMESTAMP_MILLIS, TIMESTAMP_TZ_MILLIS)) {
            assertThatThrownBy(() -> new PrimitiveSchema(type, true))
                    .hasMessage("Variant values cannot be shredded as " + type);
        }
        assertThatThrownBy(() -> new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(a, integerSchema), new ObjectSchema.Field(a, arraySchema)), true))
                .hasMessage("Duplicate field name: a");
        assertThatThrownBy(() -> new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("b"), integerSchema), new ObjectSchema.Field(a, integerSchema)), true))
                .hasMessage("Fields are not sorted by name: b is before a");

        // The nodes must have the shape of the schema
        assertShreddedRejected("The root of a shredded variant must have typed values", UntypedSchema.INSTANCE, new UntypedNode(one));
        assertShreddedRejected("Expected PrimitiveSchema, but schema is " + arraySchema, arraySchema, typedOne);
        assertShreddedRejected("Expected 1 field nodes, but found 0", objectSchema, new ObjectNode(1, Optional.empty(), Optional.empty(), new ShreddedVariantNode[0]));

        // The columns must have the block type that reading a row expects
        assertShreddedRejected("Typed values have block type LongArrayBlock, but expected IntArrayBlock", integerSchema, new PrimitiveNode(Optional.empty(), RunLengthEncodedBlock.create(BIGINT, 1L, 1)));
        assertShreddedRejected("Untyped values have block type IntArrayBlock, but expected VariableWidthBlock", integerSchema, new PrimitiveNode(Optional.of(createIntsBlock(1)), createIntsBlock((Integer) null)));
        assertThatThrownBy(() -> VariantBlock.createShredded(1, createIntsBlock(1), integerSchema, typedOne, Optional.empty()))
                .hasMessage("Metadata has block type IntArrayBlock, but expected VariableWidthBlock");

        // Only an object may have both a typed and an untyped value, and then the untyped value must be an object too
        assertShreddedRejected("Untyped values are not allowed by schema " + new PrimitiveSchema(INTEGER, false), new PrimitiveSchema(INTEGER, false), new PrimitiveNode(Optional.of(one), createIntsBlock((Integer) null)));
        assertShreddedRejected("Only an object may have both a typed value and an untyped object: position 0", integerSchema, new PrimitiveNode(Optional.of(one), createIntsBlock(1)));
        assertShreddedRejected("Only an object may have both a typed value and an untyped object: position 0", objectSchema, new ObjectNode(1, Optional.of(one), Optional.empty(), new ShreddedVariantNode[] {typedOne}));

        // Everything below a missing value is missing
        assertShreddedRejected("Typed value must be null when the parent has no value: position 0", objectSchema, new ObjectNode(1, Optional.empty(), Optional.of(bitmap(0)), new ShreddedVariantNode[] {typedOne}));
        assertShreddedRejected("Typed value must be null when the parent has no value: position 64", objectSchema, new ObjectNode(65, Optional.empty(), Optional.of(new long[] {-1, 0}), new ShreddedVariantNode[] {new PrimitiveNode(Optional.empty(), createIntsBlock(nCopies(65, 1)))}));
        assertShreddedRejected(
                "Untyped value must be null when the parent has no value: position 0",
                objectSchema,
                new ObjectNode(1, Optional.empty(), Optional.of(bitmap(0)), new ShreddedVariantNode[] {new PrimitiveNode(Optional.of(one), createIntsBlock((Integer) null))}));
        assertShreddedRejected(
                "Object must be missing when the parent has no value: position 0",
                new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(a, objectSchema)), true),
                new ObjectNode(1, Optional.empty(), Optional.of(bitmap(0)), new ShreddedVariantNode[] {new ObjectNode(1, Optional.empty(), Optional.of(bitmap(1)), new ShreddedVariantNode[] {typedOne})}));
        assertShreddedRejected(
                "Array must be missing when the parent has no value: position 0",
                new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(a, arraySchema)), true),
                new ObjectNode(1, Optional.empty(), Optional.of(bitmap(0)), new ShreddedVariantNode[] {new ArrayNode(1, Optional.empty(), Optional.of(bitmap(1)), new int[] {0, 1}, typedOne)}));
        assertShreddedRejected("A missing array must have no elements: position 0", arraySchema, new ArrayNode(1, Optional.empty(), Optional.of(bitmap(0)), new int[] {0, 1}, typedOne));
        assertShreddedRejected("Offsets are not ascending: position 1", arraySchema, new ArrayNode(3, Optional.empty(), Optional.empty(), new int[] {0, Integer.MAX_VALUE, -2, 1}, typedOne));

        assertThatThrownBy(() -> VariantBlock.createShredded(1, metadataBlock(Variant.NULL_VALUE), integerSchema, typedOne, Optional.of(bitmap(0))))
                .hasMessage("Typed value must be null when the parent has no value: position 0");
        assertThatThrownBy(() -> VariantBlock.createShredded(1, untypedBlock((Variant) null), integerSchema, typedOne, Optional.empty()))
                .hasMessage("Metadata for non-null variant must not be null: position 0");
    }

    @Test
    void testObjectSchemaEquality()
    {
        // Readers of the columns keep a plan for a schema, and blocks from an exchange have their own instance of it
        ObjectSchema schema = new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("a"), new PrimitiveSchema(INTEGER, true))), true);
        ObjectSchema same = new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("a"), new PrimitiveSchema(INTEGER, true))), true);
        assertThat(same).isEqualTo(schema).hasSameHashCodeAs(schema);
        assertThat(new ObjectSchema(schema.fields(), false)).isNotEqualTo(schema);
        assertThat(new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("b"), new PrimitiveSchema(INTEGER, true))), true)).isNotEqualTo(schema);
    }

    private static void assertShreddedRejected(String expectedMessage, VariantShreddingSchema schema, ShreddedVariantNode root)
    {
        Block metadata = RunLengthEncodedBlock.create(VARBINARY, EMPTY_METADATA_SLICE, root.getPositionCount());
        assertThatThrownBy(() -> VariantBlock.createShredded(root.getPositionCount(), metadata, schema, root, Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(expectedMessage);
    }

    @Test
    void testShreddedRetainedSize()
    {
        List<Variant> values = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            values.add(Variant.ofObject(ImmutableMap.of(
                    utf8Slice("id"), Variant.ofInt(i),
                    utf8Slice("tags"), Variant.ofArray(ImmutableList.of(Variant.ofInt(i), Variant.ofString("item"))))));
        }
        ObjectSchema schema = new ObjectSchema(
                ImmutableList.of(
                        new ObjectSchema.Field(utf8Slice("id"), new PrimitiveSchema(INTEGER, true)),
                        new ObjectSchema.Field(utf8Slice("tags"), new ArraySchema(new PrimitiveSchema(INTEGER, true), true))),
                true);
        VariantBlock block = shred(values, schema, true);
        assertRetainedSizeIsSumOfParts(block);
        assertRetainedSizeIsSumOfParts(block.getRegion(10, 50));
        assertRetainedSizeIsSumOfParts(block.getRegion(0, 0));

        long coldRetainedSize = block.getRetainedSizeInBytes();
        VariantBlock region = block.getRegion(10, 50);
        assertThat(region.getRetainedSizeInBytes()).isEqualTo(coldRetainedSize);

        // Converting a block while it is tracked must not change the size that is released with it
        for (VariantBlock tracked : List.of(block, region)) {
            BlockBigArray bigArray = new BlockBigArray();
            bigArray.ensureCapacity(1);
            long initialSize = bigArray.sizeOf();
            bigArray.set(0, tracked);
            assertThat(tracked.getValues().getPositionCount()).isEqualTo(tracked.getPositionCount());
            bigArray.set(0, null);
            assertThat(bigArray.sizeOf()).isEqualTo(initialSize);
            assertThat(tracked.getRetainedSizeInBytes()).isGreaterThanOrEqualTo(coldRetainedSize + tracked.getValues().getRetainedSizeInBytes());
        }

        // The columns of a region are views, so they do not add the data that they share
        VariantBlock singleRow = block.getRegion(0, 1);
        assertThat(singleRow.getShreddedRoot().getPositionCount()).isEqualTo(1);
        assertThat(singleRow.getRetainedSizeInBytes()).isBetween(coldRetainedSize + 1, coldRetainedSize + 1000);

        // The added names need a new metadata column
        VariantBlock incompleteMetadata = shred(values, schema, false);
        long incompleteRetainedSize = incompleteMetadata.getRetainedSizeInBytes();
        assertThat(incompleteMetadata.getMetadata()).isNotSameAs(incompleteMetadata.getShreddedMetadata());
        assertThat(incompleteMetadata.getRetainedSizeInBytes())
                .isGreaterThanOrEqualTo(incompleteRetainedSize + incompleteMetadata.getMetadata().getRetainedSizeInBytes() + incompleteMetadata.getValues().getRetainedSizeInBytes());

        // Regions share everything but their instance, which must be counted once
        BlockBigArray bigArray = new BlockBigArray();
        bigArray.ensureCapacity(100);
        long initialSize = bigArray.sizeOf();
        bigArray.set(0, block.getRegion(0, 1));
        long sizeWithOneRegion = bigArray.sizeOf();
        for (int i = 1; i < 100; i++) {
            bigArray.set(i, block.getRegion(i, 1));
        }
        assertThat(bigArray.sizeOf() - sizeWithOneRegion).isEqualTo(99L * instanceSize(VariantBlock.class));
        for (int i = 0; i < 100; i++) {
            bigArray.set(i, null);
        }
        assertThat(bigArray.sizeOf()).isEqualTo(initialSize);

        // A field without a typed column shares the metadata and values of the block, although it is not shredded itself
        VariantBlock untypedTags = shred(values, new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("tags"), UntypedSchema.INSTANCE)), true), true);
        VariantBlock tags = untypedTags.getShreddedObjectFieldBlock(0);
        assertThat(tags.isShredded()).isFalse();
        for (int firstCleared = 0; firstCleared < 2; firstCleared++) {
            bigArray.set(0, untypedTags);
            bigArray.set(1, tags);
            bigArray.set(firstCleared, null);
            bigArray.set(1 - firstCleared, null);
            assertThat(bigArray.sizeOf()).isEqualTo(initialSize);
        }
    }

    private static void assertRetainedSizeIsSumOfParts(VariantBlock block)
    {
        AtomicLong size = new AtomicLong();
        block.retainedBytesForEachPart((_, partSize) -> size.addAndGet(partSize));
        assertThat(size.get()).isEqualTo(block.getRetainedSizeInBytes());
    }

    private static void assertVariants(VariantBlock block, Variant... expected)
    {
        VariantBlock expectedBlock = (VariantBlock) createBlockBuilderWithValues(expected).build();
        assertSameVariants(block, expectedBlock, false);

        // The binary form can be used to create an equal block, even if null rows have metadata
        VariantBlock binaryBlock = VariantBlock.create(block.getPositionCount(), block.getMetadata(), block.getValues(), Optional.ofNullable(block.getRawValueIsValid()));
        assertSameVariants(binaryBlock, expectedBlock, false);
    }

    private static Block metadataBlock(Variant... rows)
    {
        BlockBuilder blockBuilder = VARBINARY.createBlockBuilder(null, rows.length);
        for (Variant row : rows) {
            VARBINARY.writeSlice(blockBuilder, row.metadata().toSlice());
        }
        return blockBuilder.build();
    }

    private static Block untypedBlock(Variant... values)
    {
        BlockBuilder blockBuilder = VARBINARY.createBlockBuilder(null, values.length);
        for (Variant value : values) {
            writeNativeValue(VARBINARY, blockBuilder, value == null ? null : value.data());
        }
        return blockBuilder.build();
    }

    private static long[] bitmap(int... bits)
    {
        long[] words = new long[Bitmap.wordsForBits(bits.length)];
        for (int i = 0; i < bits.length; i++) {
            if (bits[i] == 1) {
                Bitmap.set(words, 0, i);
            }
        }
        return words;
    }

    private void assertFixedWithValues(Variant[] expectedValues)
    {
        Block block = createBlockBuilderWithValues(expectedValues).build();
        assertBlock(block, expectedValues);
    }

    private static BlockBuilder createBlockBuilderWithValues(Variant[] expectedValues)
    {
        VariantBlockBuilder blockBuilder = new VariantBlockBuilder(null, expectedValues.length);
        writeValues(expectedValues, blockBuilder);
        return blockBuilder;
    }

    private static void writeValues(Variant[] expectedValues, VariantBlockBuilder blockBuilder)
    {
        for (Variant expectedValue : expectedValues) {
            if (expectedValue == null) {
                blockBuilder.appendNull();
            }
            else {
                blockBuilder.writeEntry(expectedValue);
            }
        }
    }

    private static Variant[] createTestValue(int positionCount)
    {
        Variant[] expectedValues = new Variant[positionCount];
        Random random = new Random(0);
        for (int position = 0; position < positionCount; position++) {
            int value = random.nextInt();
            expectedValues[position] = switch (position % 3) {
                case 0 -> Variant.ofInt(value);
                case 1 -> Variant.ofObject(ImmutableMap.of(utf8Slice("value"), Variant.ofInt(value)));
                default -> Variant.ofArray(ImmutableList.of(Variant.ofInt(value), Variant.ofString("item")));
            };
        }
        return expectedValues;
    }

    @Override
    protected <T> void assertPositionValue(Block block, int position, T expectedValue)
    {
        if (expectedValue == null) {
            assertThat(block.isNull(position)).isTrue();
            return;
        }

        VariantBlock variantBlock = (VariantBlock) block;
        Variant variant = variantBlock.getVariant(position);
        assertThat(variant).isEqualTo(expectedValue);
    }
}
