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
package io.trino.sql.gen.variant;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.TestingSourcePage;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ArrayNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.ShreddedVariantNode.UntypedNode;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantBlockBuilder;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.ShreddedVariantTesting.FIELD_NAMES;
import static io.trino.block.ShreddedVariantTesting.PRIMITIVE_TYPES;
import static io.trino.block.ShreddedVariantTesting.randomShreddingSchema;
import static io.trino.block.ShreddedVariantTesting.randomVariant;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.spi.function.OperatorType.SUBSCRIPT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.sql.gen.variant.ShreddedVariantConversions.isExactCast;
import static io.trino.sql.gen.variant.ShreddedVariantConversions.isNarrowingIntegerCast;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.type.JsonType.JSON;

/// Generates expressions that read fields of variant columns, and pages with the columns in shredded and unshredded form.
public final class VariantExpressionTesting
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    public static final List<Type> CAST_TYPES = ImmutableList.<Type>builder()
            .addAll(PRIMITIVE_TYPES)
            .add(createDecimalType(12, 2))
            .add(JSON)
            .build();

    private VariantExpressionTesting() {}

    public static VariantShreddingSchema randomSchemaMostlyObject(Random random)
    {
        while (true) {
            VariantShreddingSchema schema = randomShreddingSchema(random, 3);
            if (schema instanceof ObjectSchema || random.nextInt(4) == 0) {
                return schema;
            }
        }
    }

    /// @param castType a type that some values of the field can be cast to
    public record Path(Expression expression, Type castType) {}

    public static Path randomPath(Random random, Reference column, VariantShreddingSchema schema)
    {
        Expression expression = column;
        for (int depth = 0; depth < 3; depth++) {
            if (schema instanceof ObjectSchema objectSchema && !objectSchema.fields().isEmpty() && random.nextInt(8) != 0) {
                ObjectSchema.Field field = objectSchema.fields().get(random.nextInt(objectSchema.fields().size()));
                expression = field(expression, field.name());
                schema = field.schema();
            }
            else if (random.nextInt(4) == 0) {
                expression = field(expression, FIELD_NAMES.get(random.nextInt(FIELD_NAMES.size())));
                schema = UntypedSchema.INSTANCE;
            }
        }
        if (schema instanceof PrimitiveSchema(Type shreddedType, _)) {
            List<Type> columnTypes = CAST_TYPES.stream()
                    .filter(type -> isExactCast(shreddedType, type) || isNarrowingIntegerCast(shreddedType, type))
                    .collect(toImmutableList());
            if (random.nextInt(4) != 0) {
                return new Path(expression, columnTypes.get(random.nextInt(columnTypes.size())));
            }
        }
        return new Path(expression, random.nextBoolean() ? JSON : CAST_TYPES.get(random.nextInt(CAST_TYPES.size())));
    }

    public static Expression field(Expression variant, Slice name)
    {
        return call(FUNCTIONS.resolveOperator(SUBSCRIPT, ImmutableList.of(VARIANT, VARCHAR)), variant, new Constant(VARCHAR, name));
    }

    public static Expression field(Expression variant, String name)
    {
        return field(variant, utf8Slice(name));
    }

    public record TestingColumn(Block shredded, Block unshredded) {}

    public static TestingColumn randomColumn(Random random, VariantShreddingSchema schema, int positionCount)
    {
        // The rows of a page can start in the middle of the columns
        int offset = random.nextInt(3) == 0 ? random.nextInt(1, 100) : 0;
        List<Variant> values = new ArrayList<>();
        for (int position = 0; position < offset + positionCount; position++) {
            values.add(random.nextInt(8) == 0 ? null : randomVariant(random, schema));
        }
        if (random.nextInt(8) == 0) {
            values = Collections.nCopies(offset + positionCount, values.getFirst());
        }
        Block unshredded = unshredded(values).getRegion(offset, positionCount);
        Block shredded = random.nextInt(8) == 0 ? unshredded : encodeColumns(random, shred(values, schema, random.nextBoolean())).getRegion(offset, positionCount);
        return switch (random.nextInt(6)) {
            case 0 -> {
                int[] ids = random.ints(positionCount, 0, positionCount).toArray();
                yield new TestingColumn(DictionaryBlock.create(positionCount, shredded, ids), DictionaryBlock.create(positionCount, unshredded, ids));
            }
            case 1 -> {
                int position = random.nextInt(positionCount);
                yield new TestingColumn(
                        RunLengthEncodedBlock.create(shredded.getSingleValueBlock(position), positionCount),
                        RunLengthEncodedBlock.create(unshredded.getSingleValueBlock(position), positionCount));
            }
            // The same schema as another instance
            case 2 -> new TestingColumn(copyViaExchange(shredded), unshredded);
            default -> new TestingColumn(shredded, unshredded);
        };
    }

    /// Returns the same block with other encodings of the columns, and without bitmaps that are not needed.
    private static VariantBlock encodeColumns(Random random, VariantBlock block)
    {
        long[] valueIsValid = block.getRawValueIsValid();
        return VariantBlock.createShredded(
                block.getPositionCount(),
                block.getShreddedMetadata(),
                block.getShreddingSchema(),
                encodeColumns(random, block.getShreddingSchema(), block.getShreddedRoot(), position -> valueIsValid == null || Bitmap.isSet(valueIsValid, 0, position)),
                Optional.ofNullable(valueIsValid));
    }

    private static ShreddedVariantNode encodeColumns(Random random, VariantShreddingSchema schema, ShreddedVariantNode node, IntPredicate parentHasValue)
    {
        int positionCount = node.getPositionCount();
        return switch (node) {
            case UntypedNode untypedNode -> new UntypedNode(encode(random, VARBINARY, untypedNode.getUntypedValues()));
            case PrimitiveNode primitiveNode -> new PrimitiveNode(encodeUntypedValues(random, node), encode(random, ((PrimitiveSchema) schema).typedValueType(), primitiveNode.getTypedValues()));
            case ObjectNode objectNode -> {
                ShreddedVariantNode[] fieldNodes = IntStream.range(0, objectNode.getFieldCount())
                        .mapToObj(field -> encodeColumns(random, ((ObjectSchema) schema).fields().get(field).schema(), objectNode.getFieldNode(field), objectNode::hasTypedValue))
                        .toArray(ShreddedVariantNode[]::new);
                // The bitmap is not needed if every position whose parent has a value is an object
                boolean needsBitmap = IntStream.range(0, positionCount).filter(parentHasValue).anyMatch(position -> !objectNode.hasTypedValue(position));
                Optional<long[]> objectIsPresent = Optional.ofNullable(objectNode.getRawObjectIsPresent()).filter(_ -> needsBitmap || random.nextBoolean());
                yield new ObjectNode(positionCount, encodeUntypedValues(random, node), objectIsPresent, fieldNodes);
            }
            case ArrayNode _ -> node;
        };
    }

    private static Optional<Block> encodeUntypedValues(Random random, ShreddedVariantNode node)
    {
        if (node.getUntypedValues() == null && node.getPositionCount() > 0 && random.nextBoolean()) {
            return Optional.of(RunLengthEncodedBlock.create(VARBINARY, null, node.getPositionCount()));
        }
        return Optional.ofNullable(node.getUntypedValues()).map(untypedValues -> encode(random, VARBINARY, untypedValues));
    }

    private static Block encode(Random random, Type type, Block block)
    {
        int positionCount = block.getPositionCount();
        if (positionCount == 0 || random.nextBoolean()) {
            return block;
        }
        Object firstValue = type.getObjectValue(block, 0);
        if (IntStream.range(1, positionCount).allMatch(position -> Objects.equals(type.getObjectValue(block, position), firstValue))) {
            return RunLengthEncodedBlock.create(block.getSingleValueBlock(0), positionCount);
        }
        int[] reversed = IntStream.range(0, positionCount).map(position -> positionCount - 1 - position).toArray();
        return DictionaryBlock.create(positionCount, block.copyPositions(reversed, 0, positionCount), reversed);
    }

    public static Block unshredded(List<Variant> values)
    {
        VariantBlockBuilder builder = new VariantBlockBuilder(null, values.size());
        for (Variant value : values) {
            if (value == null) {
                builder.appendNull();
            }
            else {
                builder.writeEntry(value);
            }
        }
        return builder.build();
    }

    public static Block copyViaExchange(Block block)
    {
        DynamicSliceOutput output = new DynamicSliceOutput(1024);
        TESTING_BLOCK_ENCODING_SERDE.writeBlock(output, block);
        return TESTING_BLOCK_ENCODING_SERDE.readBlock(output.slice().getInput());
    }

    /// Returns rows where `v['a']` is a value of the BIGINT column, or missing where it is null.
    public static VariantBlock createIntegersBlock(Block typedValues)
    {
        int positionCount = typedValues.getPositionCount();
        return VariantBlock.createShredded(
                positionCount,
                RunLengthEncodedBlock.create(VARBINARY, Metadata.of(ImmutableList.of(utf8Slice("a"))).toSlice(), positionCount),
                new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("a"), new PrimitiveSchema(BIGINT, true))), true),
                new ObjectNode(positionCount, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {new PrimitiveNode(Optional.empty(), typedValues)}),
                Optional.empty());
    }

    /// Returns columns of ten rows where `v['a']` is 1, except in one row where it is 7. That value is in the shredded column of
    /// the first column, but not of the second one.
    public static List<Block> columnsWithOneSeven()
    {
        ObjectSchema schema = new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("a"), new PrimitiveSchema(BIGINT, true))), true);
        return Stream.of(Variant.ofLong(7), Variant.ofInt(7))
                .map(seven -> shred(
                        IntStream.range(0, 10)
                                .mapToObj(position -> Variant.ofObject(ImmutableMap.of(utf8Slice("a"), position == 3 ? seven : Variant.ofLong(1))))
                                .collect(toImmutableList()),
                        schema,
                        true))
                .collect(toImmutableList());
    }

    /// Fails to load one of its columns the first time. A later load succeeds, like that of a page source which continues with the
    /// data after a failure.
    public static final class FailingSourcePage
            extends TestingSourcePage
    {
        private final int failingChannel;
        private int loads;

        public FailingSourcePage(int failingChannel, int positionCount, Block... blocks)
        {
            super(positionCount, blocks);
            this.failingChannel = failingChannel;
        }

        @Override
        public Block getBlock(int channel)
        {
            if (channel == failingChannel) {
                loads++;
                if (loads == 1) {
                    throw new IllegalStateException("Failed to load column");
                }
            }
            return super.getBlock(channel);
        }

        /// Returns how often the column was loaded.
        public int loads()
        {
            return loads;
        }
    }

    public static SelectedPositions toList(int[] positions)
    {
        return positionsList(positions, 0, positions.length);
    }

    /// Returns what must be equal for two evaluations that fail with the same error.
    public static String describeFailure(RuntimeException exception)
    {
        String errorCode = exception instanceof TrinoException trinoException ? trinoException.getErrorCode().toString() : exception.getClass().getName();
        return errorCode + ": " + exception.getMessage();
    }
}
