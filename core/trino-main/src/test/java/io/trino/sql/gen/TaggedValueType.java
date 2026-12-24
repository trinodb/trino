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
package io.trino.sql.gen;

import io.airlift.slice.XxHash64;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BlockBuilderStatus;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.LongArrayBlockBuilder;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.type.AbstractLongType;
import io.trino.spi.type.AbstractType;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeOperatorDeclaration;
import io.trino.spi.type.TypeOperators;

import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.function.OperatorType.READ_VALUE;
import static io.trino.spi.function.OperatorType.XX_HASH_64;
import static io.trino.spi.type.TypeOperatorDeclaration.extractOperatorDeclaration;
import static java.lang.invoke.MethodHandles.lookup;

/**
 * Test type whose Java {@link Object#equals} ignores metadata ({@code tag}) that SQL equality
 * compares, modeling types such as {@code GEOMETRY} differing in SRID or Z.
 */
public final class TaggedValueType
        extends AbstractType
        implements FixedWidthType
{
    private static final TypeOperatorDeclaration TYPE_OPERATOR_DECLARATION = extractOperatorDeclaration(TaggedValueType.class, lookup(), TaggedValue.class);

    public TaggedValueType()
    {
        super(new TypeDescriptor("tagged_value"), TaggedValue.class, LongArrayBlock.class);
    }

    @Override
    public int getFixedSize()
    {
        return Long.BYTES;
    }

    @Override
    public int getFlatFixedSize()
    {
        return Long.BYTES;
    }

    @Override
    public boolean isComparable()
    {
        return true;
    }

    @Override
    public TypeOperatorDeclaration getTypeOperatorDeclaration(TypeOperators typeOperators)
    {
        return TYPE_OPERATOR_DECLARATION;
    }

    @Override
    public Object getObjectValue(Block block, int position)
    {
        if (block.isNull(position)) {
            return null;
        }
        return getObject(block, position);
    }

    @Override
    public Object getObject(Block block, int position)
    {
        return read((LongArrayBlock) block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
    }

    @Override
    public void writeObject(BlockBuilder blockBuilder, Object value)
    {
        TaggedValue tagged = (TaggedValue) value;
        ((LongArrayBlockBuilder) blockBuilder).writeLong((((long) tagged.payload()) << 32) | (tagged.tag() & 0xFFFF_FFFFL));
    }

    @Override
    public BlockBuilder createBlockBuilder(BlockBuilderStatus blockBuilderStatus, int expectedEntries)
    {
        return new LongArrayBlockBuilder(blockBuilderStatus, expectedEntries);
    }

    @Override
    public BlockBuilder createFixedSizeBlockBuilder(int positionCount)
    {
        return new LongArrayBlockBuilder(null, positionCount);
    }

    @ScalarOperator(READ_VALUE)
    private static TaggedValue read(@BlockPosition LongArrayBlock block, @BlockIndex int position)
    {
        long packed = block.getLong(position);
        return new TaggedValue((int) (packed >>> 32), (int) packed);
    }

    @ScalarOperator(EQUAL)
    private static boolean equalOperator(TaggedValue left, TaggedValue right)
    {
        return left.payload() == right.payload() && left.tag() == right.tag();
    }

    @ScalarOperator(HASH_CODE)
    private static long hashCodeOperator(TaggedValue value)
    {
        return AbstractLongType.hash((((long) value.payload()) << 32) | (value.tag() & 0xFFFF_FFFFL));
    }

    @ScalarOperator(XX_HASH_64)
    private static long xxHash64Operator(TaggedValue value)
    {
        return XxHash64.hash((((long) value.payload()) << 32) | (value.tag() & 0xFFFF_FFFFL));
    }

    public static final class TaggedValue
    {
        private final int payload;
        private final int tag;

        public TaggedValue(int payload, int tag)
        {
            this.payload = payload;
            this.tag = tag;
        }

        public int payload()
        {
            return payload;
        }

        public int tag()
        {
            return tag;
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof TaggedValue value && payload == value.payload;
        }

        @Override
        public int hashCode()
        {
            return Integer.hashCode(payload);
        }
    }
}
