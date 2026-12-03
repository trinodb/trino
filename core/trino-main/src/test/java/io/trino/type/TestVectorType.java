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

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.SqlDecimal;
import io.trino.spi.type.VectorType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestVectorType
        extends AbstractTestType
{
    private static final VectorType VECTOR_TYPE = new VectorType(3, INTEGER);

    TestVectorType()
    {
        super(VECTOR_TYPE, List.class, createTestBlock());
    }

    private static ValueBlock createTestBlock()
    {
        BlockBuilder blockBuilder = VECTOR_TYPE.createBlockBuilder(null, 4);
        VECTOR_TYPE.writeSlice(blockBuilder, integers(1, 2, 3));
        VECTOR_TYPE.writeSlice(blockBuilder, integers(1, 2, 3));
        VECTOR_TYPE.writeSlice(blockBuilder, integers(4, 5, 6));
        VECTOR_TYPE.writeSlice(blockBuilder, integers(100, 200, 300));
        return blockBuilder.buildValueBlock();
    }

    private static Slice integers(int... values)
    {
        Slice slice = Slices.allocate(values.length * Integer.BYTES);
        for (int i = 0; i < values.length; i++) {
            slice.setInt(i * Integer.BYTES, values[i]);
        }
        return slice;
    }

    @Override
    protected Object getGreaterValue(Object value)
    {
        throw new UnsupportedOperationException();
    }

    @Test
    void testDisplayName()
    {
        assertThat(type.getDisplayName()).isEqualTo("vector(3, integer)");
        assertThat(type.isOrderable()).isFalse();
    }

    @Test
    void testObjectValue()
    {
        assertThat(type.getObjectValue(createTestBlock(), 2)).isEqualTo(List.of(4, 5, 6));

        Slice bytes = Slices.wrappedBuffer(new byte[] {1, -2});
        assertThat(objectValue(new VectorType(2, TINYINT), bytes)).isEqualTo(List.of((byte) 1, (byte) -2));

        Slice shorts = Slices.allocate(2 * Short.BYTES);
        shorts.setShort(0, 7);
        shorts.setShort(Short.BYTES, -8);
        assertThat(objectValue(new VectorType(2, SMALLINT), shorts)).isEqualTo(List.of((short) 7, (short) -8));

        Slice shortDecimals = Slices.allocate(Long.BYTES);
        shortDecimals.setLong(0, 1234);
        assertThat(objectValue(new VectorType(1, createDecimalType(5, 2)), shortDecimals)).isEqualTo(List.of(SqlDecimal.of(1234, 5, 2)));

        Int128 unscaled = Int128.valueOf(-56789);
        Slice longDecimals = Slices.allocate(Int128.SIZE);
        longDecimals.setLong(0, unscaled.getLow());
        longDecimals.setLong(Long.BYTES, unscaled.getHigh());
        assertThat(objectValue(new VectorType(1, createDecimalType(30, 3)), longDecimals)).isEqualTo(List.of(SqlDecimal.of(-56789, 30, 3)));

        // little-endian: least significant byte first
        Slice one = Slices.allocate(Int128.SIZE);
        one.setByte(0, 1);
        assertThat(objectValue(new VectorType(1, createDecimalType(30, 0)), one)).isEqualTo(List.of(SqlDecimal.of(1, 30, 0)));
    }

    @Test
    void testPackLongDecimal()
    {
        DecimalType decimalType = createDecimalType(30, 0);
        BlockBuilder coordinates = decimalType.createBlockBuilder(null, 1);
        decimalType.writeObject(coordinates, Int128.ONE);
        Slice packed = new VectorType(1, decimalType).pack(coordinates.build());
        assertThat(packed.getLong(0)).isEqualTo(1);
        assertThat(packed.getLong(Long.BYTES)).isEqualTo(0);
    }

    @Test
    void testNegativeZero()
    {
        VectorType realVector = new VectorType(2, REAL);
        Slice reals = Slices.allocate(2 * Float.BYTES);
        reals.setFloat(0, -0.0f);
        reals.setFloat(Float.BYTES, 1.5f);
        Slice stored = write(realVector, reals);
        assertThat(Float.floatToRawIntBits(stored.getFloat(0))).isZero();
        assertThat(stored.getFloat(Float.BYTES)).isEqualTo(1.5f);
        // input is not modified
        assertThat(Float.floatToRawIntBits(reals.getFloat(0))).isEqualTo(Float.floatToRawIntBits(-0.0f));

        VectorType doubleVector = new VectorType(1, DOUBLE);
        Slice doubles = Slices.allocate(Double.BYTES);
        doubles.setDouble(0, -0.0);
        assertThat(Double.doubleToRawLongBits(write(doubleVector, doubles).getDouble(0))).isZero();
    }

    @Test
    void testInvalidValues()
    {
        BlockBuilder blockBuilder = VECTOR_TYPE.createBlockBuilder(null, 1);
        assertThatThrownBy(() -> VECTOR_TYPE.writeSlice(blockBuilder, integers(1, 2)))
                .hasMessage("Expected 12 bytes for vector(3, integer), got 8");

        VectorType realVector = new VectorType(1, REAL);
        for (float value : new float[] {Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY}) {
            Slice slice = Slices.allocate(Float.BYTES);
            slice.setFloat(0, value);
            assertThatThrownBy(() -> write(realVector, slice))
                    .hasMessage("Vector coordinate must be finite: vector(1, real)");
        }
        VectorType doubleVector = new VectorType(1, DOUBLE);
        Slice nan = Slices.allocate(Double.BYTES);
        nan.setDouble(0, Double.NaN);
        assertThatThrownBy(() -> write(doubleVector, nan))
                .hasMessage("Vector coordinate must be finite: vector(1, double)");

        assertThatThrownBy(() -> new VectorType(0, INTEGER))
                .hasMessage("Vector dimension must be positive: 0");
        assertThatThrownBy(() -> new VectorType(1, VARCHAR))
                .hasMessage("Vector coordinate type must be numeric: varchar");
    }

    private static Object objectValue(VectorType type, Slice value)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, 1);
        type.writeSlice(blockBuilder, value);
        return type.getObjectValue(blockBuilder.build(), 0);
    }

    private static Slice write(VectorType type, Slice value)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, 1);
        type.writeSlice(blockBuilder, value);
        return type.getSlice(blockBuilder.build(), 0);
    }
}
