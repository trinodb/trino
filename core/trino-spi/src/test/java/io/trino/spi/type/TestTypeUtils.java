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
package io.trino.spi.type;

import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TypeUtils.isFloatingPointNaN;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static java.lang.Double.doubleToRawLongBits;
import static java.lang.Double.longBitsToDouble;
import static java.lang.Float.floatToRawIntBits;
import static org.assertj.core.api.Assertions.assertThat;

public class TestTypeUtils
{
    @Test
    public void testIsFloatingPointNaNObject()
    {
        assertThat(isFloatingPointNaN(DOUBLE, 1.5)).isFalse();
        assertThat(isFloatingPointNaN(DOUBLE, Double.NaN)).isTrue();
        assertThat(isFloatingPointNaN(DOUBLE, longBitsToDouble(0x7FF8123412341234L))).isTrue();

        assertThat(isFloatingPointNaN(REAL, (long) floatToRawIntBits(1.5f))).isFalse();
        assertThat(isFloatingPointNaN(REAL, (long) floatToRawIntBits(Float.NaN))).isTrue();
        assertThat(isFloatingPointNaN(REAL, 0x7FC01234L)).isTrue();

        assertThat(isFloatingPointNaN(NUMBER, TrinoNumber.from(BigDecimal.ONE))).isFalse();
        assertThat(isFloatingPointNaN(NUMBER, TrinoNumber.from(new TrinoNumber.NotANumber()))).isTrue();

        assertThat(isFloatingPointNaN(BIGINT, doubleToRawLongBits(Double.NaN))).isFalse();
    }

    @Test
    public void testIsFloatingPointNaNBlock()
    {
        Block doubles = new LongArrayBlock(4, Optional.of(new long[] {0b0111}), new long[] {doubleToRawLongBits(1.5), doubleToRawLongBits(Double.NaN), 0x7FF8123412341234L, doubleToRawLongBits(Double.NaN)});
        assertThat(isFloatingPointNaN(DOUBLE, doubles, 0)).isFalse();
        assertThat(isFloatingPointNaN(DOUBLE, doubles, 1)).isTrue();
        assertThat(isFloatingPointNaN(DOUBLE, doubles, 2)).isTrue();
        assertThat(isFloatingPointNaN(DOUBLE, doubles, 3)).isFalse();

        Block reals = new IntArrayBlock(4, Optional.of(new long[] {0b0111}), new int[] {floatToRawIntBits(1.5f), floatToRawIntBits(Float.NaN), 0x7FC01234, floatToRawIntBits(Float.NaN)});
        assertThat(isFloatingPointNaN(REAL, reals, 0)).isFalse();
        assertThat(isFloatingPointNaN(REAL, reals, 1)).isTrue();
        assertThat(isFloatingPointNaN(REAL, reals, 2)).isTrue();
        assertThat(isFloatingPointNaN(REAL, reals, 3)).isFalse();

        assertThat(isFloatingPointNaN(NUMBER, writeNativeValue(NUMBER, TrinoNumber.from(BigDecimal.ONE)), 0)).isFalse();
        assertThat(isFloatingPointNaN(NUMBER, writeNativeValue(NUMBER, TrinoNumber.from(new TrinoNumber.NotANumber())), 0)).isTrue();
        assertThat(isFloatingPointNaN(NUMBER, writeNativeValue(NUMBER, null), 0)).isFalse();

        assertThat(isFloatingPointNaN(BIGINT, writeNativeValue(BIGINT, doubleToRawLongBits(Double.NaN)), 0)).isFalse();
    }
}
