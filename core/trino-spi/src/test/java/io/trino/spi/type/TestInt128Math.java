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

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.type.Decimals.MAX_PRECISION;
import static io.trino.spi.type.Decimals.bigIntegerTenToNth;
import static io.trino.spi.type.Int128Math.add;
import static io.trino.spi.type.Int128Math.compareAbsolute;
import static io.trino.spi.type.Int128Math.divideRoundUp;
import static io.trino.spi.type.Int128Math.floorDiv;
import static io.trino.spi.type.Int128Math.multiply;
import static io.trino.spi.type.Int128Math.multiply256Destructive;
import static io.trino.spi.type.Int128Math.negate;
import static io.trino.spi.type.Int128Math.remainder;
import static io.trino.spi.type.Int128Math.rescale;
import static io.trino.spi.type.Int128Math.rescaleTruncate;
import static io.trino.spi.type.Int128Math.shiftLeftMultiPrecision;
import static io.trino.spi.type.Int128Math.shiftRight;
import static io.trino.spi.type.Int128Math.shiftRightMultiPrecision;
import static java.lang.Integer.toUnsignedLong;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestInt128Math
{
    private static final Int128 MAX_DECIMAL = Int128.valueOf(Decimals.MAX_UNSCALED_DECIMAL.toBigInteger());
    private static final Int128 MIN_DECIMAL = Int128.valueOf(Decimals.MIN_UNSCALED_DECIMAL.toBigInteger());
    private static final BigInteger TWO = BigInteger.valueOf(2);

    @Test
    public void testUnscaledBigIntegerToDecimal()
    {
        assertConvertsUnscaledBigIntegerToDecimal(Decimals.MAX_UNSCALED_DECIMAL.toBigInteger());
        assertConvertsUnscaledBigIntegerToDecimal(Decimals.MIN_UNSCALED_DECIMAL.toBigInteger());
        assertConvertsUnscaledBigIntegerToDecimal(BigInteger.ZERO);
        assertConvertsUnscaledBigIntegerToDecimal(BigInteger.ONE);
        assertConvertsUnscaledBigIntegerToDecimal(BigInteger.ONE.negate());
    }

    @Test
    public void testUnscaledBigIntegerToInt128Overflow()
    {
        assertThatThrownBy(() -> Int128.valueOf(Int128.MAX_VALUE.toBigInteger().add(BigInteger.ONE)))
                .isInstanceOf(ArithmeticException.class)
                .hasMessage("BigInteger out of Int128 range");

        assertThatThrownBy(() -> Int128.valueOf(Int128.MIN_VALUE.toBigInteger().subtract(BigInteger.ONE)))
                .isInstanceOf(ArithmeticException.class)
                .hasMessage("BigInteger out of Int128 range");
    }

    @Test
    public void testUnscaledLongToDecimal()
    {
        assertConvertsUnscaledLongToDecimal(0);
        assertConvertsUnscaledLongToDecimal(1);
        assertConvertsUnscaledLongToDecimal(-1);
        assertConvertsUnscaledLongToDecimal(Long.MAX_VALUE);
        assertConvertsUnscaledLongToDecimal(Long.MIN_VALUE);
    }

    @Test
    public void testInt128ToUnscaledLongOverflow()
    {
        assertInt128ToLongOverflows(BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE));
        assertInt128ToLongOverflows(BigInteger.valueOf(Long.MIN_VALUE).subtract(BigInteger.ONE));
        assertInt128ToLongOverflows(Decimals.MAX_UNSCALED_DECIMAL.toBigInteger());
        assertInt128ToLongOverflows(Decimals.MIN_UNSCALED_DECIMAL.toBigInteger());
    }

    @Test
    public void testRescaleTruncate()
    {
        assertRescaleTruncate(Int128.valueOf(10), 0, Int128.valueOf(10L));
        assertRescaleTruncate(Int128.valueOf(-10), 0, Int128.valueOf(-10L));
        assertRescaleTruncate(Int128.valueOf(10), -20, Int128.valueOf(0L));
        assertRescaleTruncate(Int128.valueOf(14), -1, Int128.valueOf(1));
        assertRescaleTruncate(Int128.valueOf(14), -2, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(14), -3, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(15), -1, Int128.valueOf(1));
        assertRescaleTruncate(Int128.valueOf(15), -2, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(15), -3, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(1050), -3, Int128.valueOf(1));
        assertRescaleTruncate(Int128.valueOf(15), 1, Int128.valueOf(150));
        assertRescaleTruncate(Int128.valueOf(-14), -1, Int128.valueOf(-1));
        assertRescaleTruncate(Int128.valueOf(-14), -2, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(-14), -20, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(-15), -1, Int128.valueOf(-1));
        assertRescaleTruncate(Int128.valueOf(-15), -2, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(-15), -20, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(-14), 1, Int128.valueOf(-140));
        assertRescaleTruncate(Int128.valueOf(0), 1, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(0), -1, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(0), -20, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(4), -1, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(5), -1, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(5), -2, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf(10), 10, Int128.valueOf(100000000000L));
        assertRescaleTruncate(Int128.valueOf("150000000000000000000"), -20, Int128.valueOf(1));
        assertRescaleTruncate(Int128.valueOf("-140000000000000000000"), -20, Int128.valueOf(-1));
        assertRescaleTruncate(Int128.valueOf("50000000000000000000"), -20, Int128.valueOf(0));
        assertRescaleTruncate(Int128.valueOf("150500000000000000000"), -18, Int128.valueOf(150));
        assertRescaleTruncate(Int128.valueOf("-140000000000000000000"), -18, Int128.valueOf(-140));
        assertRescaleTruncate(Int128.valueOf(BigInteger.ONE.shiftLeft(63)), -18, Int128.valueOf(9L));
        assertRescaleTruncate(Int128.valueOf(BigInteger.ONE.shiftLeft(62)), -18, Int128.valueOf(4L));
        assertRescaleTruncate(Int128.valueOf(BigInteger.ONE.shiftLeft(62)), -19, Int128.valueOf(0L));
        assertRescaleTruncate(MAX_DECIMAL, -1, Int128.valueOf("9999999999999999999999999999999999999"));
        assertRescaleTruncate(MIN_DECIMAL, -10, Int128.valueOf("-9999999999999999999999999999"));
        assertRescaleTruncate(Int128.valueOf(1), 37, Int128.valueOf("10000000000000000000000000000000000000"));
        assertRescaleTruncate(Int128.valueOf(-1), 37, Int128.valueOf("-10000000000000000000000000000000000000"));
        assertRescaleTruncate(Int128.valueOf("10000000000000000000000000000000000000"), -37, Int128.valueOf(1));
    }

    @Test
    public void testRescale()
    {
        assertRescale(Int128.valueOf(10), 0, Int128.valueOf(10L));
        assertRescale(Int128.valueOf(-10), 0, Int128.valueOf(-10L));
        assertRescale(Int128.valueOf(10), -20, Int128.valueOf(0L));
        assertRescale(Int128.valueOf(14), -1, Int128.valueOf(1));
        assertRescale(Int128.valueOf(14), -2, Int128.valueOf(0));
        assertRescale(Int128.valueOf(14), -3, Int128.valueOf(0));
        assertRescale(Int128.valueOf(15), -1, Int128.valueOf(2));
        assertRescale(Int128.valueOf(15), -2, Int128.valueOf(0));
        assertRescale(Int128.valueOf(15), -3, Int128.valueOf(0));
        assertRescale(Int128.valueOf(1050), -3, Int128.valueOf(1));
        assertRescale(Int128.valueOf(15), 1, Int128.valueOf(150));
        assertRescale(Int128.valueOf(-14), -1, Int128.valueOf(-1));
        assertRescale(Int128.valueOf(-14), -2, Int128.valueOf(0));
        assertRescale(Int128.valueOf(-14), -20, Int128.valueOf(0));
        assertRescale(Int128.valueOf(-15), -1, Int128.valueOf(-2));
        assertRescale(Int128.valueOf(-15), -2, Int128.valueOf(0));
        assertRescale(Int128.valueOf(-15), -20, Int128.valueOf(0));
        assertRescale(Int128.valueOf(-14), 1, Int128.valueOf(-140));
        assertRescale(Int128.valueOf(0), 1, Int128.valueOf(0));
        assertRescale(Int128.valueOf(0), -1, Int128.valueOf(0));
        assertRescale(Int128.valueOf(0), -20, Int128.valueOf(0));
        assertRescale(Int128.valueOf(4), -1, Int128.valueOf(0));
        assertRescale(Int128.valueOf(5), -1, Int128.valueOf(1));
        assertRescale(Int128.valueOf(5), -2, Int128.valueOf(0));
        assertRescale(Int128.valueOf(10), 10, Int128.valueOf(100000000000L));
        assertRescale(Int128.valueOf("150000000000000000000"), -20, Int128.valueOf(2));
        assertRescale(Int128.valueOf("-140000000000000000000"), -20, Int128.valueOf(-1));
        assertRescale(Int128.valueOf("50000000000000000000"), -20, Int128.valueOf(1));
        assertRescale(Int128.valueOf("150500000000000000000"), -18, Int128.valueOf(151));
        assertRescale(Int128.valueOf("-140000000000000000000"), -18, Int128.valueOf(-140));
        assertRescale(Int128.valueOf(BigInteger.ONE.shiftLeft(63)), -18, Int128.valueOf(9L));
        assertRescale(Int128.valueOf(BigInteger.ONE.shiftLeft(62)), -18, Int128.valueOf(5L));
        assertRescale(Int128.valueOf(BigInteger.ONE.shiftLeft(62)), -19, Int128.valueOf(0L));
        assertRescale(MAX_DECIMAL, -1, Int128.valueOf(Decimals.MAX_UNSCALED_DECIMAL.toBigInteger().divide(BigInteger.TEN).add(BigInteger.ONE)));
        assertRescale(MIN_DECIMAL, -10, Int128.valueOf(Decimals.MIN_UNSCALED_DECIMAL.toBigInteger().divide(BigInteger.valueOf(10000000000L)).subtract(BigInteger.ONE)));
        assertRescale(Int128.valueOf(1), 37, Int128.valueOf("10000000000000000000000000000000000000"));
        assertRescale(Int128.valueOf(-1), 37, Int128.valueOf("-10000000000000000000000000000000000000"));
        assertRescale(Int128.valueOf("10000000000000000000000000000000000000"), -37, Int128.valueOf(1));
    }

    @Test
    public void testRescaleOverflows()
    {
        assertRescaleOverflows(Int128.valueOf(1), 39);
    }

    @Test
    public void testAdd()
    {
        assertAdd(Int128.valueOf(0), Int128.valueOf(0), Int128.valueOf(0));
        assertAdd(Int128.valueOf(1), Int128.valueOf(0), Int128.valueOf(1));
        assertAdd(Int128.valueOf(1), Int128.valueOf(1), Int128.valueOf(2));
        assertAdd(Int128.valueOf(-1), Int128.valueOf(0), Int128.valueOf(-1));
        assertAdd(Int128.valueOf(-1), Int128.valueOf(-1), Int128.valueOf(-2));
        assertAdd(Int128.valueOf(-1), Int128.valueOf(1), Int128.valueOf(0));
        assertAdd(Int128.valueOf(1), Int128.valueOf(-1), Int128.valueOf(0));
        assertAdd(Int128.valueOf("10000000000000000000000000000000000000"), Int128.valueOf(0), Int128.valueOf("10000000000000000000000000000000000000"));
        assertAdd(Int128.valueOf("10000000000000000000000000000000000000"), Int128.valueOf("10000000000000000000000000000000000000"), Int128.valueOf("20000000000000000000000000000000000000"));
        assertAdd(Int128.valueOf("-10000000000000000000000000000000000000"), Int128.valueOf(0), Int128.valueOf("-10000000000000000000000000000000000000"));
        assertAdd(Int128.valueOf("-10000000000000000000000000000000000000"), Int128.valueOf("-10000000000000000000000000000000000000"), Int128.valueOf("-20000000000000000000000000000000000000"));
        assertAdd(Int128.valueOf("-10000000000000000000000000000000000000"), Int128.valueOf("10000000000000000000000000000000000000"), Int128.valueOf(0));
        assertAdd(Int128.valueOf("10000000000000000000000000000000000000"), Int128.valueOf("-10000000000000000000000000000000000000"), Int128.valueOf(0));

        assertAdd(Int128.valueOf(1L << 32), Int128.valueOf(0), Int128.valueOf(1L << 32));
        assertAdd(Int128.valueOf(1L << 31), Int128.valueOf(1L << 31), Int128.valueOf(1L << 32));
        assertAdd(Int128.valueOf(1L << 32), Int128.valueOf(1L << 33), Int128.valueOf((1L << 32) + (1L << 33)));
    }

    @Test
    public void testMultiply()
    {
        assertMultiply(0, 0, 0);
        assertMultiply(1, 0, 0);
        assertMultiply(0, 1, 0);
        assertMultiply(-1, 0, 0);
        assertMultiply(0, -1, 0);
        assertMultiply(1, 1, 1);
        assertMultiply(1, -1, -1);
        assertMultiply(-1, -1, 1);
        assertMultiply(Decimals.MAX_UNSCALED_DECIMAL.toBigInteger(), 0, 0);
        assertMultiply(Decimals.MAX_UNSCALED_DECIMAL.toBigInteger(), 1, Decimals.MAX_UNSCALED_DECIMAL.toBigInteger());
        assertMultiply(Decimals.MIN_UNSCALED_DECIMAL.toBigInteger(), 0, 0);
        assertMultiply(Decimals.MIN_UNSCALED_DECIMAL.toBigInteger(), 1, Decimals.MIN_UNSCALED_DECIMAL.toBigInteger());
        assertMultiply(Decimals.MAX_UNSCALED_DECIMAL.toBigInteger(), -1, Decimals.MIN_UNSCALED_DECIMAL.toBigInteger());
        assertMultiply(Decimals.MIN_UNSCALED_DECIMAL.toBigInteger(), -1, Decimals.MAX_UNSCALED_DECIMAL.toBigInteger());
        assertMultiply(new BigInteger("FFFFFFFFFFFFFFFF", 16), new BigInteger("FFFFFFFFFFFFFF", 16), new BigInteger("fffffffffffffeff00000000000001", 16));
        assertMultiply(new BigInteger("FFFFFF0096BFB800", 16), new BigInteger("39003539D9A51600", 16), new BigInteger("39003500FB00AB761CDBB17E11D00000", 16));
        assertMultiply(Integer.MAX_VALUE, Integer.MIN_VALUE, (long) Integer.MAX_VALUE * Integer.MIN_VALUE);
        assertMultiply(new BigInteger("99999999999999"), new BigInteger("-1000000000000000000000000"), new BigInteger("-99999999999999000000000000000000000000"));
        assertMultiply(new BigInteger("12380837221737387489365741632769922889"), 3, new BigInteger("37142511665212162468097224898309768667"));
        assertMultiply(Long.MIN_VALUE, 0, 0);
        assertMultiply(Long.MIN_VALUE, 1, Long.MIN_VALUE);
        assertMultiply(Long.MIN_VALUE, -1, BigInteger.valueOf(Long.MIN_VALUE).negate());
        assertMultiply(Long.MIN_VALUE, 2, BigInteger.valueOf(Long.MIN_VALUE).multiply(TWO));
        assertMultiply(Long.MIN_VALUE, Long.MIN_VALUE, BigInteger.valueOf(Long.MIN_VALUE).multiply(BigInteger.valueOf(Long.MIN_VALUE)));
        assertMultiply(Long.MIN_VALUE, Long.MAX_VALUE, BigInteger.valueOf(Long.MIN_VALUE).multiply(BigInteger.valueOf(Long.MAX_VALUE)));
        assertMultiply(Long.MAX_VALUE, Long.MIN_VALUE, BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(Long.MIN_VALUE)));
    }

    @Test
    public void testMultiply256()
    {
        assertMultiply256(
                MAX_DECIMAL,
                MAX_DECIMAL,
                new int[] {0x00000001, 0xECEBBB80, 0xBC87870B, 0xE0FF0CA0, 0xE8652978, 0x0764B4AB, 0x119915B5, 0x161BCCA7});
        assertMultiply256(
                Int128.valueOf(0x0FFFFFFFFFFFFFFFL, 0xFFFFFFFFFFFFFFFFL),
                Int128.valueOf(0x0FFFFFFFFFFFFFFFL, 0xFFFFFFFFFFFFFFFFL),
                new int[] {0x00000001, 0x00000000, 0x00000000, 0xE0000000, 0xFFFFFFFF, 0xFFFFFFFF, 0xFFFFFFFF, 0x00FFFFFF});
        assertMultiply256(
                Int128.valueOf(0x0EDCBA0987654321L, 0x1234567890ABCDEFL),
                Int128.valueOf(0x1234567890ABCDEL, 0xFEDCBA0987654321L),
                new int[] {0xE55618CF, 0xC24A442F, 0x0DA49DDA, 0xAA71A60D, 0x13DF8695, 0x7C163D5A, 0xF9BD1294, 0x0010E8EE});
    }

    private static void assertMultiply256(Int128 left, Int128 right, int[] expected)
    {
        int[] leftArg = new int[8];
        leftArg[0] = (int) left.getLow();
        leftArg[1] = (int) (left.getLow() >> 32);
        leftArg[2] = (int) left.getHigh();
        leftArg[3] = (int) (left.getHigh() >> 32);

        multiply256Destructive(leftArg, right);
        assertThat(leftArg).isEqualTo(expected);
    }

    @Test
    public void testMultiplyOverflow()
    {
        assertMultiplyOverflows(Int128.valueOf("99999999999999"), Int128.valueOf("-10000000000000000000000000"));
        assertMultiplyOverflows(MAX_DECIMAL, Int128.valueOf("10"));

        assertMultiplyOverflows(Int128.valueOf("18446744073709551616"), Int128.valueOf("18446744073709551616")); // 2^64 * 2^64
        assertMultiplyOverflows(Int128.valueOf("18446744073709551615"), Int128.valueOf("18446744073709551615")); // (2^64 - 1) * (2^64 - 1)
        assertMultiplyOverflows(Int128.valueOf("85070591730234615865843651857942052864"), Int128.valueOf("2")); // 2^126 * 2
        assertMultiplyOverflows(Int128.valueOf("2"), Int128.valueOf("85070591730234615865843651857942052864")); // 2 * 2^126

        assertMultiplyOverflows(Int128.valueOf("-18446744073709551616"), Int128.valueOf("18446744073709551616")); // -(2^64) * 2^64
        assertMultiplyOverflows(Int128.valueOf("-18446744073709551615"), Int128.valueOf("18446744073709551615")); // 1(2^64 - 1) * (2^64 - 1)
        assertMultiplyOverflows(Int128.valueOf("85070591730234615865843651857942052864"), Int128.valueOf("-2")); // 2^126 * -2
        assertMultiplyOverflows(Int128.valueOf("-2"), Int128.valueOf("85070591730234615865843651857942052864")); // -2 * 2^126
    }

    @Test
    public void testShiftRight()
    {
        assertShiftRight(Int128.valueOf(0), 0, true, Int128.valueOf(0));
        assertShiftRight(Int128.valueOf(42), 0, false, Int128.valueOf(42));
        assertShiftRight(Int128.MAX_VALUE, 0, true, Int128.MAX_VALUE);
        assertShiftRight(Int128.valueOf(0), 33, true, Int128.valueOf(0));

        assertShiftRight(Int128.valueOf(1), 1, true, Int128.valueOf(1));
        assertShiftRight(Int128.valueOf(1), 1, false, Int128.valueOf(0));
        assertShiftRight(Int128.valueOf(1), 2, true, Int128.valueOf(0));
        assertShiftRight(Int128.valueOf(1), 2, false, Int128.valueOf(0));

        assertShiftRight(Int128.valueOf(1L << 32), 32, true, Int128.valueOf(1));
        assertShiftRight(Int128.valueOf(1L << 31), 32, true, Int128.valueOf(1));
        assertShiftRight(Int128.valueOf(1L << 31), 32, false, Int128.valueOf(0));
        assertShiftRight(Int128.valueOf(3L << 33), 34, true, Int128.valueOf(2));
        assertShiftRight(Int128.valueOf(3L << 33), 34, false, Int128.valueOf(1));
        assertShiftRight(Int128.valueOf(BigInteger.valueOf(0x7FFFFFFFFFFFFFFFL).setBit(63).setBit(64)), 1, true, Int128.valueOf(BigInteger.ONE.shiftLeft(64)));

        // shift == 64 rounds based on bit 63 of low
        assertShiftRight(Int128.valueOf(0, Long.MIN_VALUE), 64, true, Int128.valueOf(1));
        assertShiftRight(Int128.valueOf(1, Long.MIN_VALUE), 64, true, Int128.valueOf(2));
        assertShiftRight(Int128.MAX_VALUE, 64, true, Int128.valueOf(0, Long.MIN_VALUE));
        BigInteger maxDecimalWithBit63 = MAX_DECIMAL.toBigInteger().setBit(63);
        assertShiftRight(Int128.valueOf(maxDecimalWithBit63), 64, true, Int128.valueOf(maxDecimalWithBit63.shiftRight(64).add(BigInteger.ONE)));

        assertShiftRight(Int128.valueOf(1, 0), 65, true, Int128.valueOf(1));
        assertShiftRight(Int128.valueOf(1, 0), 65, false, Int128.valueOf(0));
        assertShiftRight(Int128.MAX_VALUE, 127, true, Int128.valueOf(1));
        assertShiftRight(Int128.MAX_VALUE, 127, false, Int128.valueOf(0));
        assertShiftRight(Int128.MAX_VALUE, 128, true, Int128.valueOf(0));
        assertShiftRight(Int128.MAX_VALUE, 129, false, Int128.valueOf(0));

        assertShiftRight(MAX_DECIMAL, 1, true, Int128.valueOf(MAX_DECIMAL.toBigInteger().shiftRight(1).add(BigInteger.ONE)));
        assertShiftRight(MAX_DECIMAL, 66, true, Int128.valueOf(MAX_DECIMAL.toBigInteger().shiftRight(66).add(BigInteger.ONE)));
    }

    @Test
    public void testDivide()
    {
        // simple cases
        assertDivideAllSigns("0", "10");
        assertDivideAllSigns("5", "10");
        assertDivideAllSigns("50", "100");
        assertDivideAllSigns("99", "10");
        assertDivideAllSigns("95", "10");
        assertDivideAllSigns("91", "10");
        assertDivideAllSigns("1000000000000000000000000", "10");
        assertDivideAllSigns("1000000000000000000000000", "3");
        assertDivideAllSigns("1000000000000000000000000", "9");
        assertDivideAllSigns("1000000000000000000000000", "100000000000000000000000");
        assertDivideAllSigns("1000000000000000000000000", "333333333333333333333333");
        assertDivideAllSigns("1000000000000000000000000", "111111111111111111111111");

        // dividend < divisor
        assertDivideAllSigns(new int[] {4, 3, 2, 0}, new int[] {4, 3, 2, 1});
        assertDivideAllSigns(new int[] {4, 3, 0, 0}, new int[] {4, 3, 2, 0});
        assertDivideAllSigns(new int[] {4, 0, 0, 0}, new int[] {4, 3, 0, 0});
        assertDivideAllSigns(new int[] {0, 0, 0, 0}, new int[] {4, 0, 0, 0});

        // different lengths
        assertDivideAllSigns(new int[] {1423957378, 1765820914, 0xFFFFFFFF, 0}, new int[] {4, 0x0000FFFF, 0, 0});
        assertDivideAllSigns(new int[] {1423957378, 1765820914, 0xFFFFFFFF, 0}, new int[] {2042457708, 0, 0, 0});
        assertDivideAllSigns(new int[] {1423957378, -925263858, 0, 0}, new int[] {2042457708, 0, 0, 0});
        assertDivideAllSigns(new int[] {0xFFFFFFFF, 0, 0, 0}, new int[] {2042457708, 0, 0, 0});

        // single int divisor
        assertDivideAllSigns(new int[] {1423957378, -1444436990, -925263858, 1106345725}, new int[] {2042457708, 0, 0, 0});
        assertDivideAllSigns(new int[] {0, 0xF7000000, 0, 0x39000000}, new int[] {-1765820914, 0, 0, 0});

        // normalization scale = 1
        assertDivideAllSigns(new int[] {0x0FF00210, 0xF7001230, 0xFB00AC00, 0x39003500}, new int[] {-1765820914, 2042457708, 0xFFFFFFFF, 0});
        assertDivideAllSigns(new int[] {0x0FF00210, 0xF7001230, 0xFB00AC00, 0x39003500}, new int[] {-1765820914, 0xFFFFFF00, 0, 0});
        assertDivideAllSigns(new int[] {0x0FF00210, 0xF7001230, 0xFB00AC00, 0x39003500}, new int[] {-1765820914, 0xFF000000, 0, 0});

        // normalization scale > 1
        assertDivideAllSigns(new int[] {0x0FF00210, 0xF7001230, 0xFB00AC00, 0x39003500}, new int[] {-1765820914, 2042457708, 0xFFFFFFFF, 0x7FFFFFFF});
        assertDivideAllSigns(new int[] {0x0FF00210, 0xF7001230, 0xFB00AC00, 0x39003500}, new int[] {-1765820914, 2042457708, 0x4FFFFFFF, 0});
        assertDivideAllSigns(new int[] {0x0FF00210, 0xF7001230, 0xFB00AC00, 0x39003500}, new int[] {-1765820914, 2042457708, 0x0000FFFF, 0});

        // normalization scale signed overflow
        assertDivideAllSigns(new int[] {1, 1, 1, 0x7FFFFFFF}, new int[] {0xFFFFFFFF, 1, 0, 0});

        // u2 = v1
        assertDivideAllSigns(new int[] {0, 0x8FFFFFFF, 0x8FFFFFFF, 0}, new int[] {0xFFFFFFFF, 0x8FFFFFFF, 0, 0});

        // qhat is greater than q by 1
        assertDivideAllSigns(new int[] {1, 1, 0xFFFFFFFF, 0}, new int[] {0xFFFFFFFF, 0x7FFFFFFF, 0, 0});

        // qhat is greater than q by 2
        assertDivideAllSigns(Int128.valueOf(0x7FFFFFFFL, Long.MIN_VALUE), 0, Int128.valueOf(0, 0x80000000FFFFFFFFL), 0);

        // overflow after multiplyAndSubtract
        assertDivideAllSigns(new int[] {0x00000003, 0x00000000, 0x80000000, 0}, new int[] {0x00000001, 0x00000000, 0x20000000, 0});
        assertDivideAllSigns(new int[] {0x00000003, 0x00000000, 0x00008000, 0}, new int[] {0x00000001, 0x00000000, 0x00002000, 0});
        assertDivideAllSigns(new int[] {0, 0, 0x00008000, 0x00007FFF}, new int[] {1, 0, 0x00008000, 0});

        // test cases from http://www.hackersdelight.org/hdcodetxt/divmnu64.c.txt
        // license: http://www.hackersdelight.org/permissions.htm
        assertDivideAllSigns(new int[] {3, 0, 0, 0}, new int[] {2, 0, 0, 0});
        assertDivideAllSigns(new int[] {3, 0, 0, 0}, new int[] {3, 0, 0, 0});
        assertDivideAllSigns(new int[] {3, 0, 0, 0}, new int[] {4, 0, 0, 0});
        assertDivideAllSigns(new int[] {3, 0, 0, 0}, new int[] {0xFFFFFFFF, 0, 0, 0});
        assertDivideAllSigns(new int[] {0xFFFFFFFF, 0, 0, 0}, new int[] {1, 0, 0, 0});
        assertDivideAllSigns(new int[] {0xFFFFFFFF, 0, 0, 0}, new int[] {0xFFFFFFFF, 0, 0, 0});
        assertDivideAllSigns(new int[] {0xFFFFFFFF, 0, 0, 0}, new int[] {3, 0, 0, 0});
        assertDivideAllSigns(new int[] {0xFFFFFFFF, 0xFFFFFFFF, 0, 0}, new int[] {1, 0, 0, 0});
        assertDivideAllSigns(new int[] {0xFFFFFFFF, 0xFFFFFFFF, 0, 0}, new int[] {0xFFFFFFFF, 0, 0, 0});
        assertDivideAllSigns(new int[] {0xFFFFFFFF, 0xFFFFFFFE, 0, 0}, new int[] {0xFFFFFFFF, 0, 0, 0});
        assertDivideAllSigns(new int[] {0x00005678, 0x00001234, 0, 0}, new int[] {0x00009ABC, 0, 0, 0});
        assertDivideAllSigns(new int[] {0, 0, 0, 0}, new int[] {0, 1, 0, 0});
        assertDivideAllSigns(new int[] {0, 7, 0, 0}, new int[] {0, 3, 0, 0});
        assertDivideAllSigns(new int[] {5, 7, 0, 0}, new int[] {0, 3, 0, 0});
        assertDivideAllSigns(new int[] {0, 6, 0, 0}, new int[] {0, 2, 0, 0});
        assertDivideAllSigns(new int[] {0x00000000, 0x80000000, 0, 0}, new int[] {0x40000001, 0, 0, 0});
        assertDivideAllSigns(new int[] {0x00000000, 0x80000000, 0, 0}, new int[] {0x00000001, 0x40000000, 0, 0});
        assertDivideAllSigns(new int[] {0x0000789A, 0x0000BCDE, 0, 0}, new int[] {0x0000789A, 0x0000BCDE, 0, 0});
        assertDivideAllSigns(new int[] {0x0000789B, 0x0000BCDE, 0, 0}, new int[] {0x0000789A, 0x0000BCDE, 0, 0});
        assertDivideAllSigns(new int[] {0x00007899, 0x0000BCDE, 0, 0}, new int[] {0x0000789A, 0x0000BCDE, 0, 0});
        assertDivideAllSigns(new int[] {0x0000FFFF, 0x0000FFFF, 0, 0}, new int[] {0x0000FFFF, 0x0000FFFF, 0, 0});
        assertDivideAllSigns(new int[] {0x0000FFFF, 0x0000FFFF, 0, 0}, new int[] {0x00000000, 0x0000FFFF, 0, 0});
        assertDivideAllSigns(new int[] {0x000089AB, 0x00004567, 0x00000123, 0}, new int[] {0x00000000, 0x00000001, 0, 0});
        assertDivideAllSigns(new int[] {0x00000000, 0x0000FFFE, 0x00008000, 0}, new int[] {0x0000FFFF, 0x00008000, 0, 0});
        assertDivideAllSigns(new int[] {0, 0x0000FFFE, 0, 0x00008000}, new int[] {0x0000FFFF, 0, 0x00008000, 0});
        assertDivideAllSigns(new int[] {0, 0xFFFFFFFE, 0, 0x80000000}, new int[] {0x0000FFFF, 0, 0x80000000, 0});
        assertDivideAllSigns(new int[] {0, 0xFFFFFFFE, 0, 0x80000000}, new int[] {0xFFFFFFFF, 0, 0x80000000, 0});

        // with rescale
        assertDivideAllSigns("100000000000000000000000", 10, "111111111111111111111111", 10);
        assertDivideAllSigns("100000000000000000000000", 10, "111111111111", 22);
        assertDivideAllSigns("99999999999999999999999999999999999999", 37, "99999999999999999999999999999999999999", 37);
        assertDivideAllSigns("99999999999999999999999999999999999999", 2, "99999999999999999999999999999999999999", 1);
        assertDivideAllSigns("99999999999999999999999999999999999999", 37, "9", 37);
        assertDivideAllSigns("99999999999999999999999999999999999999", 37, "1", 37);
        assertDivideAllSigns("11111111111111111111111111111111111111", 37, "2", 37);
        assertDivideAllSigns("11111111111111111111111111111111111111", 37, "2", 1);
        assertDivideAllSigns("97764425639372288753711864842425458618", 36, "32039006229599111733094986468789901155", 0);
        assertDivideAllSigns("34354576602352622842481633786816220283", 0, "31137583115118564930544829855652258045", 0);
        assertDivideAllSigns("96690614752287690630596513604374991473", 0, "10039352042372909488692220528497751229", 0);
        assertDivideAllSigns("87568357716090115374029040878755891076", 0, "46106713604991337798209343815577148589", 0);

        // quotient is between 2^127 and 2^128
        assertDivideAllSigns("9999", 37, "316", 0);
        // quotient rounds up to 2^128
        assertDivideAllSigns("91876239068653385135111144006577417093", 6, "270000", 0);
        // quotient rounds up to 2^127
        assertDivideAllSigns("68056473384187692692674921486353642291", 1, "4", 0);

        // Int128.MAX_VALUE quotient and remainder do not overflow
        assertDivideAllSigns(Int128.MAX_VALUE, 0, Int128.ONE, 0);
        assertDivideAllSigns(Int128.MAX_VALUE, 0, Int128.MAX_VALUE, 0);

        // divisorScaleFactor > 0 rounding boundaries
        assertDivideAllSigns(Int128.MAX_VALUE, 0, Int128.MAX_VALUE, 1);
        assertDivideAllSigns("1", 0, "1", 1);
        assertDivideAllSigns("4", 0, "1", 1);
        assertDivideAllSigns("5", 0, "1", 1);
        assertDivideAllSigns("14", 0, "1", 1);
        assertDivideAllSigns("15", 0, "1", 1);
        assertDivideAllSigns("499", 0, "1", 3);
        assertDivideAllSigns("500", 0, "1", 3);
        assertDivideAllSigns("1234", 0, "10", 2);
        assertDivideAllSigns("1500", 0, "10", 2);
        assertDivideAllSigns("1", 10, "3", 11);
        assertDivideAllSigns("15", 10, "3", 11);
        // scaledDivisor in [2^127, 2^128)
        assertDivideAllSigns("170141183460469231731687303715884105724", 0, "34028236692093846346337460743176821145", 1);
        assertDivideAllSigns("170141183460469231731687303715884105725", 0, "34028236692093846346337460743176821145", 1);
        assertDivideAllSigns(Int128.MAX_VALUE, 0, Int128.valueOf("34028236692093846346337460743176821145"), 1);
        // scaledDivisor >= 2^128
        assertDivideAllSigns(Int128.MAX_VALUE, 0, Int128.valueOf("34028236692093846346337460743176821146"), 1);
        assertDivideAllSigns(MAX_DECIMAL, 0, MAX_DECIMAL, 37);

        // divideRoundUp with large common scale factors (raw remainder overflows 128 bits, quotient fits)
        assertDivideAllSigns("40000000000000000000000000000000000000", 10, "99999999999999999999999999999999999999", 10);
        assertDivideAllSigns("50000000000000000000000000000000000000", 10, "99999999999999999999999999999999999999", 10);
        assertDivideAllSigns("10000000000000000000000000000000000000", 37, "30000000000000000000000000000000000000", 37);
        assertDivideAllSigns("20000000000000000000000000000000000000", 37, "30000000000000000000000000000000000000", 37);

        // remainder in [2^127, 2^128) overflows signed Int128
        assertDivideAllSigns("20000000000000000000000000000000000000", 1, "30000000000000000000000000000000000000", 1);
        assertDivideAllSigns(Int128.valueOf(TWO.pow(124)), 1, Int128.valueOf(TWO.pow(125)), 1);
        // remainder is 2^127 + 2 (high == Long.MIN_VALUE, low != 0), overflowing signed Int128
        assertDivideAllSigns("17014118346046923173168730371588410573", 1, "10000000000000000000000000000000000000", 2);
        // remainder at signed Int128 boundaries and overflowing 128-bit unsigned
        assertDivideAllSigns(Int128.MAX_VALUE, 0, Int128.valueOf("10000000000000000000000000000000000000"), 2);
        Int128 twoTo126 = Int128.valueOf(TWO.pow(126));
        assertDivideAllSigns(twoTo126, 1, twoTo126, 2);

        // quotient exceeds 128 bits, remainder fits
        assertDivideAllSigns("10000000000000000000000000000000000000", 2, "1", 0);
        assertDivideAllSigns("20000000000000000000000000000000000000", 2, "3", 0);
        // maximum SQL decimal scale factor (38) where quotient is ~250 bits
        assertDivideAllSigns("10000000000000000000000000000000000000", 38, "3", 0);
        assertDivideAllSigns(MAX_DECIMAL, 38, Int128.ONE, 0);
        // rounding with equal dividend and divisor scale factors
        assertDivideAllSigns("2", 1, "5", 1);
        assertDivideAllSigns("3", 1, "5", 1);

        // multi-precision rounding edge cases:
        // short dividend (< divisor word length) with carry from low word, exactly 0.5 -> rounds to 1
        assertDivideAllSigns("2147483648", "4294967296");
        // unsigned last-word comparison (2^31 * 2 vs 0x80000000 in word 0, 1 in word 1 -> rounds to 0)
        assertDivideAllSigns("2147483648", "6442450944");
        // one-word divisor with unsigned remainder 2^31 -> rounds to 2
        assertDivideAllSigns("6442450943", "4294967295");

        // quotient boundary around ±2^127:
        // 2^127 + 2/6 truncates to 2^127 without rounding up (fits when negative, overflows when positive)
        assertDivideAllSigns("102084710076281539039012382229530463437", 1, "6", 0);
        // 2^127 + 6/8 truncates to 2^127 and rounds up to 2^127 + 1 (overflows for both signs)
        assertDivideAllSigns("136112946768375385385349842972707284583", 1, "8", 0);

        // Int128.MIN_VALUE dividend and divisor
        Int128 twoTo126Minus1 = Int128.valueOf(TWO.pow(126).subtract(BigInteger.ONE));
        Int128 largeDivisor = Int128.valueOf("10000000000000000000000000000000000000");

        assertDivide(Int128.MIN_VALUE, 0, Int128.ONE, 0);
        assertDivide(Int128.MIN_VALUE, 0, Int128.valueOf(-1), 0);
        assertDivide(Int128.MIN_VALUE, 0, Int128.valueOf(2), 0);
        assertDivide(Int128.MIN_VALUE, 0, Int128.valueOf(-2), 0);
        assertDivide(Int128.MIN_VALUE, 0, Int128.valueOf(3), 0);
        assertDivide(Int128.MIN_VALUE, 0, Int128.valueOf(-3), 0);
        assertDivide(Int128.MIN_VALUE, 0, Int128.MIN_VALUE, 0);
        assertDivide(Int128.MIN_VALUE, 0, Int128.MAX_VALUE, 0);

        assertDivide(Int128.ZERO, 0, Int128.MIN_VALUE, 0);
        assertDivide(Int128.MAX_VALUE, 0, Int128.MIN_VALUE, 0);
        assertDivide(negate(Int128.MAX_VALUE), 0, Int128.MIN_VALUE, 0);
        assertDivide(twoTo126, 0, Int128.MIN_VALUE, 0);
        assertDivide(negate(twoTo126), 0, Int128.MIN_VALUE, 0);
        assertDivide(twoTo126Minus1, 0, Int128.MIN_VALUE, 0);
        assertDivide(negate(twoTo126Minus1), 0, Int128.MIN_VALUE, 0);

        // Int128.MIN_VALUE with scale factors
        assertDivide(Int128.MIN_VALUE, 1, Int128.valueOf(10), 0);
        assertDivide(Int128.MIN_VALUE, 1, Int128.valueOf(-10), 0);
        assertDivide(Int128.MIN_VALUE, 1, Int128.valueOf(20), 0);
        assertDivide(Int128.MIN_VALUE, 1, Int128.valueOf(-20), 0);
        assertDivide(Int128.MIN_VALUE, 38, Int128.valueOf(3), 0);
        assertDivide(Int128.MIN_VALUE, 0, Int128.ONE, 1);
        assertDivide(Int128.MIN_VALUE, 0, Int128.valueOf(-1), 1);
        assertDivide(Int128.MIN_VALUE, 0, largeDivisor, 2);
        assertDivide(twoTo126, 5, Int128.MIN_VALUE, 5);
        assertDivide(twoTo126Minus1, 5, Int128.MIN_VALUE, 5);

        assertThatThrownBy(() -> divideRoundUp(0, 1, 0, 0, 0, 1))
                .isInstanceOf(ArithmeticException.class)
                .hasMessage("Division by zero");
    }

    @Test
    void testFloorDiv()
    {
        Int128 twoTo126 = Int128.valueOf(TWO.pow(126));
        Int128 negativeTwoTo126 = Int128.valueOf(TWO.pow(126).negate());

        assertThat(floorDiv(Int128.MIN_VALUE, Int128.ONE)).isEqualTo(Int128.MIN_VALUE);
        assertThatThrownBy(() -> floorDiv(Int128.MIN_VALUE, Int128.valueOf(-1)))
                .isInstanceOf(ArithmeticException.class)
                .hasMessage("Overflow");
        assertThat(floorDiv(Int128.MIN_VALUE, Int128.valueOf(2))).isEqualTo(negativeTwoTo126);
        assertThat(floorDiv(Int128.MIN_VALUE, Int128.valueOf(-2))).isEqualTo(twoTo126);
        assertThat(floorDiv(Int128.MIN_VALUE, Int128.valueOf(3))).isEqualTo(Int128.valueOf("-56713727820156410577229101238628035243"));
        assertThat(floorDiv(Int128.MIN_VALUE, Int128.valueOf(-3))).isEqualTo(Int128.valueOf("56713727820156410577229101238628035242"));
        assertThat(floorDiv(Int128.MIN_VALUE, Int128.MIN_VALUE)).isEqualTo(Int128.ONE);
        assertThat(floorDiv(Int128.MAX_VALUE, Int128.MIN_VALUE)).isEqualTo(Int128.valueOf(-1));
        assertThat(floorDiv(negate(Int128.MAX_VALUE), Int128.MIN_VALUE)).isEqualTo(Int128.ZERO);
        assertThat(floorDiv(Int128.ONE, Int128.MIN_VALUE)).isEqualTo(Int128.valueOf(-1));
        assertThat(floorDiv(Int128.valueOf(-1), Int128.MIN_VALUE)).isEqualTo(Int128.ZERO);
        assertThat(floorDiv(Int128.ZERO, Int128.MIN_VALUE)).isEqualTo(Int128.ZERO);
    }

    @Test
    public void testCompare()
    {
        assertCompare(Int128.valueOf(0), Int128.valueOf(0), 0);

        assertCompare(Int128.valueOf(0), Int128.valueOf(10), -1);
        assertCompare(Int128.valueOf(10), Int128.valueOf(0), 1);

        assertCompare(Int128.valueOf(-10), Int128.valueOf(-11), 1);
        assertCompare(Int128.valueOf(-11), Int128.valueOf(-11), 0);
        assertCompare(Int128.valueOf(-12), Int128.valueOf(-11), -1);

        assertCompare(Int128.valueOf(10), Int128.valueOf(11), -1);
        assertCompare(Int128.valueOf(11), Int128.valueOf(11), 0);
        assertCompare(Int128.valueOf(12), Int128.valueOf(11), 1);
    }

    @Test
    public void testCompareAbsolute()
    {
        assertThat(compareAbsolute(Int128.valueOf(5), Int128.valueOf(3))).isPositive();
        assertThat(compareAbsolute(Int128.valueOf(-5), Int128.valueOf(3))).isPositive();
        assertThat(compareAbsolute(Int128.valueOf(-3), Int128.valueOf(5))).isNegative();
        assertThat(compareAbsolute(Int128.valueOf(3), Int128.valueOf(-5))).isNegative();
        assertThat(compareAbsolute(Int128.valueOf(-5), Int128.valueOf(5))).isZero();
        assertThat(compareAbsolute(Int128.valueOf(-5), Int128.valueOf(-3))).isPositive();
        assertThat(compareAbsolute(Int128.valueOf(0), Int128.valueOf(-1))).isNegative();
        // -2^64 and 2^64 - 1
        assertThat(compareAbsolute(Int128.valueOf(-1, 0), Int128.valueOf(0, -1))).isPositive();
        assertThat(compareAbsolute(MIN_DECIMAL, MAX_DECIMAL)).isZero();
        assertThat(compareAbsolute(Int128.MIN_VALUE, Int128.MAX_VALUE)).isPositive();
        assertThat(compareAbsolute(Int128.MAX_VALUE, Int128.MIN_VALUE)).isNegative();
    }

    @Test
    public void testNegate()
    {
        assertThat(negate(negate(MIN_DECIMAL))).isEqualTo(MIN_DECIMAL);
        assertThat(negate(MIN_DECIMAL)).isEqualTo(MAX_DECIMAL);
        assertThat(negate(MAX_DECIMAL)).isEqualTo(MIN_DECIMAL);

        assertThat(negate(Int128.valueOf(1))).isEqualTo(Int128.valueOf(-1));
        assertThat(negate(Int128.valueOf(-1))).isEqualTo(Int128.valueOf(1));
    }

    @Test
    public void testIsNegative()
    {
        assertThat(MIN_DECIMAL.isNegative()).isTrue();
        assertThat(MAX_DECIMAL.isNegative()).isFalse();
        assertThat(Int128.ZERO.isNegative()).isFalse();
    }

    @Test
    public void testToString()
    {
        assertThat(Int128.ZERO.toString()).isEqualTo("0");
        assertThat(Int128.valueOf(1).toString()).isEqualTo("1");
        assertThat(Int128.valueOf(-1).toString()).isEqualTo("-1");
        assertThat(MAX_DECIMAL.toString()).isEqualTo(Decimals.MAX_UNSCALED_DECIMAL.toBigInteger().toString());
        assertThat(MIN_DECIMAL.toString()).isEqualTo(Decimals.MIN_UNSCALED_DECIMAL.toBigInteger().toString());
        assertThat(Int128.valueOf("1000000000000000000000000000000000000").toString()).isEqualTo("1000000000000000000000000000000000000");
        assertThat(Int128.valueOf("-1000000000002000000000000300000000000").toString()).isEqualTo("-1000000000002000000000000300000000000");
    }

    @Test
    public void testShiftLeftMultiPrecision()
    {
        assertThat(shiftLeftMultiPrecision(
                new int[] {
                        0b10100001010001011010000101000101, 0b01010110100101101011010101010101, 0b01010010111110001111100010101010,
                        0b11111111000000011010101010101011, 0b00000000000000000000000000000000,
                },
                4,
                0))
                .isEqualTo(new int[] {
                        0b10100001010001011010000101000101, 0b01010110100101101011010101010101, 0b01010010111110001111100010101010,
                        0b11111111000000011010101010101011, 0b00000000000000000000000000000000,
                });
        assertThat(shiftLeftMultiPrecision(
                new int[] {
                        0b10100001010001011010000101000101, 0b01010110100101101011010101010101, 0b01010010111110001111100010101010,
                        0b11111111000000011010101010101011, 0b00000000000000000000000000000000,
                },
                5,
                1))
                .isEqualTo(new int[] {
                        0b01000010100010110100001010001010, 0b10101101001011010110101010101011, 0b10100101111100011111000101010100,
                        0b11111110000000110101010101010110, 0b00000000000000000000000000000001,
                });
        assertThat(shiftLeftMultiPrecision(
                new int[] {
                        0b10100001010001011010000101000101, 0b01010110100101101011010101010101, 0b01010010111110001111100010101010,
                        0b11111111000000011010101010101011, 0b00000000000000000000000000000000,
                },
                5,
                31))
                .isEqualTo(new int[] {
                        0b10000000000000000000000000000000, 0b11010000101000101101000010100010, 0b00101011010010110101101010101010,
                        0b10101001011111000111110001010101, 0b1111111100000001101010101010101,
                });
        assertThat(shiftLeftMultiPrecision(
                new int[] {
                        0b10100001010001011010000101000101, 0b01010110100101101011010101010101, 0b01010010111110001111100010101010,
                        0b11111111000000011010101010101011, 0b00000000000000000000000000000000,
                },
                5,
                32))
                .isEqualTo(new int[] {
                        0b00000000000000000000000000000000, 0b10100001010001011010000101000101, 0b01010110100101101011010101010101,
                        0b01010010111110001111100010101010, 0b11111111000000011010101010101011,
                });
        assertThat(shiftLeftMultiPrecision(
                new int[] {
                        0b10100001010001011010000101000101, 0b01010110100101101011010101010101, 0b01010010111110001111100010101010,
                        0b11111111000000011010101010101011, 0b00000000000000000000000000000000, 0b00000000000000000000000000000000,
                },
                6,
                33))
                .isEqualTo(new int[] {
                        0b00000000000000000000000000000000, 0b01000010100010110100001010001010, 0b10101101001011010110101010101011,
                        0b10100101111100011111000101010100, 0b11111110000000110101010101010110, 0b00000000000000000000000000000001,
                });
        assertThat(shiftLeftMultiPrecision(
                new int[] {
                        0b10100001010001011010000101000101, 0b01010110100101101011010101010101, 0b01010010111110001111100010101010,
                        0b11111111000000011010101010101011, 0b00000000000000000000000000000000, 0b00000000000000000000000000000000,
                },
                6,
                37))
                .isEqualTo(new int[] {
                        0b00000000000000000000000000000000, 0b00101000101101000010100010100000, 0b11010010110101101010101010110100,
                        0b01011111000111110001010101001010, 0b11100000001101010101010101101010, 0b00000000000000000000000000011111,
                });
        assertThat(shiftLeftMultiPrecision(
                new int[] {
                        0b10100001010001011010000101000101, 0b01010110100101101011010101010101, 0b01010010111110001111100010101010,
                        0b11111111000000011010101010101011, 0b00000000000000000000000000000000, 0b00000000000000000000000000000000,
                },
                6,
                64))
                .isEqualTo(new int[] {
                        0b00000000000000000000000000000000, 0b00000000000000000000000000000000, 0b10100001010001011010000101000101,
                        0b01010110100101101011010101010101, 0b01010010111110001111100010101010, 0b11111111000000011010101010101011,
                });
    }

    @Test
    public void testShiftRightMultiPrecision()
    {
        assertThat(shiftRightMultiPrecision(
                new int[] {
                        0b10100001010001011010000101000101, 0b01010110100101101011010101010101, 0b01010010111110001111100010101010,
                        0b11111111000000011010101010101011, 0b00000000000000000000000000000000,
                },
                4,
                0))
                .isEqualTo(new int[] {
                        0b10100001010001011010000101000101, 0b01010110100101101011010101010101, 0b01010010111110001111100010101010,
                        0b11111111000000011010101010101011, 0b00000000000000000000000000000000,
                });
        assertThat(shiftRightMultiPrecision(
                new int[] {
                        0b00000000000000000000000000000000, 0b10100001010001011010000101000101, 0b01010110100101101011010101010101,
                        0b01010010111110001111100010101010, 0b11111111000000011010101010101011,
                },
                5,
                1))
                .isEqualTo(new int[] {
                        0b10000000000000000000000000000000, 0b11010000101000101101000010100010, 0b00101011010010110101101010101010,
                        0b10101001011111000111110001010101, 0b1111111100000001101010101010101,
                });
        assertThat(shiftRightMultiPrecision(
                new int[] {
                        0b00000000000000000000000000000000, 0b10100001010001011010000101000101, 0b01010110100101101011010101010101,
                        0b01010010111110001111100010101010, 0b11111111000000011010101010101011,
                },
                5,
                32))
                .isEqualTo(new int[] {
                        0b10100001010001011010000101000101, 0b01010110100101101011010101010101, 0b01010010111110001111100010101010,
                        0b11111111000000011010101010101011, 0b00000000000000000000000000000000,
                });
        assertThat(shiftRightMultiPrecision(
                new int[] {
                        0b00000000000000000000000000000000, 0b00000000000000000000000000000000, 0b10100001010001011010000101000101,
                        0b01010110100101101011010101010101, 0b01010010111110001111100010101010, 0b11111111000000011010101010101011,
                },
                6,
                33))
                .isEqualTo(new int[] {
                        0b10000000000000000000000000000000, 0b11010000101000101101000010100010, 0b00101011010010110101101010101010,
                        0b10101001011111000111110001010101, 0b01111111100000001101010101010101, 0b00000000000000000000000000000000,
                });
        assertThat(shiftRightMultiPrecision(
                new int[] {
                        0b00000000000000000000000000000000, 0b00000000000000000000000000000000, 0b10100001010001011010000101000101,
                        0b01010110100101101011010101010101, 0b01010010111110001111100010101010, 0b11111111000000011010101010101011,
                },
                6,
                37))
                .isEqualTo(new int[] {
                        0b00101000000000000000000000000000, 0b10101101000010100010110100001010, 0b01010010101101001011010110101010,
                        0b01011010100101111100011111000101, 0b00000111111110000000110101010101, 0b00000000000000000000000000000000,
                });
        assertThat(shiftRightMultiPrecision(
                new int[] {
                        0b00000000000000000000000000000000, 0b00000000000000000000000000000000, 0b10100001010001011010000101000101,
                        0b01010110100101101011010101010101, 0b01010010111110001111100010101010, 0b11111111000000011010101010101011,
                },
                6,
                64))
                .isEqualTo(new int[] {
                        0b10100001010001011010000101000101, 0b01010110100101101011010101010101, 0b01010010111110001111100010101010,
                        0b11111111000000011010101010101011, 0b00000000000000000000000000000000, 0b00000000000000000000000000000000,
                });
    }

    @Test
    public void testShiftLeft()
    {
        assertThat(shiftLeft(Int128.valueOf(0xEFDCBA0987654321L, 0x1234567890ABCDEFL), 0)).isEqualTo(Int128.valueOf(0xEFDCBA0987654321L, 0x1234567890ABCDEFL));
        assertThat(shiftLeft(Int128.valueOf(0xEFDCBA0987654321L, 0x1234567890ABCDEFL), 1)).isEqualTo(Int128.valueOf(0xDFB974130ECA8642L, 0x2468ACF121579BDEL));
        assertThat(shiftLeft(Int128.valueOf(0x00DCBA0987654321L, 0x1234567890ABCDEFL), 8)).isEqualTo(Int128.valueOf(0xDCBA098765432112L, 0x34567890ABCDEF00L));
        assertThat(shiftLeft(Int128.valueOf(0x0000BA0987654321L, 0x1234567890ABCDEFL), 16)).isEqualTo(Int128.valueOf(0xBA09876543211234L, 0x567890ABCDEF0000L));
        assertThat(shiftLeft(Int128.valueOf(0x0000000087654321L, 0x1234567890ABCDEFL), 32)).isEqualTo(Int128.valueOf(0x8765432112345678L, 0x90ABCDEF00000000L));
        assertThat(shiftLeft(Int128.valueOf(0L, 0x1234567890ABCDEFL), 64)).isEqualTo(Int128.valueOf(0x1234567890ABCDEFL, 0x0000000000000000L));
        assertThat(shiftLeft(Int128.valueOf(0L, 0x0034567890ABCDEFL), 64 + 8)).isEqualTo(Int128.valueOf(0x34567890ABCDEF00L, 0x0000000000000000L));
        assertThat(shiftLeft(Int128.valueOf(0L, 0x000000000000CDEFL), 64 + 48)).isEqualTo(Int128.valueOf(0xCDEF000000000000L, 0x0000000000000000L));
        assertThat(shiftLeft(Int128.valueOf(0L, 0x1L), 64 + 63)).isEqualTo(Int128.valueOf(0x8000000000000000L, 0x0000000000000000L));

        assertShiftLeft(new BigInteger("446319580078125"), 19);

        assertShiftLeft(TWO.pow(1), 10);
        assertShiftLeft(TWO.pow(5).add(TWO.pow(1)), 10);
        assertShiftLeft(TWO.pow(1), 100);
        assertShiftLeft(TWO.pow(5).add(TWO.pow(1)), 100);

        assertShiftLeft(TWO.pow(70), 30);
        assertShiftLeft(TWO.pow(70).add(TWO.pow(1)), 30);

        assertShiftLeft(TWO.pow(106), 20);
        assertShiftLeft(TWO.pow(106).add(TWO.pow(1)), 20);
    }

    @Test
    public void testAbsExact()
    {
        assertThat(Int128Math.absExact(Int128.ZERO))
                .isEqualTo(Int128.ZERO);

        assertThat(Int128Math.absExact(Int128.valueOf(1)))
                .isEqualTo(Int128.valueOf(1));

        assertThat(Int128Math.absExact(Int128.valueOf(-1)))
                .isEqualTo(Int128.valueOf(1));

        assertThat(Int128Math.absExact(Int128.MAX_VALUE))
                .isEqualTo(Int128.MAX_VALUE);

        assertThat(Int128Math.absExact(Int128.valueOf(0xC000000000000000L, 0)))
                .isEqualTo(negate(Int128.valueOf(0xC000000000000000L, 0)));

        assertThatThrownBy(() -> Int128Math.absExact(Int128.MIN_VALUE))
                .isInstanceOf(ArithmeticException.class);
    }

    private void assertAdd(Int128 left, Int128 right, Int128 result)
    {
        long[] resultArray = new long[2];
        add(left.getHigh(),
                left.getLow(),
                right.getHigh(),
                right.getLow(),
                resultArray,
                0);
        assertThat(Int128.valueOf(resultArray[0], resultArray[1]).toBigInteger()).isEqualTo(result.toBigInteger());
    }

    private static void assertInt128ToLongOverflows(BigInteger value)
    {
        Int128 decimal = Int128.valueOf(value);
        assertThatThrownBy(decimal::toLongExact)
                .isInstanceOf(ArithmeticException.class)
                .hasMessage("Overflow");
    }

    private static void assertMultiplyOverflows(Int128 left, Int128 right)
    {
        assertThatThrownBy(() -> multiply(left, right))
                .isInstanceOf(ArithmeticException.class)
                .hasMessage("Overflow");
    }

    private static void assertRescaleOverflows(Int128 decimal, int rescaleFactor)
    {
        assertThatThrownBy(() -> rescale(decimal, rescaleFactor))
                .isInstanceOf(ArithmeticException.class)
                .hasMessage("Overflow");
    }

    private static void assertCompare(Int128 left, Int128 right, int expectedResult)
    {
        assertThat(left.compareTo(right)).isEqualTo(expectedResult);
        assertThat(Int128.compare(left.getHigh(), left.getLow(), right.getHigh(), right.getLow())).isEqualTo(expectedResult);
    }

    private static void assertConvertsUnscaledBigIntegerToDecimal(BigInteger value)
    {
        assertThat(Int128.valueOf(value).toBigInteger()).isEqualTo(value);
    }

    private static void assertConvertsUnscaledLongToDecimal(long value)
    {
        assertThat(Int128.valueOf(value).toLongExact()).isEqualTo(value);
        assertThat(Int128.valueOf(value)).isEqualTo(Int128.valueOf(BigInteger.valueOf(value)));
    }

    private static void assertShiftRight(Int128 decimal, int rightShifts, boolean roundUp, Int128 expectedResult)
    {
        long[] result = new long[] {-1, -1};
        shiftRight(decimal.getHigh(), decimal.getLow(), rightShifts, roundUp, result, 0);
        assertThat(Int128.valueOf(result)).isEqualTo(expectedResult);

        long[] offsetResult = new long[] {-1, -1, -1};
        shiftRight(decimal.getHigh(), decimal.getLow(), rightShifts, roundUp, offsetResult, 1);
        assertThat(offsetResult).containsExactly(-1, expectedResult.getHigh(), expectedResult.getLow());
    }

    private static void assertDivideAllSigns(int[] dividend, int[] divisor)
    {
        assertDivideAllSigns(valueOf(dividend), 0, valueOf(divisor), 0);
    }

    private void assertShiftLeft(BigInteger value, int leftShifts)
    {
        Int128 decimal = Int128.valueOf(value);
        BigInteger expectedResult = value.multiply(TWO.pow(leftShifts));
        decimal = shiftLeft(decimal, leftShifts);
        assertThat(decimal.toBigInteger()).isEqualTo(expectedResult);
    }

    private static void assertDivideAllSigns(String dividend, String divisor)
    {
        assertDivideAllSigns(dividend, 0, divisor, 0);
    }

    private static void assertDivideAllSigns(String dividend, int dividendRescaleFactor, String divisor, int divisorRescaleFactor)
    {
        assertDivideAllSigns(Int128.valueOf(dividend), dividendRescaleFactor, Int128.valueOf(divisor), divisorRescaleFactor);
    }

    private static void assertDivideAllSigns(Int128 dividend, int dividendRescaleFactor, Int128 divisor, int divisorRescaleFactor)
    {
        assertDivide(dividend, dividendRescaleFactor, divisor, divisorRescaleFactor);
        if (!divisor.isZero()) {
            assertDivide(dividend, dividendRescaleFactor, negate(divisor), divisorRescaleFactor);
        }
        if (!dividend.isZero()) {
            assertDivide(negate(dividend), dividendRescaleFactor, divisor, divisorRescaleFactor);
        }
        if (!dividend.isZero() && !divisor.isZero()) {
            assertDivide(negate(dividend), dividendRescaleFactor, negate(divisor), divisorRescaleFactor);
        }
    }

    private static void assertDivide(Int128 dividend, int dividendRescaleFactor, Int128 divisor, int divisorRescaleFactor)
    {
        BigInteger dividendBigInteger = dividend.toBigInteger();
        BigInteger divisorBigInteger = divisor.toBigInteger();
        BigInteger rescaledDividend = dividendBigInteger.multiply(bigIntegerTenToNth(dividendRescaleFactor));
        BigInteger rescaledDivisor = divisorBigInteger.multiply(bigIntegerTenToNth(divisorRescaleFactor));

        BigInteger expectedQuotient = new BigDecimal(rescaledDividend).divide(new BigDecimal(rescaledDivisor), RoundingMode.HALF_UP).toBigIntegerExact();
        BigInteger expectedRemainder = rescaledDividend.remainder(rescaledDivisor);

        boolean quotientOverflowIsExpected = dividendRescaleFactor >= MAX_PRECISION
                || divisorRescaleFactor >= MAX_PRECISION
                || !fitsInInt128(expectedQuotient);
        boolean remainderOverflowIsExpected = !fitsInInt128(expectedRemainder);

        String expression = "%s / %s ([%s * 10^%d] / [%s * 10^%d])".formatted(
                rescaledDividend,
                rescaledDivisor,
                dividendBigInteger,
                dividendRescaleFactor,
                divisorBigInteger,
                divisorRescaleFactor);

        if (quotientOverflowIsExpected) {
            assertThatThrownBy(() -> divideRoundUp(
                    dividend.getHigh(),
                    dividend.getLow(),
                    dividendRescaleFactor,
                    divisor.getHigh(),
                    divisor.getLow(),
                    divisorRescaleFactor))
                    .as("quotient of %s", expression)
                    .isInstanceOf(ArithmeticException.class)
                    .hasMessage("Overflow");
        }
        else {
            Int128 quotient = divideRoundUp(
                    dividend.getHigh(),
                    dividend.getLow(),
                    dividendRescaleFactor,
                    divisor.getHigh(),
                    divisor.getLow(),
                    divisorRescaleFactor);
            assertThat(quotient.toBigInteger())
                    .as("quotient of %s", expression)
                    .isEqualTo(expectedQuotient);
        }

        if (remainderOverflowIsExpected) {
            assertThatThrownBy(() -> remainder(
                    dividend.getHigh(),
                    dividend.getLow(),
                    dividendRescaleFactor,
                    divisor.getHigh(),
                    divisor.getLow(),
                    divisorRescaleFactor))
                    .as("remainder of %s", expression)
                    .isInstanceOf(ArithmeticException.class)
                    .hasMessage("Overflow");
        }
        else {
            Int128 remainder = remainder(
                    dividend.getHigh(),
                    dividend.getLow(),
                    dividendRescaleFactor,
                    divisor.getHigh(),
                    divisor.getLow(),
                    divisorRescaleFactor);
            assertThat(remainder.toBigInteger())
                    .as("remainder of %s", expression)
                    .isEqualTo(expectedRemainder);
        }
    }

    private static boolean fitsInInt128(BigInteger value)
    {
        return value.compareTo(Int128.MIN_VALUE.toBigInteger()) >= 0
                && value.compareTo(Int128.MAX_VALUE.toBigInteger()) <= 0;
    }

    private static boolean isShort(BigInteger value)
    {
        return value.bitLength() < Long.SIZE;
    }

    private static void assertMultiply(BigInteger a, long b, BigInteger result)
    {
        assertMultiply(a, BigInteger.valueOf(b), result);
    }

    private static void assertMultiply(BigInteger a, long b, long result)
    {
        assertMultiply(a, BigInteger.valueOf(b), BigInteger.valueOf(result));
    }

    private static void assertMultiply(long a, long b, BigInteger result)
    {
        assertMultiply(BigInteger.valueOf(a), b, result);
    }

    private static void assertMultiply(long a, long b, long result)
    {
        assertMultiply(a, b, BigInteger.valueOf(result));
    }

    private static void assertMultiply(BigInteger a, BigInteger b, BigInteger result)
    {
        assertThat(Int128.valueOf(result)).isEqualTo(multiply(Int128.valueOf(a), Int128.valueOf(b)));
        if (isShort(a) && isShort(b)) {
            assertThat(Int128.valueOf(result)).isEqualTo(multiply(a.longValue(), b.longValue()));
        }
        if (isShort(a) && !isShort(b)) {
            assertThat(Int128.valueOf(result)).isEqualTo(multiply(Int128.valueOf(b), a.longValue()));
        }
        if (!isShort(a) && isShort(b)) {
            assertThat(Int128.valueOf(result)).isEqualTo(multiply(Int128.valueOf(a), b.longValue()));
        }
    }

    private static void assertRescale(Int128 decimal, int rescale, Int128 expected)
    {
        assertThat(rescale(decimal, rescale)).isEqualTo(expected);

        // test non-zero offset
        long[] result = new long[3];
        rescale(decimal.getHigh(), decimal.getLow(), rescale, result, 1);
        assertThat(Int128.valueOf(result[1], result[2])).isEqualTo(expected);
    }

    private static void assertRescaleTruncate(Int128 decimal, int rescale, Int128 expected)
    {
        assertThat(rescaleTruncate(decimal, rescale)).isEqualTo(expected);

        // test non-zero offset
        long[] result = new long[3];
        rescaleTruncate(decimal.getHigh(), decimal.getLow(), rescale, result, 1);
        assertThat(Int128.valueOf(result[1], result[2])).isEqualTo(expected);
    }

    private static Int128 shiftLeft(Int128 value, int shift)
    {
        long[] parts = value.toLongArray();
        Int128Math.shiftLeft(parts, shift);
        return Int128.valueOf(parts);
    }

    private static Int128 valueOf(int[] value)
    {
        checkArgument(value.length == 4, "Expected int[4]");
        return Int128.valueOf(
                (((long) value[3]) << 32) | toUnsignedLong(value[2]),
                (((long) value[1]) << 32) | toUnsignedLong(value[0]));
    }
}
