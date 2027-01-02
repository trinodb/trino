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
package io.trino.operator;

import com.google.common.collect.HashMultiset;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Multiset;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.MemoryReservationHandler;
import io.trino.operator.FlatSortCodecCompiler.CompiledSort;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.PageSortBuffer;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.DictionaryId;
import io.trino.spi.block.LongArrayBlockBuilder;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.TrinoNumber.NotANumber;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.FlatSortBuffer.TILE_ROWS;
import static io.trino.operator.FlatSortKeyLayout.STRING_SEGMENT_BYTES;
import static io.trino.operator.FlatSortPageSorter.createTestingPageSorter;
import static io.trino.operator.FlatSortRadixSorter.INSERTION_SORT_MAX_ENTRIES;
import static io.trino.operator.FlatSortRadixSorter.SMALL_SORT_MAX_ENTRIES;
import static io.trino.operator.FlatSortRowLayout.SHORT_STRING_MAX_LENGTH;
import static io.trino.operator.PagesIndex.TestingFactory.TYPE_OPERATORS;
import static io.trino.spi.block.DictionaryId.randomDictionaryId;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.LongTimestampWithTimeZone.fromEpochMillisAndFraction;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.createTimeType;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_DAY;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.IpAddressType.IPADDRESS;
import static io.trino.type.JsonType.JSON;
import static io.trino.util.StructuralTestUtil.mapType;
import static java.lang.Double.doubleToRawLongBits;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Math.ceilDiv;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/**
 * Compares {@link FlatSortBuffer} against {@code PagesIndex}: the sort key sequence must match exactly, and within each
 * run of equal sort keys the full rows must match as multisets, since the sorts may order ties differently. Every
 * case runs with the buffer's default thresholds, which sort up to
 * {@link FlatSortRadixSorter#SMALL_SORT_MAX_ENTRIES} rows with a comparison sort of the entries, and with the radix
 * sort at every size.
 */
public class TestFlatSortBuffer
{
    private static final FlatSortCodecCompiler COMPILER = new FlatSortCodecCompiler(TYPE_OPERATORS);
    private static final List<Variant> VARIANTS = ImmutableList.of(
            new Variant("default thresholds", FlatSortBuffer::new),
            new Variant("radix only", compiledSort -> new FlatSortBuffer(compiledSort, 0)));
    private static final int[] MIXED_STRING_LENGTHS = {0, 1, 2, 3, 4, 12, 13, 20};
    // a map key derived from the key position, so the keys of a map are distinct
    private static final ValueWriter VARCHAR_KEY = key -> VARCHAR.writeSlice(key, utf8Slice("key " + key.getPositionCount()));

    @Test
    public void testNumericKeys()
    {
        Random random = new Random(1);
        List<Object> bigints = values(random, 3000, ImmutableList.of(Long.MIN_VALUE, Long.MAX_VALUE, -1L, 0L, 1L), random::nextLong);
        List<Object> integers = values(random, 3000, ImmutableList.of((long) Integer.MIN_VALUE, (long) Integer.MAX_VALUE, -1L, 0L, 1L), () -> (long) random.nextInt());
        List<Object> doubles = values(random, 3000, ImmutableList.of(Double.NaN, Double.longBitsToDouble(0xFFF8_0000_0000_0001L), -0.0, 0.0, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.MIN_VALUE, -Double.MIN_VALUE, Double.MAX_VALUE, -Double.MAX_VALUE), () -> random.nextGaussian() * 1e6);
        List<Object> reals = values(random, 3000, ImmutableList.of(Float.NaN, Float.intBitsToFloat(0xFFC0_0001), -0.0f, 0.0f, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, Float.MIN_VALUE, -Float.MAX_VALUE), () -> (float) random.nextGaussian());
        List<TestPages> cases = ImmutableList.of(
                columnPages(ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(bigints, rowNumbers(3000)), 1000),
                columnPages(ImmutableList.of(INTEGER, BIGINT), ImmutableList.of(integers, rowNumbers(3000)), 1000),
                columnPages(ImmutableList.of(DOUBLE, BIGINT), ImmutableList.of(doubles, rowNumbers(3000)), 1000),
                columnPages(ImmutableList.of(REAL, BIGINT), ImmutableList.of(reals, rowNumbers(3000)), 1000));
        for (SortOrder sortOrder : SortOrder.values()) {
            for (TestPages data : cases) {
                assertSortsLikePagesIndex(data, ImmutableList.of(0), ImmutableList.of(sortOrder));
            }
        }
    }

    @Test
    public void testVarcharKeys()
    {
        Random random = new Random(2);
        List<Object> strings = new ArrayList<>();
        for (String value : ImmutableList.of("", "\0", "\0\0", "a", "a\0", "ab", "ab\0", "abcdefghijk", "abcdefghijk\0", "abcdefghijkl", "\u00e9", "\uffff")) {
            strings.add(utf8Slice(value));
        }
        strings.add(wrappedBuffer(new byte[] {(byte) 0x80}));
        strings.add(wrappedBuffer(new byte[] {(byte) 0xFF, 0}));
        strings.add(wrappedBuffer(new byte[] {0x7F}));
        // common prefixes that end inside, at and after the data bytes of a segment, and span several segments
        for (int prefixLength : new int[] {8, STRING_SEGMENT_BYTES, STRING_SEGMENT_BYTES + 1, 2 * STRING_SEGMENT_BYTES, 2 * STRING_SEGMENT_BYTES + 1, 40, 300}) {
            byte[] prefix = randomBytes(random, prefixLength);
            for (int i = 0; i < 60; i++) {
                byte[] value = Arrays.copyOf(prefix, prefixLength + random.nextInt(16));
                for (int j = prefixLength; j < value.length; j++) {
                    value[j] = (byte) (random.nextInt(4) == 0 ? 0 : random.nextInt(256));
                }
                strings.add(wrappedBuffer(value));
            }
        }
        int rows = 4 * strings.size();
        List<Object> keys = values(random, rows, strings, () -> wrappedBuffer(randomBytes(random, random.nextInt(20))));
        TestPages varchars = columnPages(ImmutableList.of(VARCHAR, BIGINT), ImmutableList.of(keys, rowNumbers(rows)), 777);
        for (SortOrder sortOrder : SortOrder.values()) {
            assertSortsLikePagesIndex(varchars, ImmutableList.of(0), ImmutableList.of(sortOrder));
        }
        assertSortsLikePagesIndex(columnPages(ImmutableList.of(VARBINARY, BIGINT), ImmutableList.of(keys, rowNumbers(rows)), 777), ImmutableList.of(0), ImmutableList.of(DESC_NULLS_LAST));
    }

    @Test
    public void testMultipleKeys()
    {
        Random random = new Random(3);
        int rows = 4000;
        // a full 64-bit first key leaves 30 value bits of the second in segment 0
        List<Object> leading = values(random, rows, ImmutableList.of(Long.MIN_VALUE, Long.MAX_VALUE), () -> (long) random.nextInt(50));
        List<Object> trailing = values(random, rows, ImmutableList.of(Long.MIN_VALUE, Long.MAX_VALUE, 0L), () -> random.nextLong() >> random.nextInt(64));
        List<Object> smallIntegers = values(random, rows, ImmutableList.of(), () -> (long) random.nextInt(3));
        List<Object> lowCardinalityStrings = values(random, rows, ImmutableList.of(utf8Slice("")), () -> utf8Slice("same prefix " + random.nextInt(4)));
        // short strings kept in their slots, and long ones with a second segment, whose bytes follow the first key's
        List<Object> shortOrLongStrings = values(random, rows, ImmutableList.of(utf8Slice("")), () -> utf8Slice("y".repeat(12 * random.nextInt(2)) + random.nextInt(3)));
        List<Object> doubles = values(random, rows, ImmutableList.of(Double.NaN, -0.0, 0.0), () -> (double) random.nextInt(5));
        List<Object> reals = values(random, rows, ImmutableList.of(Float.NaN, -0.0f), () -> (float) random.nextInt(5));
        // strings of 0 to 3 bytes kept in their slots, and longer ones in the row's region
        List<Object> mixedLengthStrings = values(random, rows, ImmutableList.of(), () -> utf8Slice("abcdefghijklmnopqrst".substring(0, MIXED_STRING_LENGTHS[random.nextInt(MIXED_STRING_LENGTHS.length)])));
        List<Object> chars = values(random, rows, ImmutableList.of(utf8Slice("")), () -> utf8Slice("ababab".substring(random.nextInt(2), 1 + random.nextInt(5))));
        List<Object> numbers = values(random, rows, ImmutableList.of(number("123456789012345678901234567890")), () -> number(random.nextInt(3) + "." + random.nextInt(3)));
        // no string reaches the row's region, so no variable-width chunk is allocated
        Supplier<Object> shortString = () -> utf8Slice("abc".substring(random.nextInt(2), 1 + random.nextInt(3)));
        List<Object> shortStrings = values(random, rows, ImmutableList.of(utf8Slice("")), shortString);
        List<Object> otherShortStrings = values(random, rows, ImmutableList.of(utf8Slice("")), shortString);
        TestPages bigints = columnPages(ImmutableList.of(BIGINT, BIGINT, BIGINT), ImmutableList.of(leading, trailing, rowNumbers(rows)), 1000);
        TestPages stringBetweenPrefixes = columnPages(ImmutableList.of(INTEGER, VARCHAR, DOUBLE, BIGINT), ImmutableList.of(smallIntegers, lowCardinalityStrings, doubles, rowNumbers(rows)), 1000);
        TestPages splitKey = columnPages(ImmutableList.of(DOUBLE, REAL, INTEGER, BIGINT), ImmutableList.of(doubles, reals, smallIntegers, rowNumbers(rows)), 1000);
        TestPages twoStrings = columnPages(ImmutableList.of(VARCHAR, VARCHAR, BIGINT), ImmutableList.of(lowCardinalityStrings, shortOrLongStrings, rowNumbers(rows)), 1000);
        TestPages stringThenChar = columnPages(ImmutableList.of(VARCHAR, createCharType(5), BIGINT), ImmutableList.of(mixedLengthStrings, chars, rowNumbers(rows)), 1000);
        TestPages stringThenNumber = columnPages(ImmutableList.of(VARCHAR, NUMBER, BIGINT), ImmutableList.of(mixedLengthStrings, numbers, rowNumbers(rows)), 1000);
        TestPages shortStringsOnly = columnPages(ImmutableList.of(VARCHAR, VARCHAR, BIGINT), ImmutableList.of(shortStrings, otherShortStrings, rowNumbers(rows)), 1000);
        for (SortOrder first : SortOrder.values()) {
            for (SortOrder second : ImmutableList.of(ASC_NULLS_LAST, DESC_NULLS_FIRST)) {
                assertSortsLikePagesIndex(bigints, ImmutableList.of(0, 1), ImmutableList.of(first, second));
                // a string key starts its own segment and is followed by a prefix segment
                assertSortsLikePagesIndex(stringBetweenPrefixes, ImmutableList.of(0, 1, 2), ImmutableList.of(first, second, first));
                // 65 + 33 bits: the REAL key does not fit segment 0 and is encoded again in segment 1
                assertSortsLikePagesIndex(splitKey, ImmutableList.of(0, 1, 2), ImmutableList.of(first, second, second));
                // the second string key is read past the bytes of the first in each row's variable-width region
                assertSortsLikePagesIndex(twoStrings, ImmutableList.of(0, 1), ImmutableList.of(first, second));
                // a CHAR or NUMBER key, kept in the generic flat format, is read past the bytes of a string key
                assertSortsLikePagesIndex(stringThenChar, ImmutableList.of(0, 1), ImmutableList.of(first, second));
                assertSortsLikePagesIndex(stringThenNumber, ImmutableList.of(0, 1), ImmutableList.of(first, second));
                // every string is kept in its slot
                assertSortsLikePagesIndex(shortStringsOnly, ImmutableList.of(0, 1), ImmutableList.of(first, second));
            }
        }
    }

    @Test
    public void testOtherFixedWidthKeyTypes()
    {
        // SMALLINT, TINYINT and BOOLEAN, CHAR, which compares as if padded with spaces, TIMESTAMP WITH TIME ZONE, which
        // compares by instant whatever the zone, TIME and short DECIMAL
        Random random = new Random(14);
        int rows = 4000;
        Type charType = createCharType(5);
        Type shortTimestampWithTimeZone = createTimestampWithTimeZoneType(3);
        Type longTimestampWithTimeZone = createTimestampWithTimeZoneType(9);
        Type time = createTimeType(12);
        Type shortDecimal = createDecimalType(10, 2);
        List<Object> smallIntegers = values(random, rows, ImmutableList.of(), () -> (long) random.nextInt(3));
        List<Object> smallints = values(random, rows, ImmutableList.of((long) Short.MIN_VALUE, (long) Short.MAX_VALUE, -1L, 0L), () -> (long) random.nextInt(3));
        List<Object> tinyints = values(random, rows, ImmutableList.of((long) Byte.MIN_VALUE, (long) Byte.MAX_VALUE, -1L, 0L), () -> (long) random.nextInt(3));
        List<Object> booleans = values(random, rows, ImmutableList.of(), random::nextBoolean);
        List<Object> chars = values(random, rows, ImmutableList.of(utf8Slice(""), utf8Slice("a"), utf8Slice("a\0"), utf8Slice("a\u001f"), utf8Slice("ab"), utf8Slice("\u00e9")), () -> utf8Slice("c" + random.nextInt(3)));
        List<Object> shortInstants = values(
                random,
                rows,
                ImmutableList.of(packDateTimeWithZone(1000, "UTC"), packDateTimeWithZone(1000, "America/Los_Angeles"), packDateTimeWithZone(-1000, "Asia/Kolkata")),
                () -> packDateTimeWithZone(random.nextInt(3) * 1000L, random.nextBoolean() ? "UTC" : "Europe/Warsaw"));
        List<Object> longInstants = values(
                random,
                rows,
                ImmutableList.of(fromEpochMillisAndFraction(1000, 5_000, getTimeZoneKey("UTC")), fromEpochMillisAndFraction(1000, 5_000, getTimeZoneKey("Asia/Kolkata"))),
                () -> fromEpochMillisAndFraction(random.nextInt(3) * 1000L, random.nextInt(2) * 1000, getTimeZoneKey(random.nextBoolean() ? "UTC" : "Europe/Warsaw")));
        List<Object> times = values(random, rows, ImmutableList.of(0L, PICOSECONDS_PER_DAY - 1), () -> random.nextInt(3) * 1_000_000_000_001L);
        List<Object> shortDecimals = values(random, rows, ImmutableList.of(-9_999_999_999L, 9_999_999_999L, 0L), () -> (long) random.nextInt(3) - 1);
        TestPages smallTypes = columnPages(
                ImmutableList.of(BIGINT, SMALLINT, TINYINT, BOOLEAN, BIGINT),
                ImmutableList.of(smallIntegers, smallints, tinyints, booleans, rowNumbers(rows)),
                1000);
        TestPages otherTypes = columnPages(
                ImmutableList.of(BIGINT, charType, shortTimestampWithTimeZone, time, longTimestampWithTimeZone, shortDecimal, BIGINT),
                ImmutableList.of(smallIntegers, chars, shortInstants, times, longInstants, shortDecimals, rowNumbers(rows)),
                1000);
        for (SortOrder sortOrder : SortOrder.values()) {
            assertSortsLikePagesIndex(smallTypes, ImmutableList.of(0, 1, 2, 3), nCopies(4, sortOrder));
            assertSortsLikePagesIndex(otherTypes, ImmutableList.of(0, 1, 2, 3), nCopies(4, sortOrder));
            assertSortsLikePagesIndex(otherTypes, ImmutableList.of(4, 5, 0), nCopies(3, sortOrder));
        }
    }

    @Test
    public void testDuplicateKeys()
    {
        Random random = new Random(4);
        int rows = 3000;
        List<Object> constant = values(random, rows, ImmutableList.of(), () -> 42L);
        List<Object> constantString = values(random, rows, ImmutableList.of(), () -> utf8Slice("all rows share this 31 byte key"));
        List<TestPages> cases = ImmutableList.of(
                columnPages(ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(constant, rowNumbers(rows)), 1000),
                columnPages(ImmutableList.of(VARCHAR, BIGINT), ImmutableList.of(constantString, rowNumbers(rows)), 1000));
        for (SortOrder sortOrder : ImmutableList.of(ASC_NULLS_LAST, DESC_NULLS_FIRST)) {
            for (TestPages data : cases) {
                assertSortsLikePagesIndex(data, ImmutableList.of(0), ImmutableList.of(sortOrder));
            }
        }
    }

    @Test
    public void testLongSharedPrefixKeys()
    {
        Random random = new Random(15);
        int rows = 3000;
        // equal keys, keys that differ only in their last byte, and a 600 KB prefix of them, so long that the radix sort
        // reaches its recursion depth limit and compares the rows still tied
        byte[] longKey = randomBytes(random, 1 << 20);
        longKey[longKey.length - 1] = 0x10;
        byte[] smallerLastByte = longKey.clone();
        smallerLastByte[longKey.length - 1] = 0x0F;
        byte[] largerLastByte = longKey.clone();
        largerLastByte[longKey.length - 1] = 0x11;
        List<Object> longKeys = Arrays.asList(
                wrappedBuffer(longKey),
                wrappedBuffer(largerLastByte),
                null,
                wrappedBuffer(longKey),
                wrappedBuffer(Arrays.copyOf(longKey, 600_000)),
                utf8Slice("short"),
                wrappedBuffer(smallerLastByte));
        TestPages longKeyPages = columnPages(ImmutableList.of(VARCHAR, BIGINT), ImmutableList.of(longKeys, rowNumbers(longKeys.size())), 1000);
        for (SortOrder sortOrder : SortOrder.values()) {
            assertSortsLikePagesIndex(longKeyPages, ImmutableList.of(0), ImmutableList.of(sortOrder));
        }

        // strings that tie after a long shared prefix are ordered by the DOUBLE key after them, NaN and nulls included.
        // A bucket of tied rows that does not split extends to the next segment in a loop, without recursing, but a
        // bucket of at most INSERTION_SORT_MAX_ENTRIES rows recurses once per segment, so with the 1000-byte prefix the
        // radix-only variant reaches the recursion depth limit and orders the rows still tied by comparing them from
        // the string key on
        List<Object> doubles = values(random, rows, ImmutableList.of(Double.NaN, -0.0, 0.0, Double.NEGATIVE_INFINITY), () -> (double) random.nextInt(3));
        for (int prefixLength : new int[] {120, 1000}) {
            byte[] prefix = randomBytes(random, prefixLength);
            List<Object> prefixed = values(random, rows, ImmutableList.of(), () -> {
                byte[] value = Arrays.copyOf(prefix, prefixLength + 1);
                value[prefixLength] = (byte) random.nextInt(3);
                return wrappedBuffer(value);
            });
            List<TestPages> cases = new ArrayList<>();
            cases.add(columnPages(ImmutableList.of(VARCHAR, DOUBLE, BIGINT), ImmutableList.of(prefixed, doubles, rowNumbers(rows)), 1000));
            if (prefixLength == 1000) {
                List<Object> fewPrefixed = new ArrayList<>();
                List<Object> fewDoubles = new ArrayList<>();
                for (int row = 0; row < INSERTION_SORT_MAX_ENTRIES; row++) {
                    byte[] value = Arrays.copyOf(prefix, prefixLength + 1);
                    value[prefixLength] = (byte) (row % 2);
                    fewPrefixed.add(wrappedBuffer(value));
                    fewDoubles.add(switch (row % 8) {
                        case 0 -> Double.NaN;
                        case 1 -> -0.0;
                        case 2 -> 0.0;
                        case 3 -> null;
                        default -> (double) (row % 3);
                    });
                }
                cases.add(columnPages(ImmutableList.of(VARCHAR, DOUBLE, BIGINT), ImmutableList.of(fewPrefixed, fewDoubles, rowNumbers(INSERTION_SORT_MAX_ENTRIES)), 1000));
            }
            for (SortOrder sortOrder : SortOrder.values()) {
                for (TestPages data : cases) {
                    assertSortsLikePagesIndex(data, ImmutableList.of(0, 1), ImmutableList.of(sortOrder, sortOrder));
                }
            }
        }
    }

    @Test
    public void testRowCounts()
    {
        assertSortsLikePagesIndex(new TestPages(ImmutableList.of(BIGINT), ImmutableList.of()), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
        assertSortsLikePagesIndex(new TestPages(ImmutableList.of(BIGINT), ImmutableList.of(new Page(createLongsBlock(ImmutableList.<Long>of())))), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
        Random random = new Random(5);
        // around the insertion sort limit and the small sort limit
        for (int rows : new int[] {1, INSERTION_SORT_MAX_ENTRIES - 1, INSERTION_SORT_MAX_ENTRIES + 1, SMALL_SORT_MAX_ENTRIES, SMALL_SORT_MAX_ENTRIES + 1}) {
            List<Object> keys = values(random, rows, ImmutableList.of(), () -> (long) random.nextInt(20));
            assertSortsLikePagesIndex(columnPages(ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(keys, rowNumbers(rows)), 1000), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST));
        }
    }

    @Test
    public void testNoSortKeys()
    {
        // every row is a tie
        Random random = new Random(5);
        List<Object> keys = values(random, 100, ImmutableList.of(), () -> (long) random.nextInt(20));
        assertSortsLikePagesIndex(columnPages(ImmutableList.of(BIGINT), ImmutableList.of(keys), 30), ImmutableList.of(), ImmutableList.of());
    }

    @Test
    public void testLargeInputs()
    {
        // enough rows for several entry chunks and buckets too large for the LSD sort, in pages of uneven size
        Random random = new Random(6);
        int rows = 150_000;
        List<Object> bigints = values(random, rows, ImmutableList.of(Long.MIN_VALUE, Long.MAX_VALUE), random::nextLong);
        List<Object> partitions = values(random, rows, ImmutableList.of(), () -> (long) random.nextInt(16));
        List<Object> timestamps = values(random, rows, ImmutableList.of(), () -> random.nextLong() & ((1L << 36) - 1));
        byte[] prefix = randomBytes(random, 20);
        List<Object> prefixed = values(random, rows, ImmutableList.of(), () -> {
            byte[] value = Arrays.copyOf(prefix, 20 + random.nextInt(4));
            for (int i = 20; i < value.length; i++) {
                value[i] = (byte) random.nextInt(256);
            }
            return wrappedBuffer(value);
        });
        assertSortsLikePagesIndex(columnPages(ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(bigints, rowNumbers(rows)), 4093), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
        assertSortsLikePagesIndex(
                columnPages(ImmutableList.of(BIGINT, BIGINT, BIGINT), ImmutableList.of(partitions, timestamps, rowNumbers(rows)), 4096),
                ImmutableList.of(0, 1),
                ImmutableList.of(ASC_NULLS_LAST, DESC_NULLS_FIRST));
        assertSortsLikePagesIndex(columnPages(ImmutableList.of(VARCHAR, BIGINT), ImmutableList.of(prefixed, rowNumbers(rows)), 4096), ImmutableList.of(0), ImmutableList.of(DESC_NULLS_LAST));
        assertSortsLikePagesIndex(
                columnPages(ImmutableList.of(BIGINT, VARCHAR, BIGINT), ImmutableList.of(partitions, prefixed, rowNumbers(rows)), 4096),
                ImmutableList.of(0, 1),
                ImmutableList.of(ASC_NULLS_FIRST, ASC_NULLS_LAST));
    }

    @Test
    public void testKeysWithoutExactPrefix()
    {
        // TIMESTAMP(3) has an exact prefix; DECIMAL(38, 2) has an inexact prefix, so the keys after it are compared;
        // NUMBER has no prefix, so it is compared from the start
        Random random = new Random(7);
        int rows = 3000;
        Type decimal = createDecimalType(38, 2);
        List<Object> timestamps = values(random, rows, ImmutableList.of(), () -> (long) random.nextInt(20) * 1000);
        List<Object> decimals = values(random, rows, ImmutableList.of(Int128.valueOf(1L << 50, 0), Int128.valueOf(1L << 50, 1), Int128.valueOf(-(1L << 50), 1)), () -> Int128.valueOf(random.nextInt(10)));
        List<Object> numbers = values(random, rows, ImmutableList.of(), () -> number(random.nextInt(3) + "." + random.nextInt(3)));
        List<Object> bigints = values(random, rows, ImmutableList.of(), () -> (long) random.nextInt(10));
        List<Object> strings = values(random, rows, ImmutableList.of(), () -> utf8Slice("key " + random.nextInt(3)));
        List<Type> types = ImmutableList.of(TIMESTAMP_MILLIS, decimal, NUMBER, BIGINT, VARCHAR, BIGINT);
        TestPages data = columnPages(types, ImmutableList.of(timestamps, decimals, numbers, bigints, strings, rowNumbers(rows)), 1000);
        for (SortOrder sortOrder : SortOrder.values()) {
            assertSortsLikePagesIndex(data, ImmutableList.of(0, 1, 3, 4), ImmutableList.of(sortOrder, sortOrder, ASC_NULLS_LAST, sortOrder));
            assertSortsLikePagesIndex(data, ImmutableList.of(2, 3), ImmutableList.of(sortOrder, DESC_NULLS_LAST));
            // the rows tied in the NUMBER key compare the VARCHAR key, whose bytes follow the number's in the row
            assertSortsLikePagesIndex(data, ImmutableList.of(2, 4), ImmutableList.of(sortOrder, DESC_NULLS_LAST));
        }
    }

    @Test
    public void testColumnKinds()
    {
        // every column kind as payload, and the ones with a sort order as keys: fixed width, strings, the generic flat
        // format of fixed (UUID, TIMESTAMP(9), DECIMAL(38, 2)) and variable-width (MAP with ARRAY values, ARRAY of MAP,
        // ARRAY of ROW with an ARRAY field) types, ROW columns with nested rows, arrays, maps and generic fields, a ROW
        // whose first field is a ROW, ROWs without fields, arrays of each element kind with null elements, arrays of rows
        // with null rows and fields, maps of fixed-width and string keys and values with null values, empty arrays and
        // maps, and IPADDRESS and NUMBER keys, which have no sort key prefix, with NaNs in the NUMBER key
        Random random = new Random(9);
        Type decimal = createDecimalType(38, 2);
        ArrayType array = new ArrayType(BIGINT);
        RowType row = RowType.anonymous(ImmutableList.of(BIGINT, VARCHAR));
        Type map = mapType(VARCHAR, BIGINT);
        RowType emptyRow = RowType.anonymous(ImmutableList.of());
        ColumnCase smallint = new ColumnCase(SMALLINT, builder -> SMALLINT.writeLong(builder, random.nextInt(5)));
        ColumnCase bool = new ColumnCase(BOOLEAN, builder -> BOOLEAN.writeBoolean(builder, random.nextBoolean()));
        ColumnCase date = new ColumnCase(DATE, builder -> DATE.writeLong(builder, random.nextInt(3)));
        ColumnCase varchar = new ColumnCase(VARCHAR, builder -> VARCHAR.writeSlice(builder, wrappedBuffer(randomBytes(random, random.nextInt(3) * 10))));
        ColumnCase varbinary = new ColumnCase(VARBINARY, builder -> VARBINARY.writeSlice(builder, wrappedBuffer(randomBytes(random, random.nextInt(30)))));
        ColumnCase uuid = new ColumnCase(UUID, builder -> UUID.writeSlice(builder, wrappedBuffer(randomBytes(random, 16))));
        ColumnCase longTimestamp = new ColumnCase(TIMESTAMP_NANOS, builder -> TIMESTAMP_NANOS.writeObject(builder, new LongTimestamp(random.nextInt(3), random.nextInt(3) * 1000)));
        ColumnCase longDecimal = new ColumnCase(decimal, builder -> decimal.writeObject(builder, Int128.valueOf(random.nextInt(3), random.nextLong())));
        ColumnCase bigintArray = new ColumnCase(array, builder -> ((ArrayBlockBuilder) builder).buildEntry(elements -> {
            for (int i = random.nextInt(4); i > 0; i--) {
                BIGINT.writeLong(elements, random.nextInt(3));
            }
        }));
        ColumnCase rowColumn = new ColumnCase(row, builder -> ((RowBlockBuilder) builder).buildEntry(fields -> {
            BIGINT.writeLong(fields.get(0), random.nextInt(3));
            VARCHAR.writeSlice(fields.get(1), utf8Slice("field " + random.nextInt(1000)));
        }));
        ColumnCase mapColumn = new ColumnCase(map, builder -> ((MapBlockBuilder) builder).buildEntry((keys, values) -> {
            for (int i = random.nextInt(3); i > 0; i--) {
                VARCHAR.writeSlice(keys, utf8Slice("key " + i));
                BIGINT.writeLong(values, random.nextLong());
            }
        }));
        ColumnCase doubleColumn = new ColumnCase(DOUBLE, builder -> DOUBLE.writeDouble(builder, random.nextInt(3)));
        ColumnCase real = new ColumnCase(REAL, builder -> REAL.writeLong(builder, floatToRawIntBits(random.nextInt(3))));
        ColumnCase bigint = new ColumnCase(BIGINT, builder -> BIGINT.writeLong(builder, random.nextLong()));
        ColumnCase nestedRow = new ColumnCase(
                RowType.anonymous(ImmutableList.of(BIGINT, RowType.anonymous(ImmutableList.of(VARCHAR, DOUBLE)), new ArrayType(INTEGER), SMALLINT)),
                builder -> writeNestedRow(random, builder));
        ColumnCase varcharArray = new ColumnCase(new ArrayType(VARCHAR), varcharArray(random));
        ColumnCase doubleArray = new ColumnCase(new ArrayType(DOUBLE), elementArray(random, element -> DOUBLE.writeDouble(element, switch (random.nextInt(5)) {
            case 0 -> Double.NaN;
            case 1 -> -0.0;
            default -> random.nextInt(3);
        })));
        ColumnCase ipAddress = new ColumnCase(IPADDRESS, builder -> IPADDRESS.writeSlice(builder, wrappedBuffer(Arrays.copyOf(new byte[] {(byte) random.nextInt(3)}, 16))));
        ColumnCase number = new ColumnCase(NUMBER, builder -> NUMBER.writeObject(builder, switch (random.nextInt(5)) {
            case 0 -> TrinoNumber.from(new NotANumber());
            case 1 -> number("-0.5");
            default -> number(String.valueOf(random.nextInt(3)));
        }));
        List<ColumnCase> columns = ImmutableList.of(
                smallint,
                bool,
                date,
                varchar,
                varbinary,
                uuid,
                longTimestamp,
                longDecimal,
                bigintArray,
                rowColumn,
                mapColumn,
                doubleColumn,
                real,
                bigint,
                nestedRow,
                varcharArray,
                doubleArray,
                ipAddress,
                number,
                new ColumnCase(mapType(BIGINT, DOUBLE), builder -> writeMap(random, builder, key -> BIGINT.writeLong(key, key.getPositionCount() * 7L), value -> DOUBLE.writeDouble(value, random.nextInt(3)))),
                new ColumnCase(mapType(VARBINARY, VARCHAR), builder -> writeMap(
                        random,
                        builder,
                        key -> VARBINARY.writeSlice(key, utf8Slice("key " + key.getPositionCount())),
                        value -> VARCHAR.writeSlice(value, wrappedBuffer(randomBytes(random, random.nextInt(3) * 10))))),
                new ColumnCase(mapType(INTEGER, decimal), builder -> writeMap(random, builder, key -> INTEGER.writeLong(key, key.getPositionCount()), value -> decimal.writeObject(value, Int128.valueOf(random.nextInt(3), random.nextLong())))),
                new ColumnCase(RowType.anonymous(ImmutableList.of(BIGINT, map)), builder -> ((RowBlockBuilder) builder).buildEntry(fields -> {
                    writeOrNull(random, fields.get(0), field -> BIGINT.writeLong(field, random.nextInt(3)));
                    writeOrNull(random, fields.get(1), field -> writeMap(random, field, VARCHAR_KEY, value -> BIGINT.writeLong(value, random.nextInt(3))));
                })),
                new ColumnCase(mapType(VARCHAR, array), builder -> writeMap(random, builder, VARCHAR_KEY, value -> ((ArrayBlockBuilder) value).buildEntry(elements -> BIGINT.writeLong(elements, random.nextInt(3))))),
                new ColumnCase(new ArrayType(map), builder -> ((ArrayBlockBuilder) builder).buildEntry(elements -> {
                    for (int i = random.nextInt(3); i > 0; i--) {
                        writeOrNull(random, elements, element -> writeMap(random, element, VARCHAR_KEY, value -> BIGINT.writeLong(value, random.nextInt(3))));
                    }
                })),
                new ColumnCase(new ArrayType(row), rowArray(random, ImmutableList.of(
                        field -> BIGINT.writeLong(field, random.nextInt(3)),
                        field -> VARCHAR.writeSlice(field, shortOrLongString(random))))),
                new ColumnCase(new ArrayType(RowType.anonymous(ImmutableList.of(BOOLEAN, decimal, SMALLINT, REAL))), rowArray(random, ImmutableList.of(
                        field -> BOOLEAN.writeBoolean(field, random.nextBoolean()),
                        field -> decimal.writeObject(field, Int128.valueOf(random.nextInt(3), random.nextLong())),
                        field -> SMALLINT.writeLong(field, random.nextInt(3)),
                        field -> REAL.writeLong(field, floatToRawIntBits(random.nextInt(3)))))),
                new ColumnCase(new ArrayType(RowType.anonymous(ImmutableList.of(BIGINT, array))), rowArray(random, ImmutableList.of(
                        field -> BIGINT.writeLong(field, random.nextInt(3)),
                        field -> ((ArrayBlockBuilder) field).buildEntry(elements -> BIGINT.writeLong(elements, random.nextInt(3)))))),
                new ColumnCase(new ArrayType(BOOLEAN), elementArray(random, element -> BOOLEAN.writeBoolean(element, random.nextBoolean()))),
                new ColumnCase(new ArrayType(TINYINT), elementArray(random, element -> TINYINT.writeLong(element, random.nextInt(256) - 128))),
                new ColumnCase(new ArrayType(SMALLINT), elementArray(random, element -> SMALLINT.writeLong(element, random.nextInt(65536) - 32768))),
                new ColumnCase(new ArrayType(REAL), elementArray(random, element -> REAL.writeLong(element, floatToRawIntBits((float) random.nextGaussian())))),
                new ColumnCase(new ArrayType(TIMESTAMP_MILLIS), elementArray(random, element -> TIMESTAMP_MILLIS.writeLong(element, random.nextLong() / 1000 * 1000))),
                new ColumnCase(new ArrayType(decimal), elementArray(random, element -> decimal.writeObject(element, Int128.valueOf(random.nextInt(1 << 20), random.nextLong())))),
                new ColumnCase(new ArrayType(UUID), elementArray(random, element -> UUID.writeSlice(element, wrappedBuffer(randomBytes(random, 16))))),
                new ColumnCase(new ArrayType(VARBINARY), elementArray(random, element -> VARBINARY.writeSlice(element, wrappedBuffer(randomBytes(random, random.nextInt(20)))))),
                new ColumnCase(RowType.anonymous(ImmutableList.of(row, BIGINT)), builder -> ((RowBlockBuilder) builder).buildEntry(fields -> {
                    writeOrNull(random, fields.get(0), field -> ((RowBlockBuilder) field).buildEntry(inner -> {
                        writeOrNull(random, inner.get(0), value -> BIGINT.writeLong(value, random.nextInt(3)));
                        writeOrNull(random, inner.get(1), value -> VARCHAR.writeSlice(value, utf8Slice("inner " + random.nextInt(3))));
                    }));
                    writeOrNull(random, fields.get(1), field -> BIGINT.writeLong(field, random.nextInt(3)));
                })),
                new ColumnCase(emptyRow, builder -> ((RowBlockBuilder) builder).buildEntry(_ -> {})),
                new ColumnCase(new ArrayType(emptyRow), elementArray(random, element -> ((RowBlockBuilder) element).buildEntry(_ -> {}))));
        TestPages data = generatedPages(random, columns, 5000, 1000);
        for (SortOrder sortOrder : SortOrder.values()) {
            assertSortsLikePagesIndex(data, channels(columns, smallint, bool, date, varchar, bigint), nCopies(5, sortOrder));
            assertSortsLikePagesIndex(data, channels(columns, uuid), nCopies(1, sortOrder));
            assertSortsLikePagesIndex(data, channels(columns, longTimestamp, longDecimal, varbinary), nCopies(3, sortOrder));
            assertSortsLikePagesIndex(data, channels(columns, ipAddress, number, bigint), nCopies(3, sortOrder));
            assertSortsLikePagesIndex(data, channels(columns, doubleColumn, real, bigint), nCopies(3, sortOrder));
        }
    }

    private record ColumnCase(Type type, ValueWriter writer) {}

    private static List<Integer> channels(List<ColumnCase> columns, ColumnCase... keys)
    {
        return Arrays.stream(keys)
                .map(columns::indexOf)
                .collect(toImmutableList());
    }

    private static Slice shortOrLongString(Random random)
    {
        if (random.nextBoolean()) {
            return utf8Slice("short " + random.nextInt(3));
        }
        return utf8Slice("long ".repeat(10) + random.nextInt(3));
    }

    @Test
    public void testWideSpecification()
    {
        // enough columns that the class compiler splits the generated codec into several classes
        Random random = new Random(13);
        int columns = 1500;
        List<Object> keys = values(random, 20, ImmutableList.of(), () -> (long) random.nextInt(5));
        TestPages data = columnPages(nCopies(columns, BIGINT), nCopies(columns, keys), 1000);
        assertSortsLikePagesIndex(data, ImmutableList.of(0), ImmutableList.of(DESC_NULLS_FIRST));
    }

    @Test
    public void testOutputPageSize()
    {
        // many small rows and, sorted next to each other, more than a tile of rows of about 64 KB in a string, a generic
        // variable-width value (JSON), a packed array, or a generic array of arrays: like a page builder, the buffer ends
        // a page with the row that brings it to the size limit, so every page but the last is under the limit without
        // its last row
        int largeBytes = 1 << 16;
        int largeElements = largeBytes / Long.BYTES;
        byte[] largeString = new byte[largeBytes];
        Arrays.fill(largeString, (byte) 'x');
        // a JSON string value
        largeString[0] = '"';
        largeString[largeBytes - 1] = '"';
        List<Type> types = ImmutableList.of(VARCHAR, JSON, new ArrayType(BIGINT), new ArrayType(new ArrayType(BIGINT)));
        List<LargeValueWriter> writers = ImmutableList.of(
                (builder, large) -> VARCHAR.writeSlice(builder, large ? wrappedBuffer(largeString) : utf8Slice("small")),
                (builder, large) -> JSON.writeSlice(builder, large ? wrappedBuffer(largeString) : utf8Slice("\"small\"")),
                (builder, large) -> ((ArrayBlockBuilder) builder).buildEntry(elements -> {
                    for (int i = large ? largeElements : 2; i > 0; i--) {
                        BIGINT.writeLong(elements, i);
                    }
                }),
                (builder, large) -> ((ArrayBlockBuilder) builder).buildEntry(arrays -> {
                    for (int array = 0; array < 2; array++) {
                        ((ArrayBlockBuilder) arrays).buildEntry(elements -> {
                            for (int i = large ? largeElements / 2 : 1; i > 0; i--) {
                                BIGINT.writeLong(elements, i);
                            }
                        });
                    }
                }));
        Random random = new Random(12);
        int smallRows = 3000;
        int largeRows = TILE_ROWS + 2;
        List<Integer> keys = new ArrayList<>();
        for (int key = 0; key < smallRows + largeRows; key++) {
            keys.add(key);
        }
        Collections.shuffle(keys, random);
        // pages do not end early: the large values fill pages up to the size limit, and a page of small rows holds at
        // least the rows that fit in the limit at the average row size (15 pages here, against 17)
        int averageRowBytes = largeRows * largeBytes / keys.size();
        int maxPages = ceilDiv(largeRows * largeBytes, DEFAULT_MAX_PAGE_SIZE_IN_BYTES) + ceilDiv(smallRows, DEFAULT_MAX_PAGE_SIZE_IN_BYTES / averageRowBytes);
        for (int channel = 0; channel < types.size(); channel++) {
            List<Type> pageTypes = ImmutableList.of(BIGINT, types.get(channel));
            LargeValueWriter writer = writers.get(channel);
            List<Page> pages = new ArrayList<>();
            PageBuilder pageBuilder = new PageBuilder(pageTypes);
            for (int key : keys) {
                pageBuilder.declarePosition();
                BIGINT.writeLong(pageBuilder.getBlockBuilder(0), key);
                // the large rows sort together, in the middle
                writer.write(pageBuilder.getBlockBuilder(1), key >= smallRows / 2 && key < smallRows / 2 + largeRows);
                if (pageBuilder.getPositionCount() == 100) {
                    pages.add(pageBuilder.build());
                    pageBuilder.reset();
                }
            }
            pages.add(pageBuilder.build());

            assertPagesEndAtSizeLimit(new TestPages(pageTypes, pages), maxPages);
        }

        // the same strings with the large rows as a constant, whose bytes are stored once but are in every output row
        List<Long> smallKeys = keys.stream()
                .filter(key -> key < smallRows / 2 || key >= smallRows / 2 + largeRows)
                .map(Integer::longValue)
                .collect(toImmutableList());
        assertPagesEndAtSizeLimit(
                new TestPages(
                        ImmutableList.of(BIGINT, VARCHAR),
                        ImmutableList.of(
                                new Page(createLongsBlock(smallKeys), createStringsBlock(nCopies(smallRows, "small"))),
                                new Page(createLongSequenceBlock(smallRows / 2, smallRows / 2 + largeRows), RunLengthEncodedBlock.create(VARCHAR, wrappedBuffer(largeString), largeRows)))),
                maxPages);
    }

    private static void assertPagesEndAtSizeLimit(TestPages data, int maxPages)
    {
        for (Variant variant : VARIANTS) {
            List<Page> output = assertSortsLikePagesIndex(data, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST), variant);
            for (Page page : output.subList(0, output.size() - 1)) {
                assertThat(page.getRegion(0, page.getPositionCount() - 1).getSizeInBytes()).describedAs("page of %s", data.types()).isLessThan(DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
            }
            assertThat(output.size()).describedAs("pages of %s", data.types()).isLessThanOrEqualTo(maxPages);
        }
    }

    private interface LargeValueWriter
    {
        void write(BlockBuilder builder, boolean large);
    }

    @Test
    public void testDictionaryAndRunLengthEncodedBlocks()
    {
        // dictionary and run-length encoded columns, keys among them; ROW, ARRAY and MAP columns whose fields, elements, rows of elements,
        // fields of those rows, or keys and values are dictionaries; and after the first page, regions that start past
        // the first position of their blocks
        Random random = new Random(10);
        Type decimal = createDecimalType(38, 2);
        List<ColumnCase> columns = ImmutableList.of(
                new ColumnCase(BIGINT, builder -> BIGINT.writeLong(builder, random.nextInt(100))),
                new ColumnCase(VARCHAR, builder -> VARCHAR.writeSlice(builder, utf8Slice("a string of some length " + random.nextInt(100)))),
                new ColumnCase(new ArrayType(BIGINT), builder -> ((ArrayBlockBuilder) builder).buildEntry(elements -> {
                    BIGINT.writeLong(elements, random.nextInt(3));
                    BIGINT.writeLong(elements, random.nextInt(3));
                })),
                new ColumnCase(RowType.anonymous(ImmutableList.of(BIGINT, VARCHAR)), builder -> ((RowBlockBuilder) builder).buildEntry(fields -> {
                    writeOrNull(random, fields.get(0), field -> BIGINT.writeLong(field, random.nextInt(3)));
                    writeOrNull(random, fields.get(1), field -> VARCHAR.writeSlice(field, utf8Slice("field " + random.nextInt(100))));
                })),
                new ColumnCase(RowType.anonymous(ImmutableList.of(INTEGER, RowType.anonymous(ImmutableList.of(BIGINT)), new ArrayType(VARCHAR))), builder -> ((RowBlockBuilder) builder).buildEntry(fields -> {
                    writeOrNull(random, fields.get(0), field -> INTEGER.writeLong(field, random.nextInt(3)));
                    writeOrNull(random, fields.get(1), field -> ((RowBlockBuilder) field).buildEntry(inner -> BIGINT.writeLong(inner.getFirst(), random.nextInt(3))));
                    writeOrNull(random, fields.get(2), varcharArray(random));
                })),
                new ColumnCase(new ArrayType(VARCHAR), varcharArray(random)),
                new ColumnCase(mapType(VARCHAR, BIGINT), builder -> writeMap(random, builder, VARCHAR_KEY, value -> BIGINT.writeLong(value, random.nextInt(3)))),
                new ColumnCase(new ArrayType(RowType.anonymous(ImmutableList.of(BIGINT, VARCHAR))), rowArray(random, ImmutableList.of(
                        field -> BIGINT.writeLong(field, random.nextInt(3)),
                        field -> VARCHAR.writeSlice(field, utf8Slice("field " + random.nextInt(100)))))),
                new ColumnCase(new ArrayType(SMALLINT), elementArray(random, element -> SMALLINT.writeLong(element, random.nextInt(3)))),
                new ColumnCase(new ArrayType(decimal), elementArray(random, element -> decimal.writeObject(element, Int128.valueOf(random.nextInt(3), random.nextLong())))),
                new ColumnCase(NUMBER, builder -> NUMBER.writeObject(builder, number(random.nextInt(3) + "." + random.nextInt(3)))));
        TestPages data = generatedPages(random, columns, 3000, 500);
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (int pageIndex = 0; pageIndex < data.pages().size(); pageIndex++) {
            Page page = data.pages().get(pageIndex);
            Block[] blocks = new Block[page.getChannelCount()];
            for (int channel = 0; channel < blocks.length; channel++) {
                Block block = page.getBlock(channel);
                int positionCount = block.getPositionCount();
                int choice = (channel + pageIndex) % 4;
                if (choice == 3 && block instanceof RowBlock rowBlock) {
                    blocks[channel] = rowBlock.createProjection(rowBlock.getFieldBlocks().stream()
                            .map(TestFlatSortBuffer::reversedDictionary)
                            .toArray(Block[]::new));
                }
                else if (choice == 3 && block instanceof ArrayBlock arrayBlock && arrayBlock.getElementsBlock() instanceof RowBlock rows) {
                    // dictionaries over the rows, or over their fields; this channel is encoded on pages 0 and 4
                    if (pageIndex / 4 % 2 == 0) {
                        blocks[channel] = arrayBlock.createProjection(reversedDictionary(rows));
                    }
                    else {
                        blocks[channel] = arrayBlock.createProjection(rows.createProjection(rows.getFieldBlocks().stream()
                                .map(TestFlatSortBuffer::reversedDictionary)
                                .toArray(Block[]::new)));
                    }
                }
                else if (choice == 3 && block instanceof ArrayBlock arrayBlock) {
                    blocks[channel] = arrayBlock.createProjection(reversedDictionary(arrayBlock.getElementsBlock()));
                }
                else if (choice == 3 && block instanceof MapBlock mapBlock) {
                    checkArgument(mapBlock.getOffsetBase() == 0, "map block is a region");
                    blocks[channel] = MapBlock.fromKeyValueBlock(
                            Optional.ofNullable(mapBlock.getRawValueIsValid()),
                            mapBlock.getRawOffsets(),
                            positionCount,
                            reversedDictionary(mapBlock.getRawKeyBlock()),
                            reversedDictionary(mapBlock.getRawValueBlock()),
                            (MapType) data.types().get(channel));
                }
                else if (choice == 0) {
                    int[] ids = new int[positionCount];
                    for (int i = 0; i < positionCount; i++) {
                        ids[i] = random.nextInt(positionCount);
                    }
                    blocks[channel] = DictionaryBlock.create(positionCount, block, ids);
                }
                else if (choice == 1) {
                    blocks[channel] = RunLengthEncodedBlock.create(block.getSingleValueBlock(random.nextInt(positionCount)), positionCount);
                }
                else {
                    blocks[channel] = block;
                }
            }
            Page encodedPage = new Page(page.getPositionCount(), blocks);
            if (pageIndex == 0) {
                pages.add(encodedPage);
            }
            else {
                pages.add(encodedPage.getRegion(1, encodedPage.getPositionCount() - 1));
            }
        }
        TestPages encoded = new TestPages(data.types(), pages.build());
        for (SortOrder sortOrder : ImmutableList.of(ASC_NULLS_LAST, DESC_NULLS_FIRST)) {
            assertSortsLikePagesIndex(encoded, ImmutableList.of(0, 1), ImmutableList.of(sortOrder, sortOrder));
            assertSortsLikePagesIndex(encoded, ImmutableList.of(10, 1), ImmutableList.of(sortOrder, sortOrder));
        }
    }

    /**
     * A dictionary with the values of {@code block}, over a reversed copy of it, so reading a dictionary position
     * without translating it reads another value.
     */
    private static Block reversedDictionary(Block block)
    {
        int positionCount = block.getPositionCount();
        int[] ids = new int[positionCount];
        Arrays.setAll(ids, i -> positionCount - 1 - i);
        return DictionaryBlock.create(positionCount, block.copyPositions(ids, 0, positionCount), ids);
    }

    @Test
    public void testRepeatedStrings()
    {
        // string columns that mix the pages whose strings are stored once with pages of plain strings, with nulls and
        // strings short enough for their slots in each. The two columns take the page forms in a different order, and
        // each is also a sort key, whose strings are never shared.
        Random random = new Random(16);
        int rowsPerPage = 700;
        Supplier<Object> string = () -> utf8Slice("abcdefghijklmnopqrst".substring(0, MIXED_STRING_LENGTHS[random.nextInt(MIXED_STRING_LENGTHS.length)]) + random.nextInt(10));
        List<Object> shortStrings = ImmutableList.of(utf8Slice(""), utf8Slice("xyz"), utf8Slice("\u00e9"));
        Supplier<Block> strings = () -> columnPages(ImmutableList.of(VARCHAR), ImmutableList.of(values(random, rowsPerPage, shortStrings, string)), rowsPerPage).pages().getFirst().getBlock(0);
        // dictionaries can start past the first position of their blocks
        Block sharedDictionary = strings.get().getRegion(5, 40);
        // one page has too few rows per value to share its strings, but two pages have enough
        Block laterSharedDictionary = strings.get().getRegion(5, 300);
        Block oversizedDictionary = strings.get().getRegion(5, rowsPerPage - 5);
        // the second value of a block over a slice that starts past the beginning of its array
        Block constant = new VariableWidthBlock(2, utf8Slice("unused, other, a constant string").slice(8, 24), new int[] {0, 7, 24}, Optional.empty()).getRegion(1, 1);
        // blocks with one source id can still have different dictionaries
        DictionaryId sourceId = randomDictionaryId();
        List<Supplier<Block>> forms = ImmutableList.of(
                strings,
                // each page uses part of the dictionary, so later pages use values the first did not
                () -> randomDictionary(random, sharedDictionary, 20, rowsPerPage, sourceId),
                () -> randomDictionary(random, sharedDictionary, 40, rowsPerPage, sourceId),
                () -> RunLengthEncodedBlock.create(constant, rowsPerPage),
                () -> randomDictionary(random, strings.get().getRegion(5, 40), 40, rowsPerPage, sourceId),
                () -> randomDictionary(random, strings.get().getRegion(5, 40), 40, rowsPerPage, sourceId),
                () -> RunLengthEncodedBlock.create(VARCHAR, utf8Slice("\u00e9"), rowsPerPage),
                () -> randomDictionary(random, laterSharedDictionary, 300, rowsPerPage, sourceId),
                () -> randomDictionary(random, laterSharedDictionary, 300, rowsPerPage, sourceId),
                () -> randomDictionary(random, oversizedDictionary, rowsPerPage - 5, rowsPerPage, sourceId),
                () -> RunLengthEncodedBlock.create(VARCHAR, null, rowsPerPage));
        checkArgument(forms.size() * rowsPerPage > SMALL_SORT_MAX_ENTRIES, "too few rows for the radix sort");
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (int i = 0; i < forms.size(); i++) {
            List<Long> keys = random.longs(rowsPerPage, 0, 1000).boxed().collect(toImmutableList());
            pages.add(new Page(createLongsBlock(keys), forms.get(i).get(), forms.get((i * 3 + 1) % forms.size()).get()));
        }
        TestPages data = new TestPages(ImmutableList.of(BIGINT, VARCHAR, VARBINARY), pages.build());
        assertSortsLikePagesIndex(data, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
        assertSortsLikePagesIndex(data, ImmutableList.of(1), ImmutableList.of(DESC_NULLS_FIRST));
        assertSortsLikePagesIndex(data, ImmutableList.of(2, 0), ImmutableList.of(ASC_NULLS_LAST, DESC_NULLS_LAST));

        // two columns over one dictionary block, each of which adds the strings that its rows refer to
        Page oneDictionaryPage = new Page(
                createLongSequenceBlock(0, rowsPerPage),
                randomDictionary(random, sharedDictionary, 40, rowsPerPage, sourceId),
                randomDictionary(random, sharedDictionary, 40, rowsPerPage, sourceId));
        assertSortsLikePagesIndex(new TestPages(data.types(), ImmutableList.of(oneDictionaryPage)), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
    }

    /**
     * A block of {@code rows} random positions among the first {@code usedValues} of the dictionary, itself a region that
     * starts past the first of its ids.
     */
    private static Block randomDictionary(Random random, Block dictionary, int usedValues, int rows, DictionaryId sourceId)
    {
        int[] ids = random.ints(rows + 1, 0, usedValues).toArray();
        return DictionaryBlock.createProjectedDictionaryBlock(rows + 1, dictionary, ids, sourceId).getRegion(1, rows);
    }

    @Test
    public void testRetainedSizeOfRepeatedStrings()
    {
        int rows = 8192;
        Block keys = createLongSequenceBlock(0, rows);
        CompiledSort compiledSort = COMPILER.compile(ImmutableList.of(BIGINT, VARCHAR), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST)).orElseThrow();
        Page nullStrings = new Page(keys, RunLengthEncodedBlock.create(VARCHAR, null, rows));
        long rowBytes = retainedSize(compiledSort, nullStrings);

        // a string that every row repeats costs its bytes once, 100 KB rather than 800 MB
        int constantBytes = 100_000;
        String constant = "x".repeat(constantBytes);
        assertThat(retainedSize(compiledSort, new Page(keys, RunLengthEncodedBlock.create(VARCHAR, utf8Slice(constant), rows))))
                .isBetween(rowBytes + constantBytes, rowBytes + 2L * constantBytes);

        // that takes at least four rows
        assertThat(retainedSize(compiledSort, stringsPage(RunLengthEncodedBlock.create(VARCHAR, utf8Slice(constant), 3))))
                .isEqualTo(retainedSize(compiledSort, stringsPage(createStringsBlock(nCopies(3, constant)))));
        long fourRowBytes = retainedSize(compiledSort, stringsPage(RunLengthEncodedBlock.create(VARCHAR, null, 4)));
        assertThat(retainedSize(compiledSort, stringsPage(RunLengthEncodedBlock.create(VARCHAR, utf8Slice(constant), 4))))
                .isBetween(fourRowBytes + constantBytes, fourRowBytes + 2L * constantBytes);

        // consecutive pages over a dictionary store its values once
        int valueBytes = 1000;
        Block dictionary = createStringsBlock(nCopies(100, "x".repeat(valueBytes)));
        int[] ids = new int[rows];
        Arrays.setAll(ids, row -> row % 100);
        Page dictionaryPage = new Page(keys, DictionaryBlock.create(rows, dictionary, ids));
        long twoPageRowBytes = retainedSize(compiledSort, nullStrings, nullStrings);
        assertThat(retainedSize(compiledSort, dictionaryPage, dictionaryPage))
                .isBetween(twoPageRowBytes + 100L * valueBytes, twoPageRowBytes + 150L * valueBytes);

        // pages of two rows per value store the values once from the second page on, when the pages together have four
        Page twoRowsPerValue = stringsPage(DictionaryBlock.create(200, dictionary, ids));
        Page twoRowsPerValuePlain = stringsPage(createStringsBlock(nCopies(200, "x".repeat(valueBytes))));
        Page constantPage = stringsPage(RunLengthEncodedBlock.create(VARCHAR, null, 200));
        long onePlainPageBytes = retainedSize(compiledSort, twoRowsPerValuePlain, constantPage);
        assertThat(retainedSize(compiledSort, twoRowsPerValue, twoRowsPerValue))
                .isBetween(onePlainPageBytes + 100L * valueBytes, onePlainPageBytes + 150L * valueBytes);
        // but not when a page without the dictionary comes between them
        for (Page otherPage : ImmutableList.of(twoRowsPerValuePlain, constantPage)) {
            long plainPagesBytes = retainedSize(compiledSort, twoRowsPerValuePlain, otherPage, twoRowsPerValuePlain);
            assertThat(retainedSize(compiledSort, twoRowsPerValue, otherPage, twoRowsPerValue))
                    .isBetween(plainPagesBytes, plainPagesBytes + 200);
        }

        // small pages over a large dictionary cost what their strings cost in plain pages, but for a small object that
        // remembers the dictionary
        int fewRows = 20;
        String value = "a payload string";
        Page plainPage = stringsPage(createStringsBlock(nCopies(fewRows, value)));
        Page largeDictionaryPage = stringsPage(DictionaryBlock.create(fewRows, createStringsBlock(nCopies(100_000, value)), ids));
        long plainBytes = retainedSize(compiledSort, plainPage, plainPage);
        assertThat(retainedSize(compiledSort, largeDictionaryPage, largeDictionaryPage))
                .isBetween(plainBytes, plainBytes + 200);
    }

    @Test
    public void testCopyEstimateOfRepeatedStrings()
    {
        // the buffer stores each string of the dictionary once, and the sorted pages have it in every row
        int rows = 8192;
        int[] ids = new int[rows];
        Arrays.setAll(ids, row -> row % 100);
        Block dictionary = createStringsBlock(nCopies(100, "x".repeat(1000)));
        FlatSortBuffer buffer = new FlatSortBuffer(COMPILER.compile(ImmutableList.of(BIGINT, VARCHAR), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST)).orElseThrow());
        buffer.addPage(stringsPage(DictionaryBlock.create(rows, dictionary, ids)));
        long estimatedBytes = buffer.estimateCopyBytes();
        buffer.sort(newSimpleAggregatedMemoryContext().newLocalMemoryContext("sort"));
        long copyBytes = 0;
        for (Iterator<Page> pages = buffer.sortedPages(); pages.hasNext(); ) {
            copyBytes += pages.next().getRetainedSizeInBytes();
        }
        assertThat(copyBytes).isGreaterThan(5 * buffer.retainedSizeInBytes());
        assertThat(estimatedBytes).isBetween(copyBytes, copyBytes * 5 / 4);
    }

    private static Page stringsPage(Block strings)
    {
        return new Page(createLongSequenceBlock(0, strings.getPositionCount()), strings);
    }

    /**
     * The retained size of a buffer of the pages, which its release takes back to that of an empty one.
     */
    private static long retainedSize(CompiledSort compiledSort, Page... pages)
    {
        FlatSortBuffer buffer = new FlatSortBuffer(compiledSort);
        long emptyRetainedSize = buffer.retainedSizeInBytes();
        for (Page page : pages) {
            buffer.addPage(page);
        }
        long retainedSize = buffer.retainedSizeInBytes();
        buffer.release();
        assertThat(buffer.retainedSizeInBytes()).isEqualTo(emptyRetainedSize);
        return retainedSize;
    }

    @Test
    public void testRetainedSize()
    {
        // the BIGINT and DECIMAL(38, 2) keys repeat, and the decimal has an inexact prefix, so the sort also compares rows
        Random random = new Random(11);
        int rows = 100_000;
        List<Object> keys = values(random, rows, ImmutableList.of(), () -> (long) random.nextInt(100));
        List<Object> decimals = values(random, rows, ImmutableList.of(), () -> Int128.valueOf(random.nextInt(10)));
        List<Object> strings = values(random, rows, ImmutableList.of(), () -> wrappedBuffer(randomBytes(random, random.nextInt(40))));
        TestPages data = columnPages(ImmutableList.of(BIGINT, createDecimalType(38, 2), VARCHAR), ImmutableList.of(keys, decimals, strings), 4096);
        CompiledSort compiledSort = COMPILER.compile(data.types(), ImmutableList.of(0, 1), ImmutableList.of(ASC_NULLS_LAST, ASC_NULLS_LAST)).orElseThrow();

        // the retained size is that of the rows, the variable-width data and the entries, which only grow
        FlatSortBuffer buffer = new FlatSortBuffer(compiledSort);
        long emptyRetainedSize = buffer.retainedSizeInBytes();
        long retainedSize = emptyRetainedSize;
        for (Page page : data.pages()) {
            buffer.addPage(page);
            assertThat(buffer.retainedSizeInBytes()).isGreaterThanOrEqualTo(retainedSize);
            retainedSize = buffer.retainedSizeInBytes();
        }
        // at least the rows, their 16-byte entries, and the bytes of the strings too long for their slots
        long longStringBytes = strings.stream()
                .filter(Objects::nonNull)
                .mapToLong(value -> ((Slice) value).length())
                .filter(length -> length > SHORT_STRING_MAX_LENGTH)
                .sum();
        assertThat(retainedSize).isGreaterThanOrEqualTo(rows * (compiledSort.rowLayout().rowSize() + 16L) + longStringBytes);
        // the sort's working memory is not part of the retained size
        AtomicLong peakScratchBytes = new AtomicLong();
        buffer.sort(peakTrackingMemoryContext(peakScratchBytes));
        assertThat(buffer.retainedSizeInBytes()).isEqualTo(retainedSize);
        // a connector cannot report memory while the sort runs, so the buffer it sorts with reports both in advance
        PageSortBuffer pageSortBuffer = createTestingPageSorter()
                .createSortBuffer(data.types(), ImmutableList.of(0, 1), ImmutableList.of(ASC_NULLS_LAST, ASC_NULLS_LAST));
        data.pages().forEach(pageSortBuffer::addPage);
        assertThat(peakScratchBytes.get()).isPositive();
        assertThat(pageSortBuffer.getRetainedSizeInBytes()).isGreaterThanOrEqualTo(retainedSize + peakScratchBytes.get());
        // the sorted pages cannot be read once the buffer is released
        Iterator<Page> sortedPages = buffer.sortedPages();
        buffer.release();
        assertThatThrownBy(sortedPages::hasNext)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("buffer is released");
        assertThat(buffer.retainedSizeInBytes()).isEqualTo(emptyRetainedSize);
    }

    private static void assertSortsLikePagesIndex(TestPages data, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        for (Variant variant : VARIANTS) {
            assertSortsLikePagesIndex(data, sortChannels, sortOrders, variant);
        }
    }

    /**
     * Returns the pages the buffer produced.
     */
    private static List<Page> assertSortsLikePagesIndex(TestPages data, List<Integer> sortChannels, List<SortOrder> sortOrders, Variant variant)
    {
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(data.types(), 1024);
        for (Page page : data.pages()) {
            pagesIndex.addPage(page);
        }
        pagesIndex.sort(sortChannels, sortOrders, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));
        List<Row> expected = rows(ImmutableList.copyOf(pagesIndex.getSortedPages()));

        CompiledSort compiledSort = COMPILER.compile(data.types(), sortChannels, sortOrders).orElseThrow();
        FlatSortBuffer buffer = variant.factory().create(compiledSort);
        for (Page page : data.pages()) {
            buffer.addPage(page);
        }
        String description = "%s sorting %s by channels %s %s".formatted(variant.name(), data.types(), sortChannels, sortOrders);
        // the sort's working memory is charged only while it sorts, and stays within the bound it is reserved by
        long maxScratchBytes = buffer.maxSortScratchBytes();
        AtomicLong peakScratchBytes = new AtomicLong();
        LocalMemoryContext scratchMemoryContext = peakTrackingMemoryContext(peakScratchBytes);
        buffer.sort(scratchMemoryContext);
        assertThat(scratchMemoryContext.getBytes()).describedAs(description).isZero();
        assertThat(peakScratchBytes.get()).describedAs(description).isLessThanOrEqualTo(maxScratchBytes);
        List<Page> output = ImmutableList.copyOf(buffer.sortedPages());
        List<Row> actual = rows(output);

        assertThat(actual).describedAs(description).hasSameSizeAs(expected);
        List<Type> sortTypes = sortChannels.stream()
                .map(data.types()::get)
                .collect(toImmutableList());
        SimplePageWithPositionComparator keys = new SimplePageWithPositionComparator(sortTypes, sortChannels, sortOrders, TYPE_OPERATORS);
        int runStart = 0;
        for (int position = 0; position < expected.size(); position++) {
            if (!sameKeys(keys, expected.get(position), actual.get(position))) {
                fail("%s: sort keys differ at position %s: expected %s, actual %s", description, position, expected.get(position).values(data.types()), actual.get(position).values(data.types()));
            }
            boolean runEnds = position + 1 == expected.size() || !sameKeys(keys, expected.get(position), expected.get(position + 1));
            if (runEnds) {
                Multiset<List<Object>> expectedRun = HashMultiset.create();
                Multiset<List<Object>> actualRun = HashMultiset.create();
                for (int i = runStart; i <= position; i++) {
                    expectedRun.add(expected.get(i).values(data.types()));
                    actualRun.add(actual.get(i).values(data.types()));
                }
                assertThat(actualRun).describedAs("%s: rows with equal keys at positions [%s, %s]", description, runStart, position).isEqualTo(expectedRun);
                runStart = position + 1;
            }
        }
        return output;
    }

    /**
     * A memory context that records the most bytes it held in {@code peakBytes}, and fails an optional reservation,
     * which the sort's working memory never is.
     */
    private static LocalMemoryContext peakTrackingMemoryContext(AtomicLong peakBytes)
    {
        AtomicLong bytes = new AtomicLong();
        return newRootAggregatedMemoryContext(
                new MemoryReservationHandler()
                {
                    @Override
                    public ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
                    {
                        peakBytes.accumulateAndGet(bytes.addAndGet(delta), Math::max);
                        return immediateVoidFuture();
                    }

                    @Override
                    public boolean tryReserveMemory(String allocationTag, long delta)
                    {
                        throw new AssertionError("the sort's working memory is not optional");
                    }
                },
                0)
                .newLocalMemoryContext("test");
    }

    private static boolean sameKeys(SimplePageWithPositionComparator keys, Row left, Row right)
    {
        return keys.compareTo(left.page(), left.position(), right.page(), right.position()) == 0;
    }

    private static List<Row> rows(List<Page> pages)
    {
        List<Row> rows = new ArrayList<>();
        for (Page page : pages) {
            for (int position = 0; position < page.getPositionCount(); position++) {
                rows.add(new Row(page, position));
            }
        }
        return rows;
    }

    private record TestPages(List<Type> types, List<Page> pages) {}

    private record Row(Page page, int position)
    {
        List<Object> values(List<Type> types)
        {
            List<Object> values = new ArrayList<>(types.size());
            for (int channel = 0; channel < types.size(); channel++) {
                Type type = types.get(channel);
                Block block = page.getBlock(channel);
                if (block.isNull(position)) {
                    values.add(null);
                }
                else if (type instanceof VarcharType || type instanceof VarbinaryType) {
                    // raw bytes: invalid UTF-8 must not collapse distinct values
                    values.add(type.getSlice(block, position));
                }
                else {
                    values.add(rawFloatingPointBits(type.getObjectValue(block, position)));
                }
            }
            return values;
        }
    }

    /**
     * The value with each DOUBLE and REAL in it, at any depth, replaced by its raw bits, so NaNs with different bits
     * stay distinct.
     */
    private static Object rawFloatingPointBits(Object value)
    {
        return switch (value) {
            case Double doubleValue -> doubleToRawLongBits(doubleValue);
            case Float floatValue -> floatToRawIntBits(floatValue);
            case List<?> list -> list.stream()
                    .map(TestFlatSortBuffer::rawFloatingPointBits)
                    .toList();
            case Map<?, ?> map -> {
                Map<Object, Object> bits = new HashMap<>();
                map.forEach((key, mapValue) -> bits.put(rawFloatingPointBits(key), rawFloatingPointBits(mapValue)));
                yield bits;
            }
            case null, default -> value;
        };
    }

    private interface BufferFactory
    {
        FlatSortBuffer create(CompiledSort compiledSort);
    }

    private record Variant(String name, BufferFactory factory) {}

    private interface ValueWriter
    {
        void write(BlockBuilder builder);
    }

    /**
     * {@code rows} values: about 10% null, 20% drawn from {@code specials} when there are any, 10% repeats of earlier
     * values, and the rest from {@code generator}.
     */
    private static List<Object> values(Random random, int rows, List<Object> specials, Supplier<Object> generator)
    {
        List<Object> values = new ArrayList<>(rows);
        for (int i = 0; i < rows; i++) {
            int choice = random.nextInt(10);
            if (choice == 0) {
                values.add(null);
            }
            else if (choice <= 2 && !specials.isEmpty()) {
                values.add(specials.get(random.nextInt(specials.size())));
            }
            else if (choice == 3 && !values.isEmpty()) {
                values.add(values.get(random.nextInt(values.size())));
            }
            else {
                values.add(generator.get());
            }
        }
        return values;
    }

    private static List<Object> rowNumbers(int rows)
    {
        List<Object> values = new ArrayList<>(rows);
        for (long i = 0; i < rows; i++) {
            values.add(i);
        }
        return values;
    }

    /**
     * Pages of {@code rowsPerPage} rows from lists of native column values, except that a DOUBLE column takes
     * {@link Double} and a REAL column {@link Float} values, written with their raw bits, so non-canonical NaNs reach
     * the sort.
     */
    private static TestPages columnPages(List<Type> types, List<List<Object>> columns, int rowsPerPage)
    {
        checkArgument(types.size() == columns.size(), "types and columns differ in size");
        int rows = columns.getFirst().size();
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        PageBuilder pageBuilder = new PageBuilder(types);
        for (int row = 0; row < rows; row++) {
            pageBuilder.declarePosition();
            for (int channel = 0; channel < types.size(); channel++) {
                Type type = types.get(channel);
                BlockBuilder builder = pageBuilder.getBlockBuilder(channel);
                Object value = columns.get(channel).get(row);
                if (value != null && type.equals(DOUBLE)) {
                    ((LongArrayBlockBuilder) builder).writeLong(doubleToRawLongBits((double) value));
                }
                else if (value != null && type.equals(REAL)) {
                    REAL.writeLong(builder, floatToRawIntBits((float) value));
                }
                else {
                    writeNativeValue(type, builder, value);
                }
            }
            if (pageBuilder.getPositionCount() == rowsPerPage) {
                pages.add(pageBuilder.build());
                pageBuilder.reset();
            }
        }
        if (!pageBuilder.isEmpty()) {
            pages.add(pageBuilder.build());
        }
        return new TestPages(types, pages.build());
    }

    /**
     * Pages of {@code rowsPerPage} rows whose values come from each column's writer, about 10% of them null.
     */
    private static TestPages generatedPages(Random random, List<ColumnCase> columns, int rows, int rowsPerPage)
    {
        List<Type> types = columns.stream()
                .map(ColumnCase::type)
                .collect(toImmutableList());
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        PageBuilder pageBuilder = new PageBuilder(types);
        for (int row = 0; row < rows; row++) {
            pageBuilder.declarePosition();
            for (int channel = 0; channel < types.size(); channel++) {
                BlockBuilder builder = pageBuilder.getBlockBuilder(channel);
                if (random.nextInt(10) == 0) {
                    builder.appendNull();
                }
                else {
                    columns.get(channel).writer().write(builder);
                }
            }
            if (pageBuilder.getPositionCount() == rowsPerPage) {
                pages.add(pageBuilder.build());
                pageBuilder.reset();
            }
        }
        if (!pageBuilder.isEmpty()) {
            pages.add(pageBuilder.build());
        }
        return new TestPages(types, pages.build());
    }

    /**
     * A ROW(BIGINT, ROW(VARCHAR, DOUBLE), ARRAY(INTEGER), SMALLINT) with about a quarter of its fields, nested fields
     * and elements null.
     */
    private static void writeNestedRow(Random random, BlockBuilder builder)
    {
        ((RowBlockBuilder) builder).buildEntry(fields -> {
            writeOrNull(random, fields.get(0), field -> BIGINT.writeLong(field, random.nextInt(3)));
            writeOrNull(random, fields.get(1), field -> ((RowBlockBuilder) field).buildEntry(inner -> {
                writeOrNull(random, inner.get(0), value -> VARCHAR.writeSlice(value, utf8Slice("inner " + random.nextInt(3))));
                writeOrNull(random, inner.get(1), value -> DOUBLE.writeDouble(value, random.nextInt(3)));
            }));
            writeOrNull(random, fields.get(2), field -> ((ArrayBlockBuilder) field).buildEntry(elements -> {
                for (int i = random.nextInt(3); i > 0; i--) {
                    writeOrNull(random, elements, element -> INTEGER.writeLong(element, random.nextInt(3)));
                }
            }));
            writeOrNull(random, fields.get(3), field -> SMALLINT.writeLong(field, random.nextInt(3)));
        });
    }

    /**
     * A writer of ARRAY(VARCHAR) values of empty, short and 250-500 byte strings.
     */
    private static ValueWriter varcharArray(Random random)
    {
        return elementArray(random, element -> VARCHAR.writeSlice(element, utf8Slice(switch (random.nextInt(4)) {
            case 0 -> "";
            case 1 -> "long ".repeat(50 + random.nextInt(50)) + random.nextInt(10);
            default -> "short " + random.nextInt(10);
        })));
    }

    /**
     * A MAP of 0 to 3 entries, each key distinct within its map, about a quarter of the values null.
     */
    private static void writeMap(Random random, BlockBuilder builder, ValueWriter keyWriter, ValueWriter valueWriter)
    {
        ((MapBlockBuilder) builder).buildEntry((keys, values) -> {
            for (int i = random.nextInt(4); i > 0; i--) {
                // the key writers derive the key from the key position, so the keys of a map are distinct
                keyWriter.write(keys);
                writeOrNull(random, values, valueWriter);
            }
        });
    }

    /**
     * A writer of ARRAYs of rows, about a quarter of the fields of each row null.
     */
    private static ValueWriter rowArray(Random random, List<ValueWriter> fieldWriters)
    {
        return elementArray(random, element -> ((RowBlockBuilder) element).buildEntry(fields -> {
            for (int field = 0; field < fieldWriters.size(); field++) {
                writeOrNull(random, fields.get(field), fieldWriters.get(field));
            }
        }));
    }

    /**
     * A writer of ARRAYs of 0 to 3 elements, about a quarter of them null.
     */
    private static ValueWriter elementArray(Random random, ValueWriter elementWriter)
    {
        return builder -> ((ArrayBlockBuilder) builder).buildEntry(elements -> {
            for (int i = random.nextInt(4); i > 0; i--) {
                writeOrNull(random, elements, elementWriter);
            }
        });
    }

    private static void writeOrNull(Random random, BlockBuilder builder, ValueWriter writer)
    {
        if (random.nextInt(4) == 0) {
            builder.appendNull();
        }
        else {
            writer.write(builder);
        }
    }

    private static TrinoNumber number(String value)
    {
        return TrinoNumber.from(new BigDecimal(value));
    }

    private static byte[] randomBytes(Random random, int length)
    {
        byte[] bytes = new byte[length];
        random.nextBytes(bytes);
        return bytes;
    }
}
