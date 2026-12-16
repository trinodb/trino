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
package io.trino.parquet.reader.decoders;

import io.airlift.slice.Slice;
import io.trino.parquet.reader.SimpleSliceInputStream;
import io.trino.parquet.reader.decoders.DeltaBinaryPackedDecoders.DeltaBinaryPackedByteDecoder;
import io.trino.parquet.reader.decoders.DeltaBinaryPackedDecoders.DeltaBinaryPackedIntDecoder;
import io.trino.parquet.reader.decoders.DeltaBinaryPackedDecoders.DeltaBinaryPackedLongDecoder;
import io.trino.parquet.reader.decoders.DeltaBinaryPackedDecoders.DeltaBinaryPackedShortDecoder;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.values.ValuesWriter;
import org.apache.parquet.column.values.delta.DeltaBinaryPackingValuesWriterForInteger;
import org.apache.parquet.column.values.delta.DeltaBinaryPackingValuesWriterForLong;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalInt;
import java.util.Random;
import java.util.function.IntToLongFunction;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.parquet.ParquetEncoding.DELTA_BINARY_PACKED;
import static io.trino.parquet.ParquetReaderUtils.readUleb128Int;
import static io.trino.parquet.ParquetReaderUtils.readUleb128Long;
import static io.trino.parquet.reader.decoders.AbstractValueDecodersTest.createField;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDeltaBinaryPackedDecoders
{
    private static final int VALUE_COUNT = 5_000;
    private static final long SENTINEL = -1;
    // The first value of a page is stored in the header, so skipping 1 + 128 * n values from the start of a page ends
    // on a block boundary. After reading 10 values, a skip of 119 + 128 * n ends on one.
    private static final int[] SKIP_COUNTS = {1, 2, 119, 128, 129, 130, 247, 1153, 1 + 128 * 20};
    private static final int[] READ_LENGTHS = {127, 128, 129, 300, 1000};
    // Block size and mini-blocks per block. parquet-mr writes 128 / 4 by default.
    private static final int[][] BLOCK_CONFIGS = {{128, 4}, {128, 2}, {128, 1}, {256, 8}, {256, 4}};
    private static final DecoderType LONG = new DecoderType("long", true, DeltaBinaryPackedLongDecoder::new);
    private static final DecoderType INT = new DecoderType("int", false, DeltaBinaryPackedIntDecoder::new);
    private static final DecoderType SHORT = new DecoderType("short", false, DeltaBinaryPackedShortDecoder::new);
    private static final DecoderType BYTE = new DecoderType("byte", false, DeltaBinaryPackedByteDecoder::new);
    private static final List<DecoderType> DECODER_TYPES = List.of(LONG, INT, SHORT, BYTE);

    @Test
    public void testLong()
    {
        DecoderType type = LONG;
        test(type, "jitter", jitter(1_700_000_000_123L, 1000));
        test(type, "constant", _ -> 42);
        test(type, "constant step", i -> 1_700_000_000_000L + 1000L * i);
        test(type, "mixed mini-block widths", mixedWidths(1_000_000));
        assertMixedBitWidths(writePage(values(mixedWidths(1_000_000)), true));
    }

    @Test
    public void testInt()
    {
        DecoderType type = INT;
        test(type, "jitter", jitter(1_000_000, 10));
        test(type, "constant", _ -> 42);
        test(type, "constant step", i -> 1_000_000 + 10L * i);
        test(type, "mixed mini-block widths", mixedWidths(10_000));
        assertMixedBitWidths(writePage(values(mixedWidths(10_000)), false));
    }

    @Test
    public void testShort()
    {
        DecoderType type = SHORT;
        test(type, "sawtooth", i -> i % 1000 - 500);
        test(type, "constant", _ -> 42);
        // Values 128k to 128k + 32 make the 32 deltas of the first mini-block of block k
        IntToLongFunction mixedWidths = i -> (i % 128 <= 32 ? i % 2 : (i * 7919) % 20_000) - 10_000;
        test(type, "mixed mini-block widths", mixedWidths);
        assertMixedBitWidths(writePage(values(mixedWidths), false));
    }

    @Test
    public void testByte()
    {
        DecoderType type = BYTE;
        test(type, "sawtooth", i -> i % 100 - 50);
        test(type, "constant", _ -> 42);
        // Values 128k to 128k + 32 make the 32 deltas of the first mini-block of block k
        IntToLongFunction mixedWidths = i -> (i % 128 <= 32 ? i % 2 : (i * 97) % 256) - 128;
        test(type, "mixed mini-block widths", mixedWidths);
        assertMixedBitWidths(writePage(values(mixedWidths), false));
    }

    @Test
    public void testTransformedValuesBeforeOffset()
    {
        // The time decoder converts values in place after the delta decoder reads them, so the slot before the next
        // read holds a converted value. The first read ends on a block boundary: 1 header value + 128 deltas.
        long[] values = values(jitter(1_000_000, 1000));
        Slice page = writePage(values, true);
        for (int length : READ_LENGTHS) {
            ValueDecoder<long[]> decoder = new ValueDecoders(createField(INT64, OptionalInt.empty(), TIME_MICROS)).getTimeMicrosDecoder(DELTA_BINARY_PACKED);
            decoder.init(new SimpleSliceInputStream(page));
            long[] output = new long[129 + length];
            decoder.read(output, 0, 129);
            decoder.read(output, 129, length);
            long[] expected = Arrays.stream(values, 0, 129 + length).map(value -> value * PICOSECONDS_PER_MICROSECOND).toArray();
            assertThat(output).as("read 129, read %s", length).isEqualTo(expected);
        }
    }

    @Test
    public void testRandomSequences()
    {
        // Random reads and skips the way the column readers call the decoder: reads continue the output, skips do not
        // move it, and the caller may switch to another buffer or change the value before the offset between calls
        Random random = new Random(42);
        for (DecoderType type : DECODER_TYPES) {
            for (int[] config : BLOCK_CONFIGS) {
                for (int iteration = 0; iteration < 20; iteration++) {
                    long[] values = randomValues(type, random);
                    Slice page = writePage(values, type.int64(), config[0], config[1]);
                    String description = "%s %s/%s iteration %s".formatted(type.name(), config[0], config[1], iteration);
                    readRandomSequence(type, page, values, config[0], random, description);
                }
            }
        }
    }

    private static void readRandomSequence(DecoderType type, Slice page, long[] values, int blockSize, Random random, String description)
    {
        ValueDecoder<Object> decoder = type.create(page);
        Object output = null;
        long[] expected = null;
        int offset = 0;
        int position = 0;
        while (position < values.length) {
            int operation = random.nextInt(10);
            if (output == null || operation == 0) {
                if (output != null) {
                    assertRange(type, output, expected, 0, expected.length, description);
                }
                // A new buffer, as for a new batch or the temporary buffer of a chunk with nulls. The slots before the
                // offset hold values the decoder did not write.
                offset = random.nextInt(4);
                output = type.newOutput(offset + values.length - position);
                expected = new long[offset + values.length - position];
                Arrays.fill(expected, type.narrow(SENTINEL));
            }
            else if (operation == 1) {
                decoder.skip(0);
            }
            else if (operation <= 3) {
                // Half of the skips end on a block boundary, where the next read starts with a full block
                int skip = random.nextBoolean() ? random.nextInt(1, 2 * blockSize) : nextBlockStart(position, blockSize, random) - position;
                skip = Math.min(skip, values.length - position);
                decoder.skip(skip);
                position += skip;
            }
            else {
                if (offset > 0 && random.nextBoolean()) {
                    // The caller changes the value before the offset, as InlineTransformDecoder does
                    long changed = type.narrow(random.nextLong());
                    type.set(output, offset - 1, changed);
                    expected[offset - 1] = changed;
                }
                // Half of the reads end on a block boundary, so the next call starts with a full block
                int length = random.nextBoolean() ? random.nextInt(1, 3 * blockSize) : nextBlockStart(position, blockSize, random) - position;
                length = Math.min(length, values.length - position);
                decoder.read(output, offset, length);
                for (int i = 0; i < length; i++) {
                    expected[offset + i] = type.narrow(values[position + i]);
                }
                // The values read, and the slot before them, which the decoder must leave alone
                int from = Math.max(offset - 1, 0);
                assertRange(type, output, expected, from, offset + length, "%s: read %s at offset %s, value %s".formatted(description, length, offset, position));
                offset += length;
                position += length;
            }
        }
        assertRange(type, output, expected, 0, expected.length, description);
    }

    private static void assertRange(DecoderType type, Object output, long[] expected, int from, int to, String description)
    {
        long[] actual = new long[to - from];
        for (int i = from; i < to; i++) {
            actual[i - from] = type.get(output, i);
        }
        assertThat(actual).as(description).isEqualTo(Arrays.copyOfRange(expected, from, to));
    }

    // The first value of a page is in the header, so blocks start 1 + blockSize * n values into the page
    private static int nextBlockStart(int position, int blockSize, Random random)
    {
        int next = position == 0 ? 1 : ((position - 1) / blockSize + 1) * blockSize + 1;
        return next + blockSize * random.nextInt(3);
    }

    private static long[] randomValues(DecoderType type, Random random)
    {
        // Byte and short values stay within half of their range, so every delta fits the type
        long bound = switch (type.name()) {
            case "byte" -> 60;
            case "short" -> 15_000;
            default -> 500_000_000;
        };
        long base = type.int64() ? 1_700_000_000_000L : 0;
        int kind = random.nextInt(3);
        int step = 1 + random.nextInt(type.int64() ? 1000 : 50);
        long value = random.nextLong(-bound, bound + 1);
        long[] values = new long[VALUE_COUNT];
        for (int i = 0; i < VALUE_COUNT; i++) {
            if (kind == 0) {
                // A random walk
                value = Math.clamp(value + random.nextInt(-step, step + 1), -bound, bound);
            }
            else if (kind == 1) {
                // Mostly small steps with large jumps, so the mini-blocks of a block have different bit widths
                value = random.nextInt(8) == 0 ? random.nextLong(-bound, bound + 1) : Math.clamp(value + random.nextInt(-1, 2), -bound, bound);
            }
            // Otherwise one value for the whole page, so every bit width is 0
            values[i] = base + value;
        }
        return values;
    }

    private static void test(DecoderType type, String data, IntToLongFunction generator)
    {
        long[] values = values(generator);
        Slice page = writePage(values, type.int64());
        for (int skip : SKIP_COUNTS) {
            for (int length : READ_LENGTHS) {
                // The output already holds a value from an earlier page, as when a batch spans a page boundary
                ValueDecoder<Object> decoder = type.create(page);
                Object output = type.newOutput(length + 1);
                decoder.skip(skip);
                decoder.read(output, 1, length);
                assertValues(type, output, 1, values, skip, length, "%s %s: skip %s, read %s".formatted(type.name(), data, skip, length));
                assertSentinel(type, output, 0, "%s %s: skip %s, read %s".formatted(type.name(), data, skip, length));

                // A read at offset 0 has no slot before it
                decoder = type.create(page);
                output = type.newOutput(length);
                decoder.skip(skip);
                decoder.read(output, 0, length);
                assertValues(type, output, 0, values, skip, length, "%s %s: skip %s, read %s at offset 0".formatted(type.name(), data, skip, length));

                // The output holds a value this decoder read before the skip
                decoder = type.create(page);
                output = type.newOutput(length + 10);
                decoder.read(output, 0, 10);
                decoder.skip(skip);
                decoder.read(output, 10, length);
                assertValues(type, output, 0, values, 0, 10, "%s %s: read 10 before skip %s".formatted(type.name(), data, skip));
                assertValues(type, output, 10, values, 10 + skip, length, "%s %s: read 10, skip %s, read %s".formatted(type.name(), data, skip, length));
            }

            // Read to the end of the page, through the last partial block
            ValueDecoder<Object> decoder = type.create(page);
            int remaining = VALUE_COUNT - skip;
            Object output = type.newOutput(remaining + 1);
            decoder.skip(skip);
            decoder.read(output, 1, remaining);
            assertValues(type, output, 1, values, skip, remaining, "%s %s: skip %s, read to the end".formatted(type.name(), data, skip));
            assertSentinel(type, output, 0, "%s %s: skip %s, read to the end".formatted(type.name(), data, skip));
        }

        // The first read ends on a block boundary, so the next read starts with a full block. The slot before its offset
        // holds a value this decoder never wrote there, as when the caller read the previous values into a temporary
        // buffer to unpack nulls.
        for (boolean skipZero : List.of(false, true)) {
            for (int length : READ_LENGTHS) {
                ValueDecoder<Object> decoder = type.create(page);
                Object first = type.newOutput(129);
                Object output = type.newOutput(length + 1);
                decoder.read(first, 0, 129);
                if (skipZero) {
                    decoder.skip(0);
                }
                decoder.read(output, 1, length);
                String description = "%s %s: read 129 elsewhere, skip(0) %s, read %s".formatted(type.name(), data, skipZero, length);
                assertValues(type, first, 0, values, 0, 129, description);
                assertValues(type, output, 1, values, 129, length, description);
                assertSentinel(type, output, 0, description);
            }
        }
    }

    private static void assertValues(DecoderType type, Object output, int outputOffset, long[] values, int valuesOffset, int length, String description)
    {
        long[] actual = new long[length];
        long[] expected = new long[length];
        for (int i = 0; i < length; i++) {
            actual[i] = type.get(output, outputOffset + i);
            expected[i] = type.narrow(values[valuesOffset + i]);
        }
        assertThat(actual).as(description).isEqualTo(expected);
    }

    // The decoder must not write before the offset it was given, which holds the caller's earlier value
    private static void assertSentinel(DecoderType type, Object output, int index, String description)
    {
        assertThat(type.get(output, index)).as("%s: slot %s", description, index).isEqualTo(type.narrow(SENTINEL));
    }

    private static IntToLongFunction jitter(long start, int step)
    {
        Random random = new Random(42);
        long[] values = new long[VALUE_COUNT];
        long value = start;
        for (int i = 0; i < VALUE_COUNT; i++) {
            value += step + random.nextInt(3) - 1;
            values[i] = value;
        }
        return i -> values[i];
    }

    private static IntToLongFunction mixedWidths(int largeDelta)
    {
        // Small deltas in the first mini-block of each block and large ones in the others, so the mini-blocks of one
        // block have different bit widths. The first value is in the page header, so the first mini-block of block k
        // holds the steps to values 128k + 1 to 128k + 32.
        Random random = new Random(42);
        long[] values = new long[VALUE_COUNT];
        long value = 0;
        for (int i = 0; i < VALUE_COUNT; i++) {
            value += Math.floorMod(i - 1, 128) < 32 ? random.nextInt(2) : random.nextInt(largeDelta);
            values[i] = value;
        }
        return i -> values[i];
    }

    private static long[] values(IntToLongFunction generator)
    {
        long[] values = new long[VALUE_COUNT];
        for (int i = 0; i < VALUE_COUNT; i++) {
            values[i] = generator.applyAsLong(i);
        }
        return values;
    }

    private static void assertMixedBitWidths(Slice page)
    {
        // Page header: block size, mini-blocks per block, value count, first value. Then the first block: min delta and
        // one bit width byte per mini-block.
        SimpleSliceInputStream input = new SimpleSliceInputStream(page);
        readUleb128Int(input);
        int miniBlocks = readUleb128Int(input);
        readUleb128Int(input);
        readUleb128Long(input);
        readUleb128Long(input);
        byte[] bitWidths = new byte[miniBlocks];
        input.readBytes(bitWidths, 0, miniBlocks);
        assertThat(IntStream.range(0, miniBlocks).map(i -> bitWidths[i]).distinct().count())
                .as("distinct bit widths in the first block %s", Arrays.toString(bitWidths))
                .isGreaterThan(1);
    }

    private static Slice writePage(long[] values, boolean int64)
    {
        return writePage(values, int64, 128, 4);
    }

    private static Slice writePage(long[] values, boolean int64, int blockSize, int miniBlocks)
    {
        ValuesWriter writer = int64
                ? new DeltaBinaryPackingValuesWriterForLong(blockSize, miniBlocks, VALUE_COUNT * 8, VALUE_COUNT * 8, HeapByteBufferAllocator.getInstance())
                : new DeltaBinaryPackingValuesWriterForInteger(blockSize, miniBlocks, VALUE_COUNT * 4, VALUE_COUNT * 4, HeapByteBufferAllocator.getInstance());
        for (long value : values) {
            if (int64) {
                writer.writeLong(value);
            }
            else {
                writer.writeInteger((int) value);
            }
        }
        try {
            return wrappedBuffer(writer.getBytes().toByteArray());
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private record DecoderType(String name, boolean int64, Supplier<ValueDecoder<?>> factory)
    {
        @SuppressWarnings("unchecked")
        ValueDecoder<Object> create(Slice page)
        {
            ValueDecoder<Object> decoder = (ValueDecoder<Object>) factory.get();
            decoder.init(new SimpleSliceInputStream(page));
            return decoder;
        }

        Object newOutput(int size)
        {
            Object output = switch (name) {
                case "long" -> new long[size];
                case "int" -> new int[size];
                case "short" -> new short[size];
                case "byte" -> new byte[size];
                default -> throw new IllegalArgumentException(name);
            };
            // A value the decoder did not write, in the slot before each read
            for (int i = 0; i < size; i++) {
                set(output, i, SENTINEL);
            }
            return output;
        }

        void set(Object output, int index, long value)
        {
            switch (output) {
                case long[] array -> array[index] = value;
                case int[] array -> array[index] = (int) value;
                case short[] array -> array[index] = (short) value;
                case byte[] array -> array[index] = (byte) value;
                default -> throw new IllegalArgumentException(output.getClass().getName());
            }
        }

        long get(Object output, int index)
        {
            return switch (output) {
                case long[] array -> array[index];
                case int[] array -> array[index];
                case short[] array -> array[index];
                case byte[] array -> array[index];
                default -> throw new IllegalArgumentException(output.getClass().getName());
            };
        }

        long narrow(long value)
        {
            return switch (name) {
                case "long" -> value;
                case "int" -> (int) value;
                case "short" -> (short) value;
                case "byte" -> (byte) value;
                default -> throw new IllegalArgumentException(name);
            };
        }
    }
}
