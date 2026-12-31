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
package io.trino.sql.gen.tile;

import com.google.common.annotations.VisibleForTesting;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import jakarta.annotation.Nullable;

import static io.trino.spi.block.Bitmap.wordsForBits;
import static java.util.Objects.checkFromIndexSize;

/// Points a register to the selected rows of a block, one tile at a time.
interface TileLoader
{
    /// The minimum number of rows in a tile for gathering validity bits eight rows at a time. In benchmarks, that made projections up
    /// to 1.6 times as fast on Graviton4 and Graviton5, but slower for fewer rows, and up to 10% slower on Xeon 6.
    // TODO: The benchmarks ran on JDK 25.0.5. Run BenchmarkTiledProjection again after a JDK upgrade, and remove the check for aarch64
    //  and this minimum when the JIT compiles the loop over single rows to equally fast code.
    int MIN_UNROLLED_VALIDITY_ROWS = "aarch64".equals(System.getProperty("os.arch")) ? 320 : Integer.MAX_VALUE;

    /// Loads the selected rows from `start` to `start + length`.
    void load(int start, int length);

    /// A range of a flat block is read in place, or copied if the register needs offset 0. Booleans are unpacked instead, and other
    /// rows are gathered. All but the first use scratch space for `capacity` rows, which is the size of the largest tile.
    static TileLoader createTileLoader(TileRegister register, boolean zeroOffset, Block block, SelectedPositions selectedPositions, int capacity)
    {
        RawValues source = rawValues(block.getUnderlyingValueBlock());
        int offset = selectedPositions.getOffset();
        if (!selectedPositions.isList()) {
            checkFromIndexSize(offset, selectedPositions.size(), block.getPositionCount());
        }

        return switch (block) {
            case RunLengthEncodedBlock _ -> {
                // Every tile has the same rows, so they are written once, from the only position of the value
                new Gatherer(register, source, capacity).gather(new int[capacity], 0, capacity);
                yield (_, _) -> {};
            }
            case DictionaryBlock dictionary when selectedPositions.isList() -> {
                int[] positions = selectedPositions.getPositions();
                int[] ids = dictionary.getRawIds();
                int idsOffset = dictionary.getRawIdsOffset();
                int[] selectedIds = new int[capacity];
                Gatherer gatherer = new Gatherer(register, source, capacity);
                yield (start, length) -> {
                    gatherInts(ids, idsOffset, positions, offset + start, selectedIds, length);
                    gatherer.gather(selectedIds, 0, length);
                };
            }
            case DictionaryBlock dictionary -> {
                int[] ids = dictionary.getRawIds();
                int idsOffset = dictionary.getRawIdsOffset() + offset;
                Gatherer gatherer = new Gatherer(register, source, capacity);
                yield (start, length) -> gatherer.gather(ids, idsOffset + start, length);
            }
            case ValueBlock _ when selectedPositions.isList() -> {
                int[] positions = selectedPositions.getPositions();
                Gatherer gatherer = new Gatherer(register, source, capacity);
                yield (start, length) -> gatherer.gather(positions, offset + start, length);
            }
            case BitArrayBlock _ -> {
                int[] values = new int[capacity];
                register.setValues(TileStorage.BOOLEAN, values, 0);
                yield (start, length) -> {
                    int valuesOffset = source.offset() + offset + start;
                    unpackBooleans((long[]) source.values(), valuesOffset, values, length);
                    register.setValidity(source.validity(), valuesOffset);
                    register.clearNullBooleans(length);
                };
            }
            case ValueBlock _ when zeroOffset -> {
                Object values = source.storage().allocate(capacity);
                int elementsPerValue = source.storage().elementsPerValue();
                register.setValues(source.storage(), values, 0);
                yield (start, length) -> {
                    System.arraycopy(source.values(), (source.offset() + offset + start) * elementsPerValue, values, 0, length * elementsPerValue);
                    register.setValidity(source.validity(), source.offset() + offset + start);
                };
            }
            case ValueBlock _ -> (start, _) -> {
                register.setValues(source.storage(), source.values(), (source.offset() + offset + start) * source.storage().elementsPerValue());
                register.setValidity(source.validity(), source.offset() + offset + start);
            };
        };
    }

    private static RawValues rawValues(ValueBlock block)
    {
        return switch (block) {
            case ByteArrayBlock bytes -> new RawValues(TileStorage.BYTE, bytes.getRawValues(), bytes.getRawValuesOffset(), bytes.getRawValueIsValid());
            case ShortArrayBlock shorts -> new RawValues(TileStorage.SHORT, shorts.getRawValues(), shorts.getRawValuesOffset(), shorts.getRawValueIsValid());
            case IntArrayBlock ints -> new RawValues(TileStorage.INT, ints.getRawValues(), ints.getRawValuesOffset(), ints.getRawValueIsValid());
            case LongArrayBlock longs -> new RawValues(TileStorage.LONG, longs.getRawValues(), longs.getRawValuesOffset(), longs.getRawValueIsValid());
            case BitArrayBlock booleans -> new RawValues(TileStorage.BOOLEAN, booleans.getRawValues(), booleans.getRawValuesOffset(), booleans.getRawValueIsValid());
            case Int128ArrayBlock int128s -> new RawValues(TileStorage.INT128, int128s.getRawValues(), int128s.getRawOffset(), int128s.getRawValueIsValid());
            default -> throw new IllegalArgumentException("Unsupported block: " + block.getClass().getName());
        };
    }

    private static void gatherBytes(byte[] values, int valuesOffset, int[] positions, int positionsOffset, byte[] output, int length)
    {
        for (int row = 0; row < length; row++) {
            output[row] = values[valuesOffset + positions[positionsOffset + row]];
        }
    }

    private static void gatherShorts(short[] values, int valuesOffset, int[] positions, int positionsOffset, short[] output, int length)
    {
        for (int row = 0; row < length; row++) {
            output[row] = values[valuesOffset + positions[positionsOffset + row]];
        }
    }

    private static void gatherInts(int[] values, int valuesOffset, int[] positions, int positionsOffset, int[] output, int length)
    {
        for (int row = 0; row < length; row++) {
            output[row] = values[valuesOffset + positions[positionsOffset + row]];
        }
    }

    private static void gatherLongs(long[] values, int valuesOffset, int[] positions, int positionsOffset, long[] output, int length)
    {
        for (int row = 0; row < length; row++) {
            output[row] = values[valuesOffset + positions[positionsOffset + row]];
        }
    }

    private static void gatherBooleans(long[] values, int valuesOffset, int[] positions, int positionsOffset, int[] output, int length)
    {
        for (int row = 0; row < length; row++) {
            int index = valuesOffset + positions[positionsOffset + row];
            output[row] = -(int) ((values[index >>> 6] >>> index) & 1);
        }
    }

    private static void unpackBooleans(long[] values, int valuesOffset, int[] output, int length)
    {
        for (int row = 0; row < length; row++) {
            int index = valuesOffset + row;
            output[row] = -(int) ((values[index >>> 6] >>> index) & 1);
        }
    }

    private static void gatherInt128s(long[] values, int valuesOffset, int[] positions, int positionsOffset, long[] output, int length)
    {
        for (int row = 0; row < length; row++) {
            int index = 2 * (valuesOffset + positions[positionsOffset + row]);
            output[2 * row] = values[index];
            output[2 * row + 1] = values[index + 1];
        }
    }

    /// Builds each word before it is stored, and does not branch on the data, because nulls are often unpredictable.
    @VisibleForTesting
    static void gatherValidity(long[] validity, int validityOffset, int[] positions, int positionsOffset, long[] output, int length, int minUnrolledRows)
    {
        if (length < minUnrolledRows) {
            gatherValiditySingleRows(validity, validityOffset, positions, positionsOffset, output, length);
            return;
        }
        for (int start = 0; start < length; start += Long.SIZE) {
            output[start / Long.SIZE] = gatherValidityWord(validity, validityOffset, positions, positionsOffset + start, Math.min(Long.SIZE, length - start));
        }
    }

    private static void gatherValiditySingleRows(long[] validity, int validityOffset, int[] positions, int positionsOffset, long[] output, int length)
    {
        for (int start = 0; start < length; start += Long.SIZE) {
            int count = Math.min(Long.SIZE, length - start);
            long word = 0;
            for (int bit = 0; bit < count; bit++) {
                int index = validityOffset + positions[positionsOffset + start + bit];
                word |= ((validity[index >>> 6] >>> index) & 1) << bit;
            }
            output[start / Long.SIZE] = word;
        }
    }

    /// Reads eight rows in each iteration, because the JIT compiles that to faster code than a loop over single rows on some CPUs.
    private static long gatherValidityWord(long[] validity, int validityOffset, int[] positions, int positionsOffset, int count)
    {
        long word = 0;
        int row = 0;
        for (; row <= count - 8; row += 8) {
            int index = positionsOffset + row;
            long bits = bit(validity, validityOffset + positions[index]) |
                    (bit(validity, validityOffset + positions[index + 1]) << 1) |
                    (bit(validity, validityOffset + positions[index + 2]) << 2) |
                    (bit(validity, validityOffset + positions[index + 3]) << 3) |
                    (bit(validity, validityOffset + positions[index + 4]) << 4) |
                    (bit(validity, validityOffset + positions[index + 5]) << 5) |
                    (bit(validity, validityOffset + positions[index + 6]) << 6) |
                    (bit(validity, validityOffset + positions[index + 7]) << 7);
            word |= bits << row;
        }
        for (; row < count; row++) {
            word |= bit(validity, validityOffset + positions[positionsOffset + row]) << row;
        }
        return word;
    }

    private static long bit(long[] bitmap, int index)
    {
        return (bitmap[index >>> 6] >>> index) & 1;
    }

    /// @param offset the first position, which is not the index of its first element if a value has two
    record RawValues(TileStorage storage, Object values, int offset, @Nullable long[] validity) {}

    final class Gatherer
    {
        private final TileRegister register;
        private final RawValues source;
        private final Object values;
        @Nullable
        private final long[] validity;

        private Gatherer(TileRegister register, RawValues source, int capacity)
        {
            this.register = register;
            this.source = source;
            this.values = source.storage().allocate(capacity);
            register.setValues(source.storage(), values, 0);
            if (source.validity() == null) {
                this.validity = null;
            }
            else {
                this.validity = new long[wordsForBits(capacity)];
                register.setValidity(validity, 0);
            }
        }

        private void gather(int[] positions, int positionsOffset, int length)
        {
            switch (source.storage()) {
                case BYTE -> gatherBytes((byte[]) source.values(), source.offset(), positions, positionsOffset, (byte[]) values, length);
                case SHORT -> gatherShorts((short[]) source.values(), source.offset(), positions, positionsOffset, (short[]) values, length);
                case INT -> gatherInts((int[]) source.values(), source.offset(), positions, positionsOffset, (int[]) values, length);
                case LONG -> gatherLongs((long[]) source.values(), source.offset(), positions, positionsOffset, (long[]) values, length);
                case BOOLEAN -> gatherBooleans((long[]) source.values(), source.offset(), positions, positionsOffset, (int[]) values, length);
                case INT128 -> gatherInt128s((long[]) source.values(), source.offset(), positions, positionsOffset, (long[]) values, length);
            }
            if (validity != null) {
                gatherValidity(source.validity(), source.offset(), positions, positionsOffset, validity, length, MIN_UNROLLED_VALIDITY_ROWS);
                if (source.storage() == TileStorage.BOOLEAN) {
                    register.clearNullBooleans(length);
                }
            }
        }
    }
}
