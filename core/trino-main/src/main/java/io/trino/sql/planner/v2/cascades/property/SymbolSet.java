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
package io.trino.sql.planner.v2.cascades.property;

import it.unimi.dsi.fastutil.ints.IntCollection;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.Arrays;
import java.util.NoSuchElementException;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * An immutable set of the dense symbol ids assigned by a {@link SymbolTable}.
 * <p>
 * Ids below 64 live in one {@code long}, so sets in most queries need no array and every set
 * operation is a couple of machine instructions. Iteration is always in ascending id order, which
 * makes everything derived from a set reproducible across JVMs. This is not true of a
 * {@code HashSet<Symbol>}, because some types have identity based hash codes.
 */
public final class SymbolSet
{
    private static final long[] NO_WORDS = {};
    private static final SymbolSet EMPTY = new SymbolSet(0, NO_WORDS);

    // ids 0 to 63
    private final long low;
    // ids from 64, without trailing zero words, so that equal sets have equal representations
    private final long[] high;

    private SymbolSet(long low, long[] high)
    {
        this.low = low;
        this.high = high;
    }

    public static SymbolSet empty()
    {
        return EMPTY;
    }

    public static SymbolSet of(int symbol)
    {
        checkArgument(symbol >= 0, "symbol is negative");
        if (symbol < Long.SIZE) {
            return new SymbolSet(1L << symbol, NO_WORDS);
        }
        long[] high = new long[symbol / Long.SIZE];
        high[high.length - 1] = 1L << symbol;
        return new SymbolSet(0, high);
    }

    public static SymbolSet of(int... symbols)
    {
        return copyOf(IntStream.of(symbols));
    }

    public static SymbolSet copyOf(IntCollection symbols)
    {
        return copyOf(symbols.intStream());
    }

    public static SymbolSet copyOf(IntStream symbols)
    {
        long low = 0;
        long[] high = NO_WORDS;
        for (int symbol : symbols.toArray()) {
            checkArgument(symbol >= 0, "symbol is negative");
            int word = symbol / Long.SIZE;
            if (word == 0) {
                low |= 1L << symbol;
                continue;
            }
            if (word > high.length) {
                high = Arrays.copyOf(high, word);
            }
            high[word - 1] |= 1L << symbol;
        }
        return create(low, high);
    }

    public boolean contains(int symbol)
    {
        checkArgument(symbol >= 0, "symbol is negative");
        return (word(symbol / Long.SIZE) & (1L << symbol)) != 0;
    }

    public boolean containsAll(SymbolSet other)
    {
        if ((other.low & ~low) != 0 || other.high.length > high.length) {
            return false;
        }
        for (int i = 0; i < other.high.length; i++) {
            if ((other.high[i] & ~high[i]) != 0) {
                return false;
            }
        }
        return true;
    }

    public boolean intersects(SymbolSet other)
    {
        if ((low & other.low) != 0) {
            return true;
        }
        for (int i = 0; i < Math.min(high.length, other.high.length); i++) {
            if ((high[i] & other.high[i]) != 0) {
                return true;
            }
        }
        return false;
    }

    public SymbolSet union(SymbolSet other)
    {
        if (containsAll(other)) {
            return this;
        }
        if (other.containsAll(this)) {
            return other;
        }
        long[] words = NO_WORDS;
        if (high.length > 0 || other.high.length > 0) {
            words = Arrays.copyOf(high, Math.max(high.length, other.high.length));
            for (int i = 0; i < other.high.length; i++) {
                words[i] |= other.high[i];
            }
        }
        return new SymbolSet(low | other.low, words);
    }

    public SymbolSet intersect(SymbolSet other)
    {
        long[] words = NO_WORDS;
        if (high.length > 0 && other.high.length > 0) {
            words = Arrays.copyOf(high, Math.min(high.length, other.high.length));
            for (int i = 0; i < words.length; i++) {
                words[i] &= other.high[i];
            }
        }
        return create(low & other.low, words);
    }

    public SymbolSet subtract(SymbolSet other)
    {
        if (!intersects(other)) {
            return this;
        }
        long[] words = high.clone();
        for (int i = 0; i < Math.min(words.length, other.high.length); i++) {
            words[i] &= ~other.high[i];
        }
        return create(low & ~other.low, words);
    }

    public boolean isEmpty()
    {
        return low == 0 && high.length == 0;
    }

    public int size()
    {
        int size = Long.bitCount(low);
        for (long word : high) {
            size += Long.bitCount(word);
        }
        return size;
    }

    /**
     * Returns the smallest symbol id in the set.
     */
    public int first()
    {
        int first = next(0);
        if (first < 0) {
            throw new NoSuchElementException("set is empty");
        }
        return first;
    }

    /**
     * Returns the smallest symbol id in the set that is not less than {@code from}, or {@code -1}
     * when there is none. This allows iteration without allocation:
     * <pre>{@code
     * for (int symbol = set.next(0); symbol >= 0; symbol = set.next(symbol + 1)) {
     * }
     * }</pre>
     */
    public int next(int from)
    {
        checkArgument(from >= 0, "from is negative");
        int index = from / Long.SIZE;
        if (index > high.length) {
            return -1;
        }
        long word = word(index) & (-1L << from);
        while (word == 0) {
            index++;
            if (index > high.length) {
                return -1;
            }
            word = word(index);
        }
        return index * Long.SIZE + Long.numberOfTrailingZeros(word);
    }

    /**
     * Returns the symbols in ascending order.
     */
    public IntImmutableList toList()
    {
        return new IntImmutableList(stream().toArray());
    }

    /**
     * Returns the symbols in ascending order.
     */
    public IntStream stream()
    {
        return IntStream.iterate(next(0), symbol -> symbol >= 0, symbol -> next(symbol + 1));
    }

    private long word(int index)
    {
        if (index == 0) {
            return low;
        }
        return index <= high.length ? high[index - 1] : 0;
    }

    private static SymbolSet create(long low, long[] high)
    {
        int length = high.length;
        while (length > 0 && high[length - 1] == 0) {
            length--;
        }
        if (length == 0) {
            return low == 0 ? EMPTY : new SymbolSet(low, NO_WORDS);
        }
        return new SymbolSet(low, length == high.length ? high : Arrays.copyOf(high, length));
    }

    @Override
    public boolean equals(Object o)
    {
        return o instanceof SymbolSet other
                && low == other.low
                && Arrays.equals(high, other.high);
    }

    @Override
    public int hashCode()
    {
        return 31 * Long.hashCode(low) + Arrays.hashCode(high);
    }

    @Override
    public String toString()
    {
        return Arrays.toString(stream().toArray());
    }
}
