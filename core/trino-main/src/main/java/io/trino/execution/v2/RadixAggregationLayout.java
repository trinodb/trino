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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionKind;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;

/// The keys and states of a radix aggregation as 64-bit words.
///
/// The key columns pack into one or more key words. The first word takes no memory of its own, since
/// the hash replaces it: it mixes with the others into a 64-bit hash that has exactly one first word
/// for any values of the others. Rows with the same hash, the same other words and the same null bits
/// have the same key.
///
/// Every row carries the states of the aggregations over the input rows it stands for, so the
/// result of a partial aggregation and a group of this one have the same shape and merge in the
/// same way. A state of zero bits is empty, so a new group in cleared memory needs no
/// initialization.
final class RadixAggregationLayout
{
    // These hold at most 10 keys, so the keys and the aggregations have a null bit each in one word
    private static final int MAX_KEY_WORDS = 5;
    // Keeps the widest row within a line of RadixRows
    private static final int MAX_STATE_COLUMNS = 24;

    /// The low bits of a hash, which are the high bits of the hashed word. They are 0 for one key word
    /// below 2^43 without nulls. Most single keys are that small, and their rows get by with fewer bits.
    static final int SPARE_HASH_BITS = 21;
    private static final int MIXED_BITS = Long.SIZE - SPARE_HASH_BITS;
    private static final long MIXED_MASK = (1L << MIXED_BITS) - 1;
    // At least half of the bits, so that the same xor with the shifted value undoes itself
    private static final int MIXED_SHIFT = (MIXED_BITS + 1) / 2;
    private static final long HIGH_BITS_MULTIPLIER = 0xD6E8_FEB8_6659_FD93L;

    private static final long HASH_MULTIPLIER = 0x9E37_79B9_7F4A_7C15L;
    private static final long HASH_INVERSE = inverse(HASH_MULTIPLIER);
    private static final long NULLS_MULTIPLIER = 0x9FB2_1C65_1E98_DF25L;
    // One for each key word. The first word is part of the hash as it is.
    private static final long[] WORD_MULTIPLIERS = {0, 0xC2B2_AE3D_27D4_EB4FL, 0xFF51_AFD7_ED55_8CCDL, 0xA076_1D64_78BD_642FL, 0x8BB8_4B93_962E_ACC9L};

    private static final CatalogSchemaFunctionName COUNT = builtinFunctionName("count");
    private static final CatalogSchemaFunctionName SUM = builtinFunctionName("sum");
    private static final CatalogSchemaFunctionName AVG = builtinFunctionName("avg");
    private static final CatalogSchemaFunctionName MIN = builtinFunctionName("min");
    private static final CatalogSchemaFunctionName MAX = builtinFunctionName("max");

    /// How two values of a state combine
    enum Merge
    {
        /// A count, which cannot overflow
        ADD(1),
        /// A sum of bigints, which fails when it overflows
        SUM(1),
        ADD_DOUBLE(1),
        /// Low word, high word, and the number of times the sum passed 128 bits
        ADD_INT128(3),
        MIN(1),
        MAX(1),
        /**/;

        private final int columns;

        Merge(int columns)
        {
            this.columns = columns;
        }

        /// The number of columns the state has in a [RadixBatch] and in a buffered row
        int columns()
        {
            return columns;
        }
    }

    enum Function
    {
        COUNT(Merge.ADD),
        SUM_BIGINT(Merge.SUM),
        SUM_DOUBLE(Merge.ADD_DOUBLE),
        SUM_DECIMAL(Merge.ADD_INT128),
        // Also the average of bigints, whose state has their sum as a double
        AVERAGE_DOUBLE(Merge.ADD_DOUBLE, Merge.ADD),
        AVERAGE_DECIMAL(Merge.ADD_INT128, Merge.ADD),
        MIN(Merge.MIN),
        MAX(Merge.MAX),
        /**/;

        private final List<Merge> merges;

        Function(Merge... merges)
        {
            this.merges = ImmutableList.copyOf(merges);
        }
    }

    /// Part of the key word `word`, `bits` wide, starting at bit `shift`
    record KeyColumn(Type type, int word, int shift, int bits) {}

    /// @param firstState the first of the states the function uses, in the order it declares them
    /// @param nullBit the bit of the nulls word that is set when the aggregation has seen no value. It is never
    ///         set for counts and averages, whose states show that with a count of 0.
    record AggregateColumn(Function function, Type intermediateType, Type outputType, int firstState, int nullBit) {}

    /// @param column the first column of the state in a [RadixBatch]
    record State(Merge merge, int column, int nullBit) {}

    /// The offsets of the words of a group in a [RadixGroupTable]. The hash is the first word and
    /// the other key words follow.
    ///
    /// @param nulls the offset of the word with the null bits of the keys and a bit for each aggregation that has seen a value, or -1 if nothing is null
    /// @param states the offset of the first word of each state
    /// @param words the words of a group
    record TableLayout(int nulls, int[] states, int words) {}

    private final List<KeyColumn> keys;
    private final int keyWords;
    private final List<AggregateColumn> aggregates;
    private final List<State> states;
    private final int stateColumns;

    /// The layout of an aggregation that reads partial states, or empty if it is not supported
    ///
    /// @param stateTypes the type of the state of each aggregation
    static Optional<RadixAggregationLayout> create(AggregationNode node, List<Type> stateTypes)
    {
        List<Type> keyTypes = node.getGroupingKeys().stream().map(Symbol::type).collect(toImmutableList());
        if (keyTypes.isEmpty() || keyTypes.stream().anyMatch(type -> keyBits(type) == 0)) {
            return Optional.empty();
        }
        List<KeyColumn> keys = keyColumns(keyTypes);

        ImmutableList.Builder<AggregateColumn> aggregates = ImmutableList.builder();
        int state = 0;
        int index = 0;
        for (Map.Entry<Symbol, Aggregation> entry : node.getAggregations().entrySet()) {
            Optional<Function> function = function(entry.getValue());
            if (function.isEmpty()) {
                return Optional.empty();
            }
            aggregates.add(new AggregateColumn(function.get(), stateTypes.get(index), entry.getKey().type(), state, keys.size() + index));
            state += function.get().merges.size();
            index++;
        }
        RadixAggregationLayout layout = new RadixAggregationLayout(keys, aggregates.build());
        if (layout.keyWords > MAX_KEY_WORDS || layout.stateColumns > MAX_STATE_COLUMNS) {
            return Optional.empty();
        }
        return Optional.of(layout);
    }

    private RadixAggregationLayout(List<KeyColumn> keys, List<AggregateColumn> aggregates)
    {
        this.keys = ImmutableList.copyOf(keys);
        this.aggregates = ImmutableList.copyOf(aggregates);
        keyWords = keys.stream().mapToInt(KeyColumn::word).max().orElseThrow() + 1;
        ImmutableList.Builder<State> states = ImmutableList.builder();
        int column = 0;
        for (AggregateColumn aggregate : aggregates) {
            for (Merge merge : aggregate.function().merges) {
                states.add(new State(merge, column, aggregate.nullBit()));
                column += merge.columns();
            }
        }
        this.states = states.build();
        stateColumns = column;
    }

    // Two keys of 32 bits or less share a word. Longer keys go first, since the first word is free: the hash replaces it.
    private static List<KeyColumn> keyColumns(List<Type> types)
    {
        List<Integer> longKeys = IntStream.range(0, types.size()).filter(key -> keyBits(types.get(key)) == Long.SIZE).boxed().collect(toImmutableList());
        List<Integer> shortKeys = IntStream.range(0, types.size()).filter(key -> keyBits(types.get(key)) == Integer.SIZE).boxed().collect(toImmutableList());
        KeyColumn[] columns = new KeyColumn[types.size()];
        for (int i = 0; i < longKeys.size(); i++) {
            int key = longKeys.get(i);
            columns[key] = new KeyColumn(types.get(key), i, 0, Long.SIZE);
        }
        for (int i = 0; i < shortKeys.size(); i++) {
            int key = shortKeys.get(i);
            columns[key] = new KeyColumn(types.get(key), longKeys.size() + i / 2, (i % 2) * Integer.SIZE, Integer.SIZE);
        }
        return ImmutableList.copyOf(columns);
    }

    // The bits of a type whose values are equal exactly when their bits are, or 0 for any other type
    private static int keyBits(Type type)
    {
        if (type.equals(BIGINT) ||
                (type instanceof DecimalType decimal && decimal.isShort()) ||
                (type instanceof TimestampType timestamp && timestamp.isShort())) {
            return Long.SIZE;
        }
        if (type.equals(INTEGER) || type.equals(DATE) || type.equals(SMALLINT) || type.equals(TINYINT)) {
            return Integer.SIZE;
        }
        return 0;
    }

    private static Optional<Function> function(Aggregation aggregation)
    {
        ResolvedFunction function = aggregation.getResolvedFunction();
        if (function.functionKind() != FunctionKind.AGGREGATE ||
                aggregation.isDistinct() ||
                aggregation.getMask().isPresent() ||
                aggregation.getFilter().isPresent() ||
                aggregation.getOrderingScheme().isPresent() ||
                aggregation.getArguments().size() != 1 ||
                !(aggregation.getArguments().getFirst() instanceof Reference)) {
            return Optional.empty();
        }
        CatalogSchemaFunctionName name = function.name();
        List<Type> arguments = function.signature().getArgumentTypes();
        // Overloads such as max(x, n) keep a different state
        if (arguments.size() > 1) {
            return Optional.empty();
        }
        if (name.equals(COUNT)) {
            return Optional.of(Function.COUNT);
        }
        if (arguments.isEmpty()) {
            return Optional.empty();
        }
        Type type = arguments.getFirst();
        if (name.equals(SUM)) {
            if (type.equals(BIGINT)) {
                return Optional.of(Function.SUM_BIGINT);
            }
            if (type.equals(DOUBLE)) {
                return Optional.of(Function.SUM_DOUBLE);
            }
            if (type instanceof DecimalType) {
                return Optional.of(Function.SUM_DECIMAL);
            }
        }
        if (name.equals(AVG)) {
            if (type.equals(BIGINT) || type.equals(DOUBLE)) {
                return Optional.of(Function.AVERAGE_DOUBLE);
            }
            if (type instanceof DecimalType) {
                return Optional.of(Function.AVERAGE_DECIMAL);
            }
        }
        // The types usable as keys are ordered as signed integers
        if (name.equals(MIN) && keyBits(type) > 0) {
            return Optional.of(Function.MIN);
        }
        if (name.equals(MAX) && keyBits(type) > 0) {
            return Optional.of(Function.MAX);
        }
        return Optional.empty();
    }

    List<KeyColumn> keys()
    {
        return keys;
    }

    int keyWords()
    {
        return keyWords;
    }

    /// Whether two keys share a key word, each with half of it
    boolean isShared(int keyWord)
    {
        return keys.stream().anyMatch(key -> key.word() == keyWord && key.shift() > 0);
    }

    List<AggregateColumn> aggregates()
    {
        return aggregates;
    }

    List<State> states()
    {
        return states;
    }

    int stateColumns()
    {
        return stateColumns;
    }

    /// The null bits of the key columns
    long keyNullMask()
    {
        return (1L << keys.size()) - 1;
    }

    /// The null bits of the aggregations
    long stateNullMask()
    {
        return ((1L << aggregates.size()) - 1) << keys.size();
    }

    TableLayout tableLayout(boolean nullable)
    {
        int words = keyWords;
        int nulls = -1;
        if (nullable) {
            nulls = words;
            words++;
        }
        int[] offsets = new int[states.size()];
        for (int i = 0; i < offsets.length; i++) {
            offsets[i] = words;
            words += states.get(i).merge().columns();
        }
        return new TableLayout(nulls, offsets, words);
    }

    /// Replaces the first key word of each row with the hash of all of them
    void hash(RadixBatch batch)
    {
        hash(batch.hashes, batch.keyWords, batch.nulls, batch.hasNulls, keyNullMask(), batch.count);
    }

    /// Replaces the hash of each row with its first key word
    void restoreFirstWords(RadixBatch batch)
    {
        restoreFirstWords(batch.hashes, batch.keyWords, batch.nulls, batch.hasNulls, keyNullMask(), batch.count);
    }

    private static void hash(long[] firstWords, long[][] otherWords, long[] nulls, boolean hasNulls, long keyNullMask, int count)
    {
        for (int word = 0; word < otherWords.length; word++) {
            addProduct(firstWords, otherWords[word], WORD_MULTIPLIERS[word + 1], -1L, count);
        }
        if (hasNulls) {
            addProduct(firstWords, nulls, NULLS_MULTIPLIER, keyNullMask, count);
        }
        mix(firstWords, count);
    }

    /// Replaces the hash of each row with its first key word
    ///
    /// @param nulls the nulls word of each row as in a [RadixBatch], which counts only with `hasNulls`
    static void restoreFirstWords(long[] hashes, long[][] otherWords, long[] nulls, boolean hasNulls, long keyNullMask, int count)
    {
        unmix(hashes, count);
        for (int word = 0; word < otherWords.length; word++) {
            addProduct(hashes, otherWords[word], -WORD_MULTIPLIERS[word + 1], -1L, count);
        }
        if (hasNulls) {
            addProduct(hashes, nulls, -NULLS_MULTIPLIER, keyNullMask, count);
        }
    }

    private static void addProduct(long[] target, long[] words, long multiplier, long mask, int count)
    {
        for (int i = 0; i < count; i++) {
            target[i] += (words[i] & mask) * multiplier;
        }
    }

    // The high bits, which choose the partition and the slot in a table, depend on all bits of the word
    private static void mix(long[] words, int count)
    {
        for (int i = 0; i < count; i++) {
            long word = words[i];
            long high = word >>> MIXED_BITS;
            long mixed = (word & MIXED_MASK) ^ spread(high);
            words[i] = (((mixed ^ (mixed >>> MIXED_SHIFT)) * HASH_MULTIPLIER) << SPARE_HASH_BITS) | high;
        }
    }

    private static void unmix(long[] hashes, int count)
    {
        for (int i = 0; i < count; i++) {
            long hash = hashes[i];
            long high = hash & ((1L << SPARE_HASH_BITS) - 1);
            long mixed = ((hash >>> SPARE_HASH_BITS) * HASH_INVERSE) & MIXED_MASK;
            hashes[i] = (mixed ^ (mixed >>> MIXED_SHIFT) ^ spread(high)) | (high << MIXED_BITS);
        }
    }

    // A shift alone would cancel out against the other bits when both count up, as with two dense keys in one word
    private static long spread(long high)
    {
        return (high * HIGH_BITS_MULTIPLIER) & MIXED_MASK;
    }

    // Newton's iteration for the inverse of an odd number modulo 2^64
    private static long inverse(long odd)
    {
        long inverse = odd;
        for (int i = 0; i < 5; i++) {
            inverse *= 2 - odd * inverse;
        }
        return inverse;
    }
}
