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
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionKind;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.Step;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.IntUnaryOperator;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.block.Bitmap.copyBits;
import static io.trino.spi.block.Bitmap.hasUnsetBit;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static java.lang.Double.doubleToLongBits;
import static java.lang.Double.longBitsToDouble;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.multiplyExact;
import static java.util.Objects.requireNonNull;

/// The states of a partial aggregation for a batch in which every row is a group of its own, as
/// when partial aggregation is bypassed. For these aggregations the state of one row is a simple
/// function of the argument, so the state column is made directly from the argument column instead
/// of running an accumulator. Each state is encoded as the accumulator encodes it, so any later
/// step can read it.
///
/// @param argumentChannel the input channel of the argument, absent for `count(*)`
/// @param conversion makes the state column, or is absent when the argument column is the state column
record SingleRowState(OptionalInt argumentChannel, Optional<Conversion> conversion)
{
    private static final CatalogSchemaFunctionName COUNT = builtinFunctionName("count");
    private static final CatalogSchemaFunctionName SUM = builtinFunctionName("sum");
    private static final CatalogSchemaFunctionName AVG = builtinFunctionName("avg");
    // Aliases, such as arbitrary for any_value and every for bool_and, resolve to these names
    private static final Set<CatalogSchemaFunctionName> VALUE_STATES = ImmutableSet.of(
            builtinFunctionName("min"),
            builtinFunctionName("max"),
            builtinFunctionName("any_value"));
    private static final Set<CatalogSchemaFunctionName> BOOLEAN_STATES = ImmutableSet.of(
            builtinFunctionName("bool_and"),
            builtinFunctionName("bool_or"));
    private static final Type AVERAGE_STATE = RowType.anonymous(ImmutableList.of(DOUBLE, BIGINT));

    private static final int MAX_DECIMAL_STATE_BYTES = 2 * Long.BYTES;
    private static final Block ONE = new LongArrayBlock(1, Optional.empty(), new long[] {1});

    @FunctionalInterface
    interface Conversion
    {
        /// Returns states that never refer to the argument
        Block convert(@Nullable Block argument, int positionCount);
    }

    @FunctionalInterface
    private interface ValueConversion
    {
        /// Row `i` has the value at `ids[idsOffset + i]`, or at `i` when there are no ids
        Block convert(ValueBlock values, @Nullable int[] ids, int idsOffset, int positionCount);
    }

    SingleRowState
    {
        requireNonNull(argumentChannel, "argumentChannel is null");
        requireNonNull(conversion, "conversion is null");
        checkArgument(argumentChannel.isPresent() || conversion.isPresent(), "No argument to use as the state");
    }

    SingleRowState mapInputChannel(IntUnaryOperator mapping)
    {
        return new SingleRowState(argumentChannel.stream().map(mapping).findFirst(), conversion);
    }

    /// Returns empty when the accumulator has to make the states
    static Optional<SingleRowState> forAggregation(Aggregation aggregation, Step step, Type stateType, ChannelLayout input)
    {
        if (step == Step.INTERMEDIATE) {
            // Combining one state into an empty group leaves it as it is, whatever the function
            Symbol state = aggregation.getArguments().stream()
                    .filter(Reference.class::isInstance)
                    .map(Symbol::from)
                    .collect(onlyElement());
            return Optional.of(new SingleRowState(OptionalInt.of(input.channel(state)), Optional.empty()));
        }
        ResolvedFunction function = aggregation.getResolvedFunction();
        if (step != Step.PARTIAL ||
                function.functionKind() != FunctionKind.AGGREGATE ||
                aggregation.getMask().isPresent() ||
                aggregation.getFilter().isPresent() ||
                aggregation.isDistinct() ||
                aggregation.getOrderingScheme().isPresent() ||
                !aggregation.getArguments().stream().allMatch(Reference.class::isInstance)) {
            return Optional.empty();
        }

        CatalogSchemaFunctionName name = function.name();
        List<Type> argumentTypes = function.signature().getArgumentTypes();
        if (argumentTypes.isEmpty()) {
            if (name.equals(COUNT) && stateType.equals(BIGINT)) {
                return Optional.of(new SingleRowState(OptionalInt.empty(), Optional.of((_, positionCount) -> RunLengthEncodedBlock.create(ONE, positionCount))));
            }
            return Optional.empty();
        }
        // Overloads such as max(x, n) keep a different state
        if (argumentTypes.size() != 1) {
            return Optional.empty();
        }
        Type type = argumentTypes.getFirst();
        OptionalInt channel = OptionalInt.of(input.channel(Symbol.from(aggregation.getArguments().getFirst())));
        if (stateType.equals(type) && isArgument(name, type)) {
            return Optional.of(new SingleRowState(channel, Optional.empty()));
        }
        return valueConversion(name, type, stateType)
                .map(conversion -> new SingleRowState(channel, Optional.of((argument, positionCount) -> convert(conversion, argument, positionCount))));
    }

    /// Whether the state after one value is the value, and is null without one
    private static boolean isArgument(CatalogSchemaFunctionName name, Type type)
    {
        return VALUE_STATES.contains(name) ||
                (BOOLEAN_STATES.contains(name) && type.equals(BOOLEAN)) ||
                (name.equals(SUM) && type.equals(BIGINT));
    }

    private static Optional<ValueConversion> valueConversion(CatalogSchemaFunctionName name, Type type, Type stateType)
    {
        if (name.equals(COUNT) && stateType.equals(BIGINT)) {
            return Optional.of(SingleRowState::count);
        }
        if (name.equals(SUM) && stateType.equals(DOUBLE)) {
            if (type.equals(DOUBLE)) {
                return Optional.of(SingleRowState::doubleSum);
            }
            if (type.equals(REAL)) {
                return Optional.of(SingleRowState::realSum);
            }
        }
        if (name.equals(AVG) && stateType.equals(AVERAGE_STATE)) {
            if (type.equals(BIGINT)) {
                return Optional.of(SingleRowState::bigintAverage);
            }
            if (type.equals(DOUBLE)) {
                return Optional.of(SingleRowState::doubleAverage);
            }
        }
        if ((name.equals(SUM) || name.equals(AVG)) && type instanceof DecimalType decimal && stateType.equals(VARBINARY)) {
            return Optional.of(decimal.isShort() ? SingleRowState::shortDecimal : SingleRowState::longDecimal);
        }
        return Optional.empty();
    }

    private static Block convert(ValueConversion conversion, Block argument, int positionCount)
    {
        return switch (argument) {
            case RunLengthEncodedBlock runLength -> RunLengthEncodedBlock.create(conversion.convert(runLength.getValue(), null, 0, 1), positionCount);
            case DictionaryBlock dictionary -> conversion.convert(dictionary.getDictionary(), dictionary.getRawIds(), dictionary.getRawIdsOffset(), positionCount);
            case ValueBlock values -> conversion.convert(values, null, 0, positionCount);
        };
    }

    private static Block count(ValueBlock values, @Nullable int[] ids, int idsOffset, int positionCount)
    {
        return counts(rowValidity(values, ids, idsOffset, positionCount), positionCount);
    }

    private static Block doubleSum(ValueBlock values, @Nullable int[] ids, int idsOffset, int positionCount)
    {
        long[] validity = rowValidity(values, ids, idsOffset, positionCount);
        return new LongArrayBlock(positionCount, Optional.ofNullable(validity), doubleSums((LongArrayBlock) values, ids, idsOffset, validity, positionCount));
    }

    private static Block realSum(ValueBlock values, @Nullable int[] ids, int idsOffset, int positionCount)
    {
        IntArrayBlock reals = (IntArrayBlock) values;
        long[] validity = rowValidity(values, ids, idsOffset, positionCount);
        long[] sums = new long[positionCount];
        for (int i = 0; i < positionCount; i++) {
            if (validity == null || isSet(validity, 0, i)) {
                sums[i] = doubleToLongBits(0.0 + intBitsToFloat(reals.getInt(position(ids, idsOffset, i))));
            }
        }
        return new LongArrayBlock(positionCount, Optional.ofNullable(validity), sums);
    }

    private static Block bigintAverage(ValueBlock values, @Nullable int[] ids, int idsOffset, int positionCount)
    {
        LongArrayBlock bigints = (LongArrayBlock) values;
        long[] validity = rowValidity(values, ids, idsOffset, positionCount);
        long[] sums = new long[positionCount];
        for (int i = 0; i < positionCount; i++) {
            if (validity == null || isSet(validity, 0, i)) {
                sums[i] = doubleToLongBits((double) bigints.getLong(position(ids, idsOffset, i)));
            }
        }
        return averages(sums, validity, positionCount);
    }

    private static Block doubleAverage(ValueBlock values, @Nullable int[] ids, int idsOffset, int positionCount)
    {
        long[] validity = rowValidity(values, ids, idsOffset, positionCount);
        return averages(doubleSums((LongArrayBlock) values, ids, idsOffset, validity, positionCount), validity, positionCount);
    }

    private static long[] doubleSums(LongArrayBlock values, @Nullable int[] ids, int idsOffset, @Nullable long[] validity, int positionCount)
    {
        long[] sums = new long[positionCount];
        for (int i = 0; i < positionCount; i++) {
            if (validity == null || isSet(validity, 0, i)) {
                // A sum starts at 0.0, so the sum of a single -0.0 is 0.0
                sums[i] = doubleToLongBits(0.0 + longBitsToDouble(values.getLong(position(ids, idsOffset, i))));
            }
        }
        return sums;
    }

    /// A null row has the state of an empty group, which is a zero sum and a zero count and not a null
    private static Block averages(long[] sums, @Nullable long[] validity, int positionCount)
    {
        return RowBlock.fromFieldBlocks(positionCount, new Block[] {
                new LongArrayBlock(positionCount, Optional.empty(), sums),
                counts(validity, positionCount),
        });
    }

    private static Block counts(@Nullable long[] validity, int positionCount)
    {
        if (validity == null) {
            return RunLengthEncodedBlock.create(ONE, positionCount);
        }
        long[] counts = new long[positionCount];
        for (int i = 0; i < positionCount; i++) {
            counts[i] = isSet(validity, 0, i) ? 1 : 0;
        }
        return new LongArrayBlock(positionCount, Optional.empty(), counts);
    }

    private static Block shortDecimal(ValueBlock values, @Nullable int[] ids, int idsOffset, int positionCount)
    {
        LongArrayBlock decimals = (LongArrayBlock) values;
        long[] validity = rowValidity(values, ids, idsOffset, positionCount);
        Slice states = Slices.allocate(multiplyExact(positionCount, MAX_DECIMAL_STATE_BYTES));
        int[] offsets = new int[positionCount + 1];
        int offset = 0;
        for (int i = 0; i < positionCount; i++) {
            if (validity == null || isSet(validity, 0, i)) {
                long low = decimals.getLong(position(ids, idsOffset, i));
                offset = writeDecimalState(states, offset, low >> 63, low);
            }
            offsets[i + 1] = offset;
        }
        return new VariableWidthBlock(positionCount, states.slice(0, offset), offsets, Optional.ofNullable(validity));
    }

    private static Block longDecimal(ValueBlock values, @Nullable int[] ids, int idsOffset, int positionCount)
    {
        Int128ArrayBlock decimals = (Int128ArrayBlock) values;
        long[] validity = rowValidity(values, ids, idsOffset, positionCount);
        Slice states = Slices.allocate(multiplyExact(positionCount, MAX_DECIMAL_STATE_BYTES));
        int[] offsets = new int[positionCount + 1];
        int offset = 0;
        for (int i = 0; i < positionCount; i++) {
            if (validity == null || isSet(validity, 0, i)) {
                int position = position(ids, idsOffset, i);
                offset = writeDecimalState(states, offset, decimals.getInt128High(position), decimals.getInt128Low(position));
            }
            offsets[i + 1] = offset;
        }
        return new VariableWidthBlock(positionCount, states.slice(0, offset), offsets, Optional.ofNullable(validity));
    }

    /// Writes the state that LongDecimalWithOverflowStateSerializer writes without overflow, and
    /// LongDecimalWithOverflowAndLongStateSerializer without overflow and with a count of 1. Both
    /// leave out a high word of 0. There is always room for it, so it is written and then dropped.
    private static int writeDecimalState(Slice states, int offset, long high, long low)
    {
        states.setLong(offset, low);
        states.setLong(offset + Long.BYTES, high);
        return offset + (high == 0 ? Long.BYTES : 2 * Long.BYTES);
    }

    private static int position(@Nullable int[] ids, int idsOffset, int row)
    {
        return ids == null ? row : ids[idsOffset + row];
    }

    /// The validity of each row, or null when every row has a value
    @Nullable
    private static long[] rowValidity(ValueBlock values, @Nullable int[] ids, int idsOffset, int positionCount)
    {
        Optional<Bitmap> validity = values.getValidityBitmap();
        if (validity.isEmpty()) {
            return null;
        }
        long[] rawWords = validity.get().getRawWords();
        int rawBitOffset = validity.get().getRawBitOffset();
        long[] rows = new long[wordsForBits(positionCount)];
        if (ids == null) {
            copyBits(rawWords, rawBitOffset, rows, 0, positionCount);
        }
        else {
            copyBits(rawWords, rawBitOffset, ids, idsOffset, rows, 0, positionCount);
        }
        return hasUnsetBit(rows, 0, positionCount) ? rows : null;
    }
}
