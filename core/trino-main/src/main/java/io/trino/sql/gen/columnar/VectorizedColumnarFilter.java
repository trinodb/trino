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
package io.trino.sql.gen.columnar;

import io.airlift.slice.Slice;
import io.trino.operator.project.InputChannels;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison.LessThan;
import io.trino.sql.ir.IrExpressions.Comparison.NotEqual;
import io.trino.sql.ir.Reference;

import java.util.Optional;
import java.util.function.Supplier;

import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.gen.columnar.VarcharContainsColumnarFilter.createVarcharContainsFilter;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/**
 * Filters ranges of flat values with a vectorized loop, and position lists with the filter that is used without vectorization.
 */
abstract sealed class VectorizedColumnarFilter
        implements ColumnarFilter
        permits VarcharContainsColumnarFilter,
                VectorizedColumnarFilter.DoubleLessThan,
                VectorizedColumnarFilter.IntegerLessThan,
                VectorizedColumnarFilter.IntegerNotEqual,
                VectorizedColumnarFilter.VarcharNotEmpty
{
    private final ColumnarFilter fallbackFilter;

    VectorizedColumnarFilter(ColumnarFilter fallbackFilter)
    {
        this.fallbackFilter = requireNonNull(fallbackFilter, "fallbackFilter is null");
    }

    // Other filters are left out until a benchmark shows a gain
    static Optional<Supplier<ColumnarFilter>> createVectorizedFilter(Expression filter, Supplier<ColumnarFilter> fallbackFilter)
    {
        // The search compares whole vectors without compressing them, but needs the same wide registers
        Optional<Supplier<ColumnarFilter>> containsFilter = createVarcharContainsFilter(filter, fallbackFilter);
        if (containsFilter.isPresent()) {
            return containsFilter;
        }
        return switch (matchComparison(filter)) {
            case LessThan(Reference column, Constant(Type _, Long value)) when isIntegerOrDate(column.type()) -> Optional.of(() -> new IntegerLessThan(toIntExact(value), fallbackFilter.get()));
            case NotEqual(Reference column, Constant(Type _, Long value)) when isIntegerOrDate(column.type()) -> Optional.of(() -> new IntegerNotEqual(toIntExact(value), fallbackFilter.get()));
            case LessThan(Reference column, Constant(Type _, Double value)) when column.type().equals(DOUBLE) -> Optional.of(() -> new DoubleLessThan(value, fallbackFilter.get()));
            case NotEqual(Reference column, Constant(VarcharType _, Slice value)) when value.length() == 0 && column.type() instanceof VarcharType -> Optional.of(() -> new VarcharNotEmpty(fallbackFilter.get()));
            case null, default -> Optional.empty();
        };
    }

    private static boolean isIntegerOrDate(Type type)
    {
        return type.equals(INTEGER) || type.equals(DATE);
    }

    final ColumnarFilter fallbackFilter()
    {
        return fallbackFilter;
    }

    @Override
    public final InputChannels getInputChannels()
    {
        return fallbackFilter.getInputChannels();
    }

    @Override
    public final int filterPositionsList(ConnectorSession session, int[] outputPositions, int[] activePositions, int offset, int size, SourcePage page)
    {
        return fallbackFilter.filterPositionsList(session, outputPositions, activePositions, offset, size, page);
    }

    private static final class IntegerLessThan
            extends VectorizedColumnarFilter
    {
        private final int constant;

        private IntegerLessThan(int constant, ColumnarFilter fallbackFilter)
        {
            super(fallbackFilter);
            this.constant = constant;
        }

        @Override
        public int filterPositionsRange(ConnectorSession session, int[] outputPositions, int offset, int size, SourcePage page)
        {
            IntArrayBlock block = (IntArrayBlock) page.getBlock(0);
            long[] validity = block.getRawValueIsValid();
            if (validity == null) {
                return VectorizedComparisons.filterLessThan(outputPositions, offset, size, block.getRawValues(), block.getRawValuesOffset(), constant);
            }
            return VectorizedComparisons.filterLessThanNullable(outputPositions, offset, size, block.getRawValues(), validity, block.getRawValuesOffset(), constant);
        }
    }

    private static final class IntegerNotEqual
            extends VectorizedColumnarFilter
    {
        private final int constant;

        private IntegerNotEqual(int constant, ColumnarFilter fallbackFilter)
        {
            super(fallbackFilter);
            this.constant = constant;
        }

        @Override
        public int filterPositionsRange(ConnectorSession session, int[] outputPositions, int offset, int size, SourcePage page)
        {
            IntArrayBlock block = (IntArrayBlock) page.getBlock(0);
            long[] validity = block.getRawValueIsValid();
            if (validity == null) {
                return VectorizedComparisons.filterNotEqual(outputPositions, offset, size, block.getRawValues(), block.getRawValuesOffset(), constant);
            }
            return VectorizedComparisons.filterNotEqualNullable(outputPositions, offset, size, block.getRawValues(), validity, block.getRawValuesOffset(), constant);
        }
    }

    private static final class DoubleLessThan
            extends VectorizedColumnarFilter
    {
        private final double constant;

        private DoubleLessThan(double constant, ColumnarFilter fallbackFilter)
        {
            super(fallbackFilter);
            this.constant = constant;
        }

        @Override
        public int filterPositionsRange(ConnectorSession session, int[] outputPositions, int offset, int size, SourcePage page)
        {
            LongArrayBlock block = (LongArrayBlock) page.getBlock(0);
            long[] validity = block.getRawValueIsValid();
            if (validity == null) {
                return VectorizedComparisons.filterDoubleLessThan(outputPositions, offset, size, block.getRawValues(), block.getRawValuesOffset(), constant);
            }
            return VectorizedComparisons.filterDoubleLessThanNullable(outputPositions, offset, size, block.getRawValues(), validity, block.getRawValuesOffset(), constant);
        }
    }

    private static final class VarcharNotEmpty
            extends VectorizedColumnarFilter
    {
        private VarcharNotEmpty(ColumnarFilter fallbackFilter)
        {
            super(fallbackFilter);
        }

        @Override
        public int filterPositionsRange(ConnectorSession session, int[] outputPositions, int offset, int size, SourcePage page)
        {
            VariableWidthBlock block = (VariableWidthBlock) page.getBlock(0);
            long[] validity = block.getRawValueIsValid();
            if (validity == null) {
                return VectorizedComparisons.filterNotEmpty(outputPositions, offset, size, block.getRawOffsets(), block.getRawArrayBase());
            }
            return VectorizedComparisons.filterNotEmptyNullable(outputPositions, offset, size, block.getRawOffsets(), validity, block.getRawArrayBase());
        }
    }
}
