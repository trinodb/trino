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
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Reference;

import static io.trino.sql.ir.IrExpressions.matchComparison;
import static java.util.Objects.requireNonNull;

/**
 * Selects the varchar values that are empty by comparing their start and end offsets, without reading any bytes.
 */
public class EmptyVarcharColumnarFilter
        implements ColumnarFilter
{
    private final InputChannels inputChannels;
    // 1 selects the empty values and 0 selects the others
    private final int selectEmpty;

    public EmptyVarcharColumnarFilter(InputChannels inputChannels)
    {
        this(inputChannels, false);
    }

    private EmptyVarcharColumnarFilter(InputChannels inputChannels, boolean negated)
    {
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.selectEmpty = negated ? 0 : 1;
    }

    static boolean isEmptyVarcharComparison(Call call)
    {
        return matchComparison(call) instanceof Comparison.Equal(Expression left, Expression right)
                && ((isVarcharReference(left) && isEmptyVarchar(right)) || (isEmptyVarchar(left) && isVarcharReference(right)));
    }

    private static boolean isVarcharReference(Expression expression)
    {
        return expression instanceof Reference reference && reference.type() instanceof VarcharType;
    }

    private static boolean isEmptyVarchar(Expression expression)
    {
        return expression instanceof Constant constant
                && constant.type() instanceof VarcharType
                && constant.value() instanceof Slice value
                && value.length() == 0;
    }

    @Override
    public InputChannels getInputChannels()
    {
        return inputChannels;
    }

    @Override
    public int filterPositionsRange(ConnectorSession session, int[] outputPositions, int offset, int size, SourcePage page)
    {
        VariableWidthBlock block = (VariableWidthBlock) page.getBlock(0);
        int[] offsets = block.getRawOffsets();
        long[] validity = block.getRawValueIsValid();
        int rawOffset = block.getRawArrayBase();
        if (validity == null) {
            return filterRange(outputPositions, offset, size, offsets, rawOffset, selectEmpty);
        }
        return filterNullableRange(outputPositions, offset, size, offsets, validity, rawOffset, selectEmpty);
    }

    @Override
    public int filterPositionsList(ConnectorSession session, int[] outputPositions, int[] activePositions, int offset, int size, SourcePage page)
    {
        VariableWidthBlock block = (VariableWidthBlock) page.getBlock(0);
        int[] offsets = block.getRawOffsets();
        long[] validity = block.getRawValueIsValid();
        int rawOffset = block.getRawArrayBase();
        if (validity == null) {
            return filterList(outputPositions, activePositions, offset, size, offsets, rawOffset, selectEmpty);
        }
        return filterNullableList(outputPositions, activePositions, offset, size, offsets, validity, rawOffset, selectEmpty);
    }

    // Each loop has its own method, so that the JIT compiles it independently of the others

    private static int filterRange(int[] outputPositions, int offset, int size, int[] offsets, int rawOffset, int selectEmpty)
    {
        int outputCount = 0;
        for (int position = offset; position < offset + size; position++) {
            outputPositions[outputCount] = position;
            outputCount += selected(offsets, rawOffset + position, selectEmpty);
        }
        return outputCount;
    }

    private static int filterNullableRange(int[] outputPositions, int offset, int size, int[] offsets, long[] validity, int rawOffset, int selectEmpty)
    {
        int outputCount = 0;
        for (int position = offset; position < offset + size; position++) {
            outputPositions[outputCount] = position;
            outputCount += selected(offsets, rawOffset + position, selectEmpty) & valid(validity, rawOffset + position);
        }
        return outputCount;
    }

    private static int filterList(int[] outputPositions, int[] activePositions, int offset, int size, int[] offsets, int rawOffset, int selectEmpty)
    {
        int outputCount = 0;
        for (int index = offset; index < offset + size; index++) {
            int position = activePositions[index];
            outputPositions[outputCount] = position;
            outputCount += selected(offsets, rawOffset + position, selectEmpty);
        }
        return outputCount;
    }

    private static int filterNullableList(int[] outputPositions, int[] activePositions, int offset, int size, int[] offsets, long[] validity, int rawOffset, int selectEmpty)
    {
        int outputCount = 0;
        for (int index = offset; index < offset + size; index++) {
            int position = activePositions[index];
            outputPositions[outputCount] = position;
            outputCount += selected(offsets, rawOffset + position, selectEmpty) & valid(validity, rawOffset + position);
        }
        return outputCount;
    }

    // All queries share these loops, so the result is computed without a branch that the JIT could compile for
    // the selectivity of one query. The start offset is never larger than the end offset, so the sign bit of the
    // difference is 1 when the value is not empty.
    private static int selected(int[] offsets, int rawPosition, int selectEmpty)
    {
        int notEmpty = (offsets[rawPosition] - offsets[rawPosition + 1]) >>> 31;
        return notEmpty ^ selectEmpty;
    }

    private static int valid(long[] validity, int rawPosition)
    {
        return (int) (validity[rawPosition >>> 6] >>> rawPosition) & 1;
    }

    /**
     * Selects the varchar values that are not empty.
     */
    public static final class Negated
            extends EmptyVarcharColumnarFilter
    {
        public Negated(InputChannels inputChannels)
        {
            super(inputChannels, true);
        }
    }
}
