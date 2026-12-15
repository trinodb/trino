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
package io.trino.operator.scalar;

import io.airlift.slice.Slice;
import io.trino.FullConnectorSession;
import io.trino.Session;
import io.trino.SystemSessionProperties;
import io.trino.operator.scalar.preimage.CharToVarcharPreimage;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.ColumnarScalar;
import io.trino.spi.function.FunctionPreimage;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.SqlType;
import io.trino.type.CharVarcharCoercion;

import java.util.Arrays;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.trino.operator.scalar.BlockProjectionUtil.MAX_INITIAL_RESULT_SIZE;
import static io.trino.operator.scalar.BlockProjectionUtil.buildVariableWidthBlock;
import static io.trino.operator.scalar.BlockProjectionUtil.ensureCapacity;
import static io.trino.operator.scalar.TruncateBlockProjection.Mode.TRUNCATE;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.type.Chars.padSpaces;
import static io.trino.spi.type.Varchars.byteCount;
import static io.trino.spi.type.Varchars.truncateToLength;
import static java.lang.Math.addExact;
import static java.lang.Math.toIntExact;

/// `CHAR` to `VARCHAR` cast whose behavior follows the session's char/varchar coercion
/// direction ([SystemSessionProperties#getCharVarcharCoercion(Session)].
public final class CharToVarcharCast
{
    private CharToVarcharCast() {}

    @FunctionPreimage(CharToVarcharPreimage.class)
    @ScalarOperator(value = OperatorType.CAST, neverFails = true)
    @SqlType("varchar(y)")
    @LiteralParameters({"x", "y"})
    public static Slice charToVarcharCast(ConnectorSession session, @LiteralParameter("x") int x, @LiteralParameter("y") int y, @SqlType("char(x)") Slice slice)
    {
        if (((FullConnectorSession) session).getCharVarcharCoercion() == CharVarcharCoercion.LEGACY) {
            // Legacy: re-pad to the declared CHAR length, truncating to the target VARCHAR length when it is shorter.
            if (x <= y) {
                return padSpaces(slice, x);
            }
            return padSpaces(truncateToLength(slice, y), y);
        }
        // CHAR values are stored without trailing spaces; yield the unpadded value, truncated to the target length.
        return truncateToLength(slice, y);
    }

    @ColumnarScalar
    @ScalarOperator(value = OperatorType.CAST, neverFails = true)
    @SqlType("varchar(y)")
    @LiteralParameters({"x", "y"})
    public static Block charToVarcharCastColumnar(
            @LiteralParameter("x") int x,
            @LiteralParameter("y") int y,
            ConnectorSession session,
            SelectedPositions selectedPositions,
            @SqlType("char(x)") Block column)
    {
        if (((FullConnectorSession) session).getCharVarcharCoercion() != CharVarcharCoercion.LEGACY) {
            return TruncateBlockProjection.project(selectedPositions, column, y, TRUNCATE);
        }

        // Legacy: CHAR is stored without trailing spaces, so re-pad with ASCII spaces to min(x, y) code points
        int targetLength = Math.min(x, y);
        VariableWidthBlock values = (VariableWidthBlock) column.getUnderlyingValueBlock();
        int[] offsets = values.getRawOffsets();
        int arrayBase = values.getRawArrayBase();
        long[] valueIsValid = values.getRawValueIsValid();
        Slice slice = values.getRawSlice();
        byte[] bytes = slice.byteArray();
        int bytesOffset = slice.byteArrayOffset();

        int positionCount = selectedPositions.size();
        int[] resultOffsets = new int[positionCount + 1];
        long[] resultIsValid = valueIsValid == null ? null : allocateWords(positionCount, false);
        long initialCapacity = Math.min((long) positionCount * targetLength, MAX_INITIAL_RESULT_SIZE);
        byte[] result = new byte[toIntExact(initialCapacity)];
        int resultSize = 0;

        for (int index = 0; index < positionCount; index++) {
            int valuePosition = arrayBase + column.getUnderlyingValuePosition(selectedPositions.position(index));
            if (valueIsValid != null) {
                if (!isSet(valueIsValid, 0, valuePosition)) {
                    resultOffsets[index + 1] = resultOffsets[index];
                    continue;
                }
                set(resultIsValid, 0, index);
            }

            int valueStart = offsets[valuePosition];
            int valueLength = offsets[valuePosition + 1] - valueStart;
            int prefixLength = x <= y ? valueLength : byteCount(slice, valueStart, valueLength, y);
            int codePointCount = countCodePoints(slice, valueStart, prefixLength);
            checkArgument(codePointCount <= targetLength, "pad length is smaller than slice length");
            int paddingLength = targetLength - codePointCount;
            int nextSize = addExact(resultSize, addExact(prefixLength, paddingLength));
            result = ensureCapacity(result, nextSize);
            System.arraycopy(bytes, bytesOffset + valueStart, result, resultSize, prefixLength);
            if (paddingLength > 0) {
                Arrays.fill(result, resultSize + prefixLength, nextSize, (byte) ' ');
            }
            resultSize = nextSize;
            resultOffsets[index + 1] = resultSize;
        }

        return buildVariableWidthBlock(result, resultSize, resultOffsets, resultIsValid, positionCount);
    }
}
