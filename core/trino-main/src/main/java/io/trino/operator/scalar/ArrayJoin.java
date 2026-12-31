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
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CastDependency;
import io.trino.spi.function.ColumnarScalarFunction;
import io.trino.spi.function.ColumnarScalarSpecializer;
import io.trino.spi.function.Convention;
import io.trino.spi.function.Description;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.VarcharType;

import java.lang.invoke.MethodHandle;
import java.util.Optional;

import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.util.Failures.checkCondition;

public final class ArrayJoin
{
    private static final String NAME = "array_join";
    private static final String DESCRIPTION = "Concatenates the elements of the given array using a delimiter and an optional string to replace nulls";

    // See jdk.internal.util.ArraysSupport#SOFT_MAX_ARRAY_LENGTH for an explanation
    static final int MAX_RESULT_SIZE = Integer.MAX_VALUE - 8;

    private ArrayJoin() {}

    @ColumnarScalarSpecializer
    @ScalarFunction(NAME)
    public static Optional<ColumnarScalarFunction> specializeColumnar(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        ArrayType arrayType = (ArrayType) boundSignature.getArgumentType(0);
        if (!(arrayType.getElementType() instanceof VarcharType)) {
            return Optional.empty();
        }
        if (boundSignature.getArity() == 2) {
            return Optional.of((_, arguments, selectedPositions) ->
                    ConcatWsBlockProjection.joinVarcharArray(selectedPositions, arguments.getBlock(0), arguments.getBlock(1), null));
        }
        return Optional.of((_, arguments, selectedPositions) ->
                ConcatWsBlockProjection.joinVarcharArray(selectedPositions, arguments.getBlock(0), arguments.getBlock(1), arguments.getBlock(2)));
    }

    @ScalarFunction(NAME)
    @Description(DESCRIPTION)
    @TypeParameter("E")
    @SqlNullable
    @SqlType("varchar")
    public static Slice arrayJoin(
            @CastDependency(fromType = "E", toType = "varchar", convention = @Convention(arguments = BLOCK_POSITION_NOT_NULL, result = NULLABLE_RETURN, session = true)) MethodHandle castFunction,
            ConnectorSession session,
            @SqlType("array(E)") Block array,
            @SqlType("varchar") Slice delimiter)
    {
        return arrayJoin(castFunction, session, array, delimiter, null);
    }

    @ScalarFunction(NAME)
    @Description(DESCRIPTION)
    @TypeParameter("E")
    @SqlNullable
    @SqlType("varchar")
    public static Slice arrayJoin(
            @CastDependency(fromType = "E", toType = "varchar", convention = @Convention(arguments = BLOCK_POSITION_NOT_NULL, result = NULLABLE_RETURN, session = true)) MethodHandle castFunction,
            ConnectorSession session,
            @SqlType("array(E)") Block array,
            @SqlType("varchar") Slice delimiter,
            @SqlType("varchar") Slice nullReplacement)
    {
        int numElements = array.getPositionCount();

        Slice[] slices = new Slice[numElements * 2];
        int sliceIndex = 0;
        for (int arrayIndex = 0; arrayIndex < numElements; arrayIndex++) {
            Slice value = null;
            if (!array.isNull(arrayIndex)) {
                try {
                    value = (Slice) castFunction.invokeExact(session, array, arrayIndex);
                }
                catch (Throwable throwable) {
                    throw new TrinoException(GENERIC_INTERNAL_ERROR, "Error casting array element to VARCHAR", throwable);
                }
            }

            if (value == null) {
                if (nullReplacement == null) {
                    continue;
                }
                value = nullReplacement;
            }

            if (sliceIndex > 0) {
                slices[sliceIndex++] = delimiter;
            }
            slices[sliceIndex++] = value;
        }

        long totalSize = 0;
        for (Slice slice : slices) {
            if (slice == null) {
                break;
            }
            totalSize += slice.length();
        }

        checkCondition(totalSize <= MAX_RESULT_SIZE, INVALID_FUNCTION_ARGUMENT, "Concatenated string is too large");

        Slice result = Slices.allocate((int) totalSize);
        int offset = 0;
        for (Slice slice : slices) {
            if (slice == null) {
                break;
            }
            result.setBytes(offset, slice);
            offset += slice.length();
        }
        return result;
    }
}
