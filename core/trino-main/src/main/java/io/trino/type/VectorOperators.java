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
package io.trino.type;

import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.CastDependency;
import io.trino.spi.function.Convention;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.Type;
import io.trino.spi.type.VectorType;

import java.lang.invoke.MethodHandle;
import java.util.List;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.BLOCK_BUILDER;
import static io.trino.spi.function.OperatorType.CAST;
import static java.lang.String.format;

public final class VectorOperators
{
    private VectorOperators() {}

    @ScalarOperator(CAST)
    @TypeParameter("T")
    @LiteralParameters({"x", "n"})
    @SqlType("vector(n, T)")
    public static Slice castFromVarchar(
            @TypeParameter("vector(n, T)") Type vectorType,
            @CastDependency(fromType = "varchar", toType = "T", convention = @Convention(arguments = NEVER_NULL, result = BLOCK_BUILDER, session = true)) MethodHandle cast,
            ConnectorSession session,
            @SqlType("varchar(x)") Slice value)
            throws Throwable
    {
        VectorType type = (VectorType) vectorType;
        String text = value.toStringUtf8().strip();
        if (text.length() < 2 || text.charAt(0) != '[' || text.charAt(text.length() - 1) != ']') {
            throw new TrinoException(INVALID_CAST_ARGUMENT, format("Cannot cast '%s' to %s", value.toStringUtf8(), type));
        }
        String content = text.substring(1, text.length() - 1).strip();
        List<String> elements = content.isEmpty() ? List.of() : List.of(content.split(",", -1));
        checkDimension(type, elements.size());
        BlockBuilder coordinates = type.getCoordinateType().createBlockBuilder(null, elements.size());
        for (String element : elements) {
            cast.invokeExact(session, utf8Slice(element.strip()), coordinates);
        }
        return type.pack(coordinates.build());
    }

    private static void checkDimension(VectorType type, int count)
    {
        if (count != type.getDimension()) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, format("Expected %s coordinates for %s, got %s", type.getDimension(), type, count));
        }
    }
}
