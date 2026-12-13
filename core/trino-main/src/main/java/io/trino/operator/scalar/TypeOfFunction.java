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
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.ColumnarScalarFunction;
import io.trino.spi.function.ColumnarScalarSpecializer;
import io.trino.spi.function.Description;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;

import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;

@Description("Textual representation of expression type")
@ScalarFunction(value = "typeof", neverFails = true)
public final class TypeOfFunction
{
    private TypeOfFunction() {}

    @ColumnarScalarSpecializer
    public static Optional<ColumnarScalarFunction> specializeColumnar(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        Type type = boundSignature.getArgumentType(0);
        ValueBlock singleValue = writeNativeValue(VARCHAR, utf8Slice(type.getDisplayName())).getUnderlyingValueBlock();
        return Optional.of((_, _, selectedPositions) -> RunLengthEncodedBlock.create(singleValue, selectedPositions.size()));
    }

    @TypeParameter("T")
    @SqlType(StandardTypes.VARCHAR)
    public static Slice typeof(
            @TypeParameter("T") Type type,
            @SqlNullable @SqlType("T") Object value)
    {
        return utf8Slice(type.getDisplayName());
    }
}
