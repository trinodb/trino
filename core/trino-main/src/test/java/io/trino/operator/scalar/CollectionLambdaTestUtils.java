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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.metadata.InternalFunctionDependencies;
import io.trino.metadata.SqlScalarFunction;
import io.trino.operator.scalar.ChoicesSpecializedSqlScalarFunction.ScalarImplementationChoice;
import io.trino.spi.block.SqlMap;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;

import java.util.List;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.block.MapHashTables.HashBuildMode.DUPLICATE_NOT_CHECKED;
import static io.trino.spi.block.MapHashTables.HashBuildMode.STRICT_NOT_DISTINCT_FROM;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.type.UnknownType.UNKNOWN;

final class CollectionLambdaTestUtils
{
    private static final FunctionDependencies NO_DEPENDENCIES = new InternalFunctionDependencies(
            (_, _) -> {
                throw new UnsupportedOperationException();
            },
            ImmutableMap.of(),
            ImmutableSet.of());

    private CollectionLambdaTestUtils() {}

    static ScalarImplementationChoice specializeOnlyChoice(
            SqlScalarFunction function,
            String functionName,
            Type returnType,
            List<Type> argumentTypes)
    {
        ChoicesSpecializedSqlScalarFunction specialized = (ChoicesSpecializedSqlScalarFunction) function.specialize(
                new BoundSignature(builtinFunctionName(functionName), returnType, argumentTypes),
                NO_DEPENDENCIES);
        return getOnlyElement(specialized.getChoices());
    }

    static SqlMap emptyUnknownKeyMap(MapType unknownKeyMapType)
    {
        return new SqlMap(
                unknownKeyMapType,
                DUPLICATE_NOT_CHECKED,
                UNKNOWN.createBlockBuilder(null, 0).build(),
                BIGINT.createBlockBuilder(null, 0).build());
    }

    static SqlMap bigintMap(MapType bigintMapType, int size)
    {
        return new SqlMap(
                bigintMapType,
                STRICT_NOT_DISTINCT_FROM,
                createLongSequenceBlock(0, size),
                createLongSequenceBlock(100, 100 + size));
    }
}
