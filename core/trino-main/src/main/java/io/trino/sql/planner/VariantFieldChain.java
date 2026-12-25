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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.function.OperatorType.SUBSCRIPT;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.util.Objects.requireNonNull;

/// A chain of subscripts with constant names over a variant column, such as `v['a']['b']`.
///
/// @param fieldNames the names in the order of the objects, starting at the root. Empty for the column itself.
public record VariantFieldChain(Symbol column, List<Slice> fieldNames)
{
    private static final CatalogSchemaFunctionName SUBSCRIPT_NAME = builtinFunctionName(SUBSCRIPT);

    public VariantFieldChain
    {
        requireNonNull(column, "column is null");
        fieldNames = ImmutableList.copyOf(fieldNames);
    }

    /// Matches a variant column, or a chain of subscripts with constant names over one.
    public static Optional<VariantFieldChain> matchVariantFieldChain(Expression expression)
    {
        List<Slice> fieldNames = new ArrayList<>();
        while (expression instanceof Call call && isFieldSubscript(call)) {
            fieldNames.add((Slice) ((Constant) call.arguments().get(1)).value());
            expression = call.arguments().getFirst();
        }
        if (!(expression instanceof Reference reference) || !reference.type().equals(VARIANT)) {
            return Optional.empty();
        }
        return Optional.of(new VariantFieldChain(Symbol.from(reference), fieldNames.reversed()));
    }

    /// Returns whether the call is a subscript of a variant with a constant name.
    public static boolean isFieldSubscript(Call call)
    {
        return call.function().name().equals(SUBSCRIPT_NAME) &&
                call.arguments().getFirst().type().equals(VARIANT) &&
                call.arguments().get(1) instanceof Constant constant &&
                constant.type() instanceof VarcharType &&
                constant.value() != null;
    }
}
