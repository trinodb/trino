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
package io.trino.sql.gen;

import io.airlift.regulator.TrinoLikePattern;
import io.airlift.regulator.TrinoRegexp;
import io.airlift.slice.Slice;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.TrinoException;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.type.LikePattern;
import io.trino.type.RegulatorRegexp;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Optional;

import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.type.LikeFunctions.LIKE_FUNCTION_NAME;
import static io.trino.type.LikeLibrary.REGULATOR;
import static io.trino.util.Reflection.methodHandle;

public final class RegulatorExpressionCompiler
{
    private static final MethodHandle LIKE = methodHandle(TrinoLikePattern.class, "matches", Slice.class);
    private static final MethodHandle REGEXP_LIKE = methodHandle(TrinoRegexp.class, "contains", Slice.class);
    private static final MethodHandle REGEXP_COUNT = methodHandle(TrinoRegexp.class, "count", Slice.class);

    private RegulatorExpressionCompiler() {}

    public static Optional<MethodHandle> bindPattern(@Nullable ClassTemplateCache.Bindings bindings, ResolvedFunction function, List<Expression> arguments)
    {
        if (arguments.size() != 2 ||
                !(arguments.get(1) instanceof Constant constant) ||
                !(function.signature().getArgumentTypes().getFirst() instanceof VarcharType) ||
                !isBuiltinFunctionName(function.name())) {
            return Optional.empty();
        }

        String name = function.name().functionName();
        MethodHandle handle;
        if (constant.value() instanceof LikePattern pattern && pattern.getLibrary() == REGULATOR && name.equals(LIKE_FUNCTION_NAME)) {
            handle = LIKE.bindTo(pattern.regulatorMatcherWithGeneratedBytecode());
        }
        else if (constant.value() instanceof RegulatorRegexp pattern && (name.equals("regexp_like") || name.equals("regexp_count"))) {
            try {
                MethodHandle operation = name.equals("regexp_like") ? REGEXP_LIKE : REGEXP_COUNT;
                handle = operation.bindTo(pattern.compileIfNeeded(true));
            }
            catch (TrinoException _) {
                // A valid pattern can exceed the compilation budget. Only fail if the call is evaluated.
                if (bindings != null) {
                    bindings.markValueDependent();
                }
                return Optional.empty();
            }
        }
        else {
            return Optional.empty();
        }

        // A template would reuse this handle, including its bound pattern, for other literals.
        if (bindings != null) {
            bindings.markValueDependent();
        }
        return Optional.of(handle);
    }
}
