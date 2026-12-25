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
package io.trino.sql.gen.variant;

import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.log.Logger;
import io.trino.cache.NonEvictableLoadingCache;
import io.trino.spi.TrinoException;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.Throwables.getCausalChain;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.spi.StandardErrorCode.COMPILER_ERROR;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static java.util.Objects.requireNonNull;

/// The compiled forms of one expression over shredded variants, shared by all drivers.
///
/// The compiled form only depends on the types of the shredded columns that the paths read, so files with different schemas
/// mostly share it.
///
/// @param <T> the compiled form, which belongs to one driver
@ThreadSafe
public final class ShreddedVariantPlans<T>
{
    private static final Logger log = Logger.get(ShreddedVariantPlans.class);
    private static final int MAX_PLANS = 100;

    private final VariantPaths paths;
    private final NonEvictableLoadingCache<List<Optional<Type>>, Optional<Supplier<T>>> plans;

    /// @param compiler compiles the expression for the type of the column read by each path, or empty for a path that stays as written
    public ShreddedVariantPlans(VariantPaths paths, Function<List<Optional<Type>>, Supplier<T>> compiler)
    {
        this.paths = requireNonNull(paths, "paths is null");
        requireNonNull(compiler, "compiler is null");
        this.plans = buildNonEvictableCache(
                CacheBuilder.newBuilder().maximumSize(MAX_PLANS),
                CacheLoader.from(types -> compile(compiler, types)));
    }

    VariantPaths paths()
    {
        return paths;
    }

    /// Returns empty if the expression can not be compiled for these types.
    Optional<T> createPlan(List<Optional<Type>> types)
    {
        try {
            return plans.getUnchecked(types).map(Supplier::get);
        }
        catch (UncheckedExecutionException e) {
            throwIfInstanceOf(e.getCause(), TrinoException.class);
            throw e;
        }
    }

    private static <T> Optional<Supplier<T>> compile(Function<List<Optional<Type>>, Supplier<T>> compiler, List<Optional<Type>> types)
    {
        try {
            return Optional.of(compiler.apply(types));
        }
        catch (RuntimeException e) {
            // The rewritten expression can exceed a compiler limit when the original expression does not
            if (isCompilerFailure(e)) {
                log.debug(e, "Failed to compile expression for shredded columns %s", types);
                return Optional.empty();
            }
            throw e;
        }
    }

    private static boolean isCompilerFailure(RuntimeException exception)
    {
        List<Throwable> causes = getCausalChain(exception);
        return causes.stream().noneMatch(InterruptedException.class::isInstance) &&
                causes.stream().anyMatch(cause -> cause instanceof TrinoException trinoException &&
                        (trinoException.getErrorCode().equals(COMPILER_ERROR.toErrorCode()) || trinoException.getErrorCode().equals(QUERY_EXCEEDED_COMPILER_LIMIT.toErrorCode())));
    }
}
