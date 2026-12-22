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
package io.trino.spi.function;

import io.trino.spi.function.PreimageResult.Exactness;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/// Operations a provider can use to calculate and validate constant boundaries with the
/// same function, type, and session semantics as ordinary query evaluation.
public interface PreimageFunctionDependencies
{
    /// Evaluates the original function with the supplied non-null constant SQL arguments, using
    /// the session from the preimage request. Arguments and the result use native Java values.
    /// Functions with a nullable return may return null.
    @Nullable
    Object invoke(List<Object> arguments);

    /// Returns the session's cast function from `source` to `target` for converting non-null
    /// constant boundary values, or an empty optional if no such cast exists. Existence of a cast
    /// does not imply that it is an implicit coercion. The returned function may return null for
    /// casts with a nullable return. Use [#coercionPreimage] when delegating preimage computation
    /// or inspecting cast metadata.
    Optional<Function<Object, Object>> coercion(Type source, Type target);

    /// Returns metadata and preimage operations for the session's cast from `source` to `target`,
    /// or an empty optional if no such cast exists.
    Optional<CoercionPreimage> coercionPreimage(Type source, Type target);

    /// Native ordering of non-null function results, with unordered values sorted last.
    /// The engine resolves it once per result type and reuses it across bound calls.
    Comparator<Object> resultComparator();

    /// Returns whether the types allow an implicit coercion from `source` to `target`.
    boolean canCoerce(Type source, Type target);

    /// Metadata and preimage operations for a resolved session cast.
    interface CoercionPreimage
    {
        /// Returns the exact set of non-null input values on which the cast is defined, as in
        /// [DomainPreimage#definedInputs], or an empty optional if that set is unknown or cannot
        /// be represented as a [ValueSet]. When the cast never fails on any non-null input, this
        /// is [ValueSet#all] for the source type.
        Optional<ValueSet> definedInputs();

        /// Computes the preimage of `resultDomain` on inputs where the cast succeeds at
        /// `requiredExactness`, or returns an empty optional if the cast has no provider or
        /// declines the request. When [#definedInputs] is known, non-null values in the returned
        /// domain are limited to those inputs. Exact requests decline when [#definedInputs] is
        /// unknown; conservative requests may still succeed.
        Optional<PreimageResult> preimage(Domain resultDomain, Exactness requiredExactness);

        /// Maps a comparison constant through the cast as in [DomainPreimage#comparisonConstant]
        /// when the cast never fails, or returns an empty optional if unsupported or declined.
        Optional<NullableValue> comparisonConstant(NullableValue constant);
    }
}
