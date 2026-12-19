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
package io.trino.operator.scalar.preimage;

import io.trino.spi.function.DomainPreimage;
import io.trino.spi.function.DomainPreimage.Context;
import io.trino.spi.function.PreimageFunctionDependencies.CoercionPreimage;
import io.trino.spi.function.PreimageResult;
import io.trino.spi.function.PreimageResult.Exactness;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;

import java.util.Optional;

import static io.trino.spi.function.PreimageResult.Exactness.CONSERVATIVE;
import static io.trino.spi.function.PreimageResult.Exactness.EXACT;

/// Projects `$try_cast(x AS T)` back to `x`.
///
/// `Domain.none` and `Domain.all` always map directly as exact. Otherwise, when the underlying
/// `CAST(x AS T)` never fails ([CoercionPreimage#definedInputs] is all values), `$try_cast` has
/// identical semantics and delegates directly. When the underlying cast can fail, failing non-null
/// inputs map to `NULL`:
/// - If the underlying cast reports its [CoercionPreimage#definedInputs], non-null matches come
///   from the cast's preimage on defined inputs and the complement of `definedInputs` is added
///   whenever `resultDomain.isNullAllowed()` is true.
/// - Otherwise, for non-null result domains, conservative preimages still delegate safely because
///   failing inputs produce `NULL` and cannot match a non-null result domain.
public final class TryCastPreimage
        implements DomainPreimage
{
    @Override
    public Optional<PreimageResult> preimage(Context context, Domain resultDomain)
    {
        if (!isUnaryCastInput(context)) {
            return Optional.empty();
        }
        Type source = context.signature().getArgumentTypes().getFirst();
        Type target = resultDomain.getType();
        if (source.equals(target)) {
            return Optional.of(new PreimageResult(resultDomain, EXACT));
        }
        if (resultDomain.isNone()) {
            return Optional.of(new PreimageResult(Domain.none(source), EXACT));
        }
        if (resultDomain.isAll()) {
            return Optional.of(new PreimageResult(Domain.all(source), EXACT));
        }

        Optional<CoercionPreimage> optionalCoercion = context.functions().coercionPreimage(source, target);
        if (optionalCoercion.isEmpty()) {
            return Optional.empty();
        }
        CoercionPreimage coercion = optionalCoercion.get();
        Optional<ValueSet> definedInputs = coercion.definedInputs();
        if (definedInputs.map(ValueSet::isAll).orElse(false)) {
            return coercion.preimage(resultDomain, context.requiredExactness());
        }
        return projectFallibleCast(context, source, coercion, definedInputs, resultDomain);
    }

    @Override
    public Optional<ValueSet> definedInputs(Context context)
    {
        if (!isUnaryCastInput(context)) {
            return Optional.empty();
        }
        return CastPreimages.allInputs(context);
    }

    @Override
    public Optional<NullableValue> comparisonConstant(Context context, NullableValue constant)
    {
        if (!isUnaryCastInput(context)) {
            return Optional.empty();
        }
        Type source = context.signature().getArgumentTypes().getFirst();
        Type target = constant.getType();
        if (source.equals(target)) {
            return Optional.of(constant);
        }
        return context.functions().coercionPreimage(source, target)
                .filter(coercion -> coercion.definedInputs().map(ValueSet::isAll).orElse(false))
                .flatMap(coercion -> coercion.comparisonConstant(constant));
    }

    @Override
    public boolean isComparisonIdentity(Context context)
    {
        if (!isUnaryCastInput(context)) {
            return false;
        }
        return context.signature().getArgumentTypes().getFirst().equals(context.signature().getReturnType());
    }

    private static Optional<PreimageResult> projectFallibleCast(Context context, Type source, CoercionPreimage coercion, Optional<ValueSet> definedInputs, Domain resultDomain)
    {
        if (definedInputs.isPresent()) {
            return projectWithDefinedInputs(context, coercion, definedInputs.get(), resultDomain);
        }
        if (!resultDomain.isNullAllowed()) {
            return projectConservativeNonNull(context, source, coercion, resultDomain);
        }
        return Optional.empty();
    }

    private static Optional<PreimageResult> projectWithDefinedInputs(Context context, CoercionPreimage coercion, ValueSet definedInputs, Domain resultDomain)
    {
        Optional<PreimageResult> castResult = coercion.preimage(resultDomain, context.requiredExactness());
        if (castResult.isEmpty()) {
            return Optional.empty();
        }
        ValueSet matched = castResult.get().inputDomain().getValues();
        if (resultDomain.isNullAllowed()) {
            matched = matched.union(definedInputs.complement());
        }
        Exactness exactness = castResult.get().exactness();
        if (matched.isNone() && !resultDomain.isNullAllowed()) {
            exactness = EXACT;
        }
        return Optional.of(new PreimageResult(Domain.create(matched, resultDomain.isNullAllowed()), exactness));
    }

    private static Optional<PreimageResult> projectConservativeNonNull(Context context, Type source, CoercionPreimage coercion, Domain resultDomain)
    {
        Optional<PreimageResult> castResult = coercion.preimage(resultDomain, CONSERVATIVE);
        if (castResult.isEmpty()) {
            return Optional.empty();
        }
        ValueSet inputValues = castResult.get().inputDomain().getValues();
        // Both failing inputs and NULL inputs produce NULL under $try_cast, so an empty
        // superset of succeeding matches proves no input can match a non-null resultDomain.
        if (inputValues.isNone()) {
            return Optional.of(new PreimageResult(Domain.none(source), EXACT));
        }
        if (context.requiredExactness() == CONSERVATIVE) {
            return Optional.of(new PreimageResult(Domain.create(inputValues, false), CONSERVATIVE));
        }
        return Optional.empty();
    }

    private static boolean isUnaryCastInput(Context context)
    {
        return context.signature().getArgumentTypes().size() == 1;
    }
}
