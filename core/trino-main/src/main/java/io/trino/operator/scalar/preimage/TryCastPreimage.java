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
/// When the underlying `CAST(x AS T)` never fails, `$try_cast` has identical semantics and
/// delegates directly. When the underlying cast can fail, failing non-null inputs map to `NULL`:
/// - If the underlying cast reports its [CoercionPreimage#succeedingInputs], non-null matches are
///   intersected with that set and its complement is added whenever `resultDomain.isNullAllowed()`
///   is true.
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

        Optional<CoercionPreimage> optionalCoercion = context.functions().coercionPreimage(source, target);
        if (optionalCoercion.isEmpty()) {
            return Optional.empty();
        }
        CoercionPreimage coercion = optionalCoercion.get();
        if (coercion.neverFails()) {
            return coercion.preimage(resultDomain, context.requiredExactness());
        }
        return projectFallibleCast(context, source, coercion, resultDomain);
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
                .filter(CoercionPreimage::neverFails)
                .flatMap(coercion -> coercion.comparisonConstant(constant));
    }

    @Override
    public boolean isComparisonIdentity(Context context)
    {
        if (!isUnaryCastInput(context)) {
            return false;
        }
        Type source = context.signature().getArgumentTypes().getFirst();
        Type target = context.signature().getReturnType();
        if (source.equals(target)) {
            return true;
        }
        return context.functions().coercionPreimage(source, target)
                .filter(CoercionPreimage::neverFails)
                .map(CoercionPreimage::isComparisonIdentity)
                .orElse(false);
    }

    private static Optional<PreimageResult> projectFallibleCast(Context context, Type source, CoercionPreimage coercion, Domain resultDomain)
    {
        if (resultDomain.isNone()) {
            return Optional.of(new PreimageResult(Domain.none(source), EXACT));
        }
        if (resultDomain.isAll()) {
            return Optional.of(new PreimageResult(Domain.all(source), EXACT));
        }

        Optional<ValueSet> succeedingInputs = coercion.succeedingInputs();
        if (succeedingInputs.isPresent()) {
            return projectWithSucceedingInputs(context, coercion, succeedingInputs.get(), resultDomain);
        }
        if (!resultDomain.isNullAllowed()) {
            return projectConservativeNonNull(context, source, coercion, resultDomain);
        }
        return Optional.empty();
    }

    private static Optional<PreimageResult> projectWithSucceedingInputs(
            Context context,
            CoercionPreimage coercion,
            ValueSet succeedingInputs,
            Domain resultDomain)
    {
        Optional<PreimageResult> castResult = coercion.preimage(resultDomain, context.requiredExactness());
        if (castResult.isEmpty()) {
            return Optional.empty();
        }
        ValueSet matched = castResult.get().inputDomain().getValues().intersect(succeedingInputs);
        if (resultDomain.isNullAllowed()) {
            matched = matched.union(succeedingInputs.complement());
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
        return context.inputArgument() == 0 && context.signature().getArgumentTypes().size() == 1;
    }
}
