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
package io.trino.sql.planner.runtimeconstraint;

import com.google.common.collect.ImmutableMap;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.planner.runtimeconstraint.RuntimeMembershipPayload.Lane;

import java.util.List;
import java.util.Map;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.type.TypeUtils.typeHasNaN;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.planner.DomainTranslator.isStructural;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintNullMatchMode.ORDINARY;
import static java.util.Objects.requireNonNull;

public final class RuntimeConstraintDeriver
{
    private RuntimeConstraintDeriver() {}

    public static Map<RuntimeConstraintId, RuntimeConstraintPayload> derive(
            RuntimeConstraintProducerGroup group,
            List<RuntimeConstraintPayload> contributions)
    {
        requireNonNull(group, "group is null");
        requireNonNull(contributions, "contributions is null");

        RuntimeConstraintPayload merged;
        if (contributions.isEmpty()) {
            merged = new RuntimeMembershipPayload(
                    group.collectedLanes().stream().map(lane -> new Lane(Domain.none(lane.type()), false)).toList(),
                    ORDINARY,
                    false);
        }
        else {
            merged = contributions.getFirst();
            for (RuntimeConstraintPayload contribution : contributions.subList(1, contributions.size())) {
                merged = merged.union(contribution);
            }
        }
        checkArgument(merged.membershipProjection().lanes().size() == group.collectedLanes().size(), "contribution has wrong lane count");

        ImmutableMap.Builder<RuntimeConstraintId, RuntimeConstraintPayload> derivedPayloads = ImmutableMap.builder();
        for (RuntimeConstraintDerivation derivation : group.derivations()) {
            derivedPayloads.put(derivation.constraintId(), merged.derive(derivation));
        }
        return derivedPayloads.buildOrThrow();
    }

    /// Runtime constraints follow `=` semantics: NaN is not collected, and structural values containing nulls or NaN
    /// do not match themselves, while `IS NOT DISTINCT FROM` matches them. A null-safe comparison of such a type
    /// therefore cannot be represented as a runtime constraint.
    public static boolean mayBeUnequalToItself(Type type)
    {
        return typeHasNaN(type) || isStructural(type);
    }

    public static Domain applyComparison(Domain domain, ComparisonOperator operator, boolean nullAllowed, boolean sawInputRow, boolean sawNull)
    {
        if (domain.isAll()) {
            return domain;
        }
        if (!sawInputRow) {
            return Domain.none(domain.getType());
        }
        if (domain.isNone()) {
            return nullAllowed && sawNull ? Domain.onlyNull(domain.getType()) : domain;
        }
        if (operator == EQUAL) {
            return nullAllowed ? Domain.create(domain.getValues(), sawNull) : domain;
        }
        Range span = domain.getValues().getRanges().getSpan();
        return switch (operator) {
            case LESS_THAN -> Domain.create(ValueSet.ofRanges(Range.lessThan(span.getType(), span.getHighBoundedValue())), false);
            case LESS_THAN_OR_EQUAL -> Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(span.getType(), span.getHighBoundedValue())), false);
            case GREATER_THAN -> Domain.create(ValueSet.ofRanges(Range.greaterThan(span.getType(), span.getLowBoundedValue())), false);
            case GREATER_THAN_OR_EQUAL -> Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(span.getType(), span.getLowBoundedValue())), false);
            case EQUAL, NOT_EQUAL, IDENTICAL -> throw new IllegalArgumentException("unsupported runtime constraint comparison operator: " + operator);
        };
    }
}
