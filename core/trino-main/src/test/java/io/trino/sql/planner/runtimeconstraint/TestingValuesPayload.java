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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.sql.planner.runtimeconstraint.RuntimeMembershipPayload.Lane;

import java.util.Optional;
import java.util.Set;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintNullMatchMode.ORDINARY;

/// A test-only kind: the exact set of BIGINT values of one lane, projected to their range.
public record TestingValuesPayload(Set<Long> values)
        implements RuntimeConstraintPayload
{
    public TestingValuesPayload
    {
        values = ImmutableSet.copyOf(values);
    }

    @Override
    public RuntimeMembershipPayload membershipProjection()
    {
        Domain domain = values.isEmpty()
                ? Domain.none(BIGINT)
                : Domain.create(ValueSet.ofRanges(Range.range(BIGINT, values.stream().min(Long::compare).orElseThrow(), true, values.stream().max(Long::compare).orElseThrow(), true)), false);
        return new RuntimeMembershipPayload(ImmutableList.of(new Lane(domain, false)), ORDINARY, !values.isEmpty());
    }

    @Override
    public boolean isUnrestricted()
    {
        return false;
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return 16L * values.size();
    }

    @Override
    public RuntimeConstraintPayload union(RuntimeConstraintPayload other)
    {
        if (other instanceof TestingValuesPayload(Set<Long> otherValues)) {
            return new TestingValuesPayload(ImmutableSet.<Long>builder().addAll(values).addAll(otherValues).build());
        }
        return RuntimeConstraintPayload.super.union(other);
    }

    @Override
    public RuntimeConstraintPayload derive(RuntimeConstraintDerivation derivation)
    {
        if (derivation.operator() == EQUAL && !derivation.nullAllowed() && derivation.collectedLaneIndexes().equals(ImmutableList.of(0))) {
            return this;
        }
        return RuntimeConstraintPayload.super.derive(derivation);
    }

    @Override
    public RuntimeConstraintPayload bound(long maxRetainedBytes)
    {
        return getRetainedSizeInBytes() <= maxRetainedBytes ? this : RuntimeConstraintPayload.super.bound(maxRetainedBytes);
    }

    @Override
    public Optional<RuntimeConstraintPayload> transform(RuntimeConstraintTransform transform, RuntimeConstraintTransform.Context context)
    {
        // ordinary equality leaves the values unchanged; every other transformation applies to the projection
        if (transform.kind() == RuntimeConstraintTransform.Kind.COMPARISON && transform.operator() == EQUAL && !transform.nullAllowed()) {
            return Optional.of(this);
        }
        return Optional.empty();
    }
}
