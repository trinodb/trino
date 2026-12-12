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
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.sql.planner.runtimeconstraint.RuntimeMembershipPayload.Lane;

import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintNullMatchMode.ORDINARY;

/// A test-only sound kind: an upper bound on one BIGINT lane. Every contribution is sound, so combining two keeps
/// the tighter one.
public record TestingUpperBoundPayload(long max)
        implements RuntimeConstraintPayload
{
    @Override
    public RuntimeMembershipPayload membershipProjection()
    {
        return new RuntimeMembershipPayload(ImmutableList.of(new Lane(Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, max)), false), false)), ORDINARY, true);
    }

    @Override
    public boolean isUnrestricted()
    {
        return false;
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return Long.BYTES;
    }

    @Override
    public RuntimeConstraintPayload union(RuntimeConstraintPayload other)
    {
        if (other instanceof TestingUpperBoundPayload(long otherMax)) {
            return new TestingUpperBoundPayload(Math.min(max, otherMax));
        }
        return RuntimeConstraintPayload.super.union(other);
    }

    @Override
    public RuntimeConstraintPayload derive(RuntimeConstraintDerivation derivation)
    {
        return this;
    }

    @Override
    public RuntimeConstraintPayload bound(long maxRetainedBytes)
    {
        return this;
    }

    @Override
    public Optional<RuntimeConstraintPayload> transform(RuntimeConstraintTransform transform, RuntimeConstraintTransform.Context context)
    {
        // ordinary equality leaves a bound unchanged; every other transformation applies to the projection
        if (transform.kind() == RuntimeConstraintTransform.Kind.COMPARISON && transform.operator() == EQUAL && !transform.nullAllowed()) {
            return Optional.of(this);
        }
        return Optional.empty();
    }
}
