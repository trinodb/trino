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
import com.google.errorprone.annotations.Immutable;
import io.trino.spi.predicate.Domain;
import io.trino.sql.planner.runtimeconstraint.RuntimeMembershipPayload.Lane;

import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintNullMatchMode.ORDINARY;
import static java.util.Objects.requireNonNull;

/// A bound on one lane: every value the producer can still use is in `domain`. A producer publishes a bound before
/// it completes and only tightens it later, so each contribution is sound on its own. Combining two contributions
/// therefore keeps the values both admit, and a consumer can apply the current bound at any time.
@Immutable
public record RuntimeBoundPayload(Domain domain)
        implements RuntimeConstraintPayload
{
    private static final long INSTANCE_SIZE = instanceSize(RuntimeBoundPayload.class);

    public RuntimeBoundPayload
    {
        requireNonNull(domain, "domain is null");
    }

    @Override
    public RuntimeMembershipPayload membershipProjection()
    {
        return new RuntimeMembershipPayload(ImmutableList.of(new Lane(domain, domain.isNullAllowed())), ORDINARY, true);
    }

    @Override
    public boolean isUnrestricted()
    {
        return domain.isAll();
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + domain.getRetainedSizeInBytes();
    }

    @Override
    public RuntimeConstraintPayload union(RuntimeConstraintPayload other)
    {
        if (other instanceof RuntimeBoundPayload(Domain otherDomain)) {
            // both bounds hold, so the values neither excludes are the intersection
            return new RuntimeBoundPayload(domain.intersect(otherDomain));
        }
        return RuntimeConstraintPayload.super.union(other);
    }

    @Override
    public RuntimeConstraintPayload derive(RuntimeConstraintDerivation derivation)
    {
        checkArgument(derivation.collectedLaneIndexes().equals(ImmutableList.of(0)), "bound has a single lane: %s", derivation);
        return this;
    }

    @Override
    public RuntimeConstraintPayload bound(long maxRetainedBytes)
    {
        if (getRetainedSizeInBytes() <= maxRetainedBytes) {
            return this;
        }
        Domain simplified = domain.simplify(1);
        if (INSTANCE_SIZE + simplified.getRetainedSizeInBytes() <= maxRetainedBytes) {
            return new RuntimeBoundPayload(simplified);
        }
        return new RuntimeBoundPayload(Domain.all(domain.getType()));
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
