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

import java.util.List;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.sql.DynamicFilters.collapseConsecutiveValues;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintDeriver.applyComparison;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintNullMatchMode.NULL_SAFE;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintNullMatchMode.ORDINARY;
import static java.util.Objects.requireNonNull;

@Immutable
public record RuntimeMembershipPayload(
        List<Lane> lanes,
        RuntimeConstraintNullMatchMode nullMatchMode,
        boolean sawInputRow)
        implements RuntimeConstraintPayload
{
    public RuntimeMembershipPayload(List<Domain> scalarDomains, RuntimeConstraintNullMatchMode nullMatchMode)
    {
        this(scalarDomains.stream().map(domain -> new Lane(domain, domain.isNullAllowed())).toList(),
                nullMatchMode,
                scalarDomains.stream().anyMatch(domain -> !domain.isNone()));
    }

    public RuntimeMembershipPayload
    {
        lanes = ImmutableList.copyOf(requireNonNull(lanes, "lanes is null"));
        checkArgument(!lanes.isEmpty(), "lanes is empty");
        requireNonNull(nullMatchMode, "nullMatchMode is null");
        checkArgument(sawInputRow || lanes.stream().noneMatch(Lane::sawNull), "empty input cannot contain null");
    }

    public List<Domain> scalarDomains()
    {
        return lanes.stream().map(Lane::domain).toList();
    }

    @Override
    public RuntimeMembershipPayload membershipProjection()
    {
        return this;
    }

    @Override
    public boolean isUnrestricted()
    {
        return lanes.stream().map(Lane::domain).allMatch(Domain::isAll);
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return lanes.stream()
                .map(Lane::domain)
                .mapToLong(Domain::getRetainedSizeInBytes)
                .sum();
    }

    @Override
    public RuntimeMembershipPayload union(RuntimeConstraintPayload other)
    {
        RuntimeMembershipPayload update = other.membershipProjection();
        checkArgument(lanes.size() == update.lanes().size(), "membership contributions have different lane counts");
        checkArgument(nullMatchMode == update.nullMatchMode(), "membership contributions have different null modes");
        return new RuntimeMembershipPayload(
                IntStream.range(0, lanes.size())
                        .mapToObj(index -> new Lane(
                                lanes.get(index).domain().union(update.lanes().get(index).domain()),
                                lanes.get(index).sawNull() || update.lanes().get(index).sawNull()))
                        .toList(),
                nullMatchMode,
                sawInputRow || update.sawInputRow());
    }

    @Override
    public RuntimeMembershipPayload derive(RuntimeConstraintDerivation derivation)
    {
        return new RuntimeMembershipPayload(
                derivation.collectedLaneIndexes().stream()
                        .map(lanes::get)
                        .map(lane -> new Lane(
                                applyComparison(lane.domain(), derivation.operator(), derivation.nullAllowed(), sawInputRow, lane.sawNull()),
                                lane.sawNull()))
                        .toList(),
                derivation.nullAllowed() ? NULL_SAFE : ORDINARY,
                sawInputRow);
    }

    @Override
    public RuntimeMembershipPayload bound(long maxRetainedBytes)
    {
        return new RuntimeMembershipPayload(
                lanes.stream().map(lane -> new Lane(boundDomain(lane.domain(), maxRetainedBytes), lane.sawNull())).toList(),
                nullMatchMode,
                sawInputRow);
    }

    private static Domain boundDomain(Domain domain, long maxRetainedBytes)
    {
        // A single range is smaller to send to consumers than a discrete set holding the same values
        domain = collapseConsecutiveValues(domain);
        if (domain.getRetainedSizeInBytes() <= maxRetainedBytes) {
            return domain;
        }
        Domain simplified = domain.simplify(1);
        if (simplified.getRetainedSizeInBytes() <= maxRetainedBytes) {
            return simplified;
        }
        return Domain.all(domain.getType());
    }

    @Immutable
    public record Lane(Domain domain, boolean sawNull)
    {
        public Lane
        {
            requireNonNull(domain, "domain is null");
        }
    }
}
