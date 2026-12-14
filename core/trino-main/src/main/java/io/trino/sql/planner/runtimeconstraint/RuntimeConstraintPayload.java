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

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

import java.util.Optional;

/// The value of a runtime constraint.
///
/// Trino's own kinds are [RuntimeMembershipPayload] and [RuntimeBoundPayload]. An integration adds kinds by registering a
/// [RuntimeConstraintPayloadType] for each. Every kind is organized in the collected lanes of its producer's source and
/// defines a membership projection: per lane, a domain containing every value the payload admits. Connectors, the
/// coordinator mirror, and transforms that do not accept the kind use that projection. The default methods work on the
/// projection, so a kind overrides only what its exact form does better.
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = RuntimeMembershipPayload.class, name = RuntimeConstraintPayloadTypes.MEMBERSHIP),
        @JsonSubTypes.Type(value = RuntimeBoundPayload.class, name = RuntimeConstraintPayloadTypes.BOUND)})
public interface RuntimeConstraintPayload
{
    /// A membership payload admitting every value this payload admits.
    RuntimeMembershipPayload membershipProjection();

    /// Whether the payload admits every value, so it cannot restrict anything.
    boolean isUnrestricted();

    long getRetainedSizeInBytes();

    /// Combines the contributions of two producer partitions. The result admits every value either one admits. For a
    /// kind that is sound before completion, each contribution already restricts the values on its own, so the result
    /// admits the values both admit.
    default RuntimeConstraintPayload union(RuntimeConstraintPayload other)
    {
        return membershipProjection().union(other);
    }

    /// Derives the payload of one constraint from these collected lanes.
    default RuntimeConstraintPayload derive(RuntimeConstraintDerivation derivation)
    {
        return membershipProjection().derive(derivation);
    }

    /// Returns a payload that retains at most about `maxRetainedBytes` per lane and admits every value this one admits.
    default RuntimeConstraintPayload bound(long maxRetainedBytes)
    {
        return membershipProjection().bound(maxRetainedBytes);
    }

    /// Applies an operator boundary's value transformation. A kind that cannot transform its exact form returns empty,
    /// and the transformation applies to its membership projection instead.
    default Optional<RuntimeConstraintPayload> transform(RuntimeConstraintTransform transform, RuntimeConstraintTransform.Context context)
    {
        return Optional.empty();
    }
}
