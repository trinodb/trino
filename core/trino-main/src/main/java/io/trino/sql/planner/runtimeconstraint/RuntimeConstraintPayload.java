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

import static com.google.common.math.LongMath.saturatedMultiply;

/// The value of a runtime constraint: what a producer task contributes for its partition, and what the coordinator
/// combines the contributions into and sends to the tasks that consume it. Each kind is one subtype, named in the JSON
/// transport encoding. The form in which the coordinator publishes a union travels only as binary, never as JSON.
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes(@JsonSubTypes.Type(value = PartitionedBloomPayload.class, name = "partitioned_bloom"))
public interface RuntimeConstraintPayload
{
    /// Whether the payload admits every value, so it cannot restrict anything.
    boolean isUnrestricted();

    long getRetainedSizeInBytes();

    /// An estimate of the payload's size in its JSON transport encoding, which bounds what a worker sends in one response.
    /// The default assumes the retained bytes travel as base64, which grows binary data by a third.
    default long getEstimatedEncodedSizeInBytes()
    {
        return saturatedMultiply(getRetainedSizeInBytes() / 3, 4);
    }

    /// A payload admitting every value, which a producer contributes in place of this one when it cannot deliver it. It
    /// must still combine with the other contributions of its group as this one would.
    RuntimeConstraintPayload toUnrestricted();

    /// Combines the contributions of two producer partitions into one that holds both. A partition that has not contributed
    /// may admit every value until its contribution arrives, so a union is safe to apply only once every expected partition
    /// has contributed.
    RuntimeConstraintPayload union(RuntimeConstraintPayload other);

    /// Returns a payload that retains at most about `maxRetainedBytes` and admits every value this one admits.
    RuntimeConstraintPayload bound(long maxRetainedBytes);
}
