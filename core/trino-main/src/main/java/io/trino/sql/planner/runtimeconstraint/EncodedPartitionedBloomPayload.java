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

import io.airlift.slice.Slice;

import static io.airlift.slice.SizeOf.instanceSize;
import static java.util.Objects.requireNonNull;

/// The binary form of a published [PartitionedBloomPayload], which the coordinator holds in place of the union and serves
/// to the tasks as it is. Every constraint of the union's source shares this one copy. A published payload is final, so
/// it never combines with another, and it never leaves the coordinator except as its binary form.
public record EncodedPartitionedBloomPayload(Slice encoded)
        implements RuntimeConstraintPayload
{
    private static final int INSTANCE_SIZE = instanceSize(EncodedPartitionedBloomPayload.class);

    public EncodedPartitionedBloomPayload
    {
        requireNonNull(encoded, "encoded is null");
    }

    @Override
    public boolean isUnrestricted()
    {
        // the coordinator publishes only a union that restricts some value
        return false;
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + encoded.getRetainedSize();
    }

    @Override
    public RuntimeConstraintPayload toUnrestricted()
    {
        throw new UnsupportedOperationException("a published payload is final");
    }

    @Override
    public RuntimeConstraintPayload union(RuntimeConstraintPayload other)
    {
        throw new UnsupportedOperationException("a published payload is final");
    }

    @Override
    public RuntimeConstraintPayload bound(long maxRetainedBytes)
    {
        throw new UnsupportedOperationException("a published payload is final");
    }
}
