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
package io.trino.sql.planner.v2.cascades.operator;

import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.HashWithReplicatedNulls;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Sends each row to the task chosen by a hash of its keys.
 *
 * @param function the hash function, which is the one of a connector if the rows have to go where the
 *         buckets of a table are
 * @param replicateNulls whether rows with a null key, and one arbitrary row, are sent to every task,
 *         see {@link HashWithReplicatedNulls}
 */
public record EnforceRemoteHash(IntImmutableList keys, PartitioningHandle function, boolean replicateNulls)
        implements EnforcerOperator, RemoteExchangeOperator
{
    public EnforceRemoteHash
    {
        requireNonNull(keys, "keys is null");
        requireNonNull(function, "function is null");
        checkArgument(!keys.isEmpty(), "keys is empty");
        checkArgument(!replicateNulls || keys.size() == 1, "only the nulls of a single key can be replicated: %s", keys);
    }
}
