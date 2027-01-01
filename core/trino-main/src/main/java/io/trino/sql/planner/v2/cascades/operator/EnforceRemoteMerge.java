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

import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Sorted;

import static java.util.Objects.requireNonNull;

/**
 * Sends the sorted rows of all tasks to a single task, which merges them. Unlike
 * {@link EnforceRemoteGather}, this keeps the order.
 */
public record EnforceRemoteMerge(Sorted ordering)
        implements EnforcerOperator, RemoteExchangeOperator
{
    public EnforceRemoteMerge
    {
        requireNonNull(ordering, "ordering is null");
    }
}
