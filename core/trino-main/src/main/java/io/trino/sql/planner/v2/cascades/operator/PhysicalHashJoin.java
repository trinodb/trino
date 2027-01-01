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

import static java.util.Objects.requireNonNull;

/**
 * Builds a hash table from the right input, and probes it with the left input. A join without keys
 * compares each left row to all right rows.
 * <p>
 * Whether both inputs are partitioned on the join keys, or the right input is replicated to every task
 * that has part of the left input, is not part of the operator. It follows from the goals that the
 * search chooses for the inputs.
 */
public record PhysicalHashJoin(LogicalJoin join)
        implements PhysicalOperator
{
    public PhysicalHashJoin
    {
        requireNonNull(join, "join is null");
    }
}
