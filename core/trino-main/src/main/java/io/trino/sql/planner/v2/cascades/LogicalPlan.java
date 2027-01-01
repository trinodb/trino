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
package io.trino.sql.planner.v2.cascades;

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;

import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * A plan that a rule returns. It consists of new operators on top of the inputs of the matched one.
 */
public sealed interface LogicalPlan
        permits InputGroup, LogicalPlan.Operation
{
    record Operation(LogicalOperator operator, List<LogicalPlan> inputs)
            implements LogicalPlan
    {
        public Operation
        {
            requireNonNull(operator, "operator is null");
            inputs = ImmutableList.copyOf(inputs);
        }
    }

    static LogicalPlan plan(LogicalOperator operator, LogicalPlan... inputs)
    {
        return plan(operator, ImmutableList.copyOf(inputs));
    }

    static LogicalPlan plan(LogicalOperator operator, List<LogicalPlan> inputs)
    {
        return new Operation(operator, inputs);
    }
}
