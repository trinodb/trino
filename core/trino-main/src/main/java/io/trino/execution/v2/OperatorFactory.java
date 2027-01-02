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
package io.trino.execution.v2;

import io.trino.sql.planner.plan.PlanNodeId;

import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * A reusable plan binding. The factory creates an operator for each driver.
 * The operators of one factory can share state, so all of them must run the
 * same plan node of one task.
 */
public record OperatorFactory(int operatorId, PlanNodeId planNodeId, String name, Function<ExecutionContext, Operator> factory)
{
    public OperatorFactory
    {
        checkArgument(operatorId >= 0, "operatorId is negative");
        requireNonNull(planNodeId, "planNodeId is null");
        requireNonNull(name, "name is null");
        requireNonNull(factory, "factory is null");
    }

    public Operator createOperator(ExecutionContext context)
    {
        return requireNonNull(factory.apply(context), "factory returned null");
    }
}
