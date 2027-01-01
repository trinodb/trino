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
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.v2.cascades.LogicalPlan.Operation;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;

import java.util.List;
import java.util.Map;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * Turns the plans that a rule takes and returns into plan nodes
 */
public final class LogicalPlanTranslator
{
    private final PlanNodeTranslator translator;
    private final Map<InputGroup, PlanNode> inputs;

    /**
     * @param inputs the plans of the inputs of the rule
     */
    public LogicalPlanTranslator(SymbolTable symbols, PlanNodeIdAllocator idAllocator, Map<InputGroup, PlanNode> inputs)
    {
        this.translator = new PlanNodeTranslator(symbols, idAllocator::getNextId);
        this.inputs = requireNonNull(inputs, "inputs is null");
    }

    public PlanNode toPlanNode(LogicalPlan plan)
    {
        return switch (plan) {
            case InputGroup group -> requireNonNull(inputs.get(group), "unknown input");
            case Operation(LogicalOperator operator, List<LogicalPlan> operationInputs) -> translator.toPlanNode(operator, operationInputs.stream()
                    .map(this::toPlanNode)
                    .collect(toImmutableList()));
        };
    }

    public PlanNode toPlanNode(LogicalOperator operator, PlanNode... operatorInputs)
    {
        return translator.toPlanNode(operator, ImmutableList.copyOf(operatorInputs));
    }
}
