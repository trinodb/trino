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
package io.trino.sql.planner.v2.normalization;

import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.Optional;

import static io.trino.sql.planner.optimizations.QueryCardinalityUtil.extractTotalCardinality;

/**
 * Removes nodes that are not needed because of the number of rows that their source has.
 */
final class MiscCleanup
{
    private MiscCleanup() {}

    static Optional<PlanNode> removeEnforceSingleRow(EnforceSingleRowNode node)
    {
        if (extractTotalCardinality(node.getSource()).isScalar()) {
            return Optional.of(node.getSource());
        }
        return Optional.empty();
    }

    static Optional<PlanNode> removeWindow(WindowNode window)
    {
        if (extractTotalCardinality(window.getSource()).isEmpty()) {
            return Optional.of(new ValuesNode(window.getId(), window.getOutputSymbols()));
        }
        return Optional.empty();
    }

    /**
     * Table function can take multiple table arguments. Each argument is either "prune when empty" or "keep when empty".
     * "Prune when empty" means that if this argument has no rows, the function result is empty, so the function can be
     * removed from the plan, and replaced with empty values.
     * "Keep when empty" means that even if the argument has no rows, the function should still be executed, and it can
     * return a non-empty result.
     * All the table arguments are combined into a single source of a TableFunctionProcessorNode. If either argument is
     * "prune when empty", the overall result is "prune when empty". This removes a redundant TableFunctionProcessorNode
     * based on the "prune when empty" property.
     */
    static Optional<PlanNode> removeTableFunction(TableFunctionProcessorNode node)
    {
        if (node.isPruneWhenEmpty() && node.getSource().isPresent()) {
            if (extractTotalCardinality(node.getSource().orElseThrow()).isEmpty()) {
                return Optional.of(new ValuesNode(node.getId(), node.getOutputSymbols()));
            }
        }

        return Optional.empty();
    }
}
