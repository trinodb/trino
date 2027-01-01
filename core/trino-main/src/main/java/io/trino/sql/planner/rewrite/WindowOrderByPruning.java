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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.spi.function.FunctionKind;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.plan.WindowNode.Function;

import java.util.Map.Entry;
import java.util.Optional;

/**
 * Removes the ORDER BY of the arguments of window aggregations whose result does not depend on the order of the rows.
 */
public final class WindowOrderByPruning
{
    private WindowOrderByPruning() {}

    public static Optional<PlanNode> prune(WindowNode node, Metadata metadata, Session session)
    {
        boolean anyRewritten = false;
        ImmutableMap.Builder<Symbol, Function> rewritten = ImmutableMap.builder();
        for (Entry<Symbol, Function> entry : node.getWindowFunctions().entrySet()) {
            Function function = entry.getValue();
            // getAggregationFunctionMetadata can be expensive, so check it last.
            if (function.getOrderingScheme().isPresent() &&
                    function.getResolvedFunction().functionKind() == FunctionKind.AGGREGATE &&
                    !metadata.getAggregationFunctionMetadata(session, function.getResolvedFunction()).orderSensitive()) {
                function = new Function(
                        function.getResolvedFunction(),
                        function.getArguments(),
                        Optional.empty(), // prune
                        function.getFrame(),
                        function.isIgnoreNulls(),
                        function.isDistinct());
                anyRewritten = true;
            }
            rewritten.put(entry.getKey(), function);
        }

        if (!anyRewritten) {
            return Optional.empty();
        }
        return Optional.of(new WindowNode(
                node.getId(),
                node.getSource(),
                node.getSpecification(),
                rewritten.buildOrThrow(),
                node.getPrePartitionedInputs(),
                node.getPreSortedOrderPrefix()));
    }
}
