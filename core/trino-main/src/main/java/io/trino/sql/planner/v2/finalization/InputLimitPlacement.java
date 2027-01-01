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
package io.trino.sql.planner.v2.finalization;

import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.AggregationInputLimits;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TopNNode;

import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static java.util.Objects.requireNonNull;

/**
 * Lets aggregations skip the rows of groups that a TopN above them drops, as {@link AggregationInputLimits} describes.
 */
final class InputLimitPlacement
{
    private final TypeOperators typeOperators;

    InputLimitPlacement(TypeOperators typeOperators)
    {
        this.typeOperators = requireNonNull(typeOperators, "typeOperators is null");
    }

    PlanNode place(PlanNode node)
    {
        PlanNode result = node;
        if (node instanceof TopNNode topN) {
            result = AggregationInputLimits.limitInput(topN, typeOperators, UnaryOperator.identity()).orElse(topN);
        }
        return replaceChildren(result, result.getSources().stream()
                .map(this::place)
                .collect(toImmutableList()));
    }
}
