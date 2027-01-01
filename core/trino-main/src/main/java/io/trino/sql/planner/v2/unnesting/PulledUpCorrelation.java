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
package io.trino.sql.planner.v2.unnesting;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNode;

import java.util.List;
import java.util.Map;

import static java.util.Objects.requireNonNull;

/**
 * A subquery, split into its source and the predicates and columns that are evaluated above the join of the outer query
 * with this source. It stands for
 * <pre>
 * - Project (columns)
 *   - Filter (predicates)
 *     - source
 * </pre>
 *
 * @param source what is left of the subquery. After {@link CorrelationPullUp#pullUp}, it does not read any column of the outer query, but
 *         after {@link CorrelationPullUp#pullUpColumns}, it can.
 * @param predicates conditions that read columns of the outer query, that are random, or that must be evaluated after
 *         one of these. There are none after {@link CorrelationPullUp#pullUpColumns}.
 * @param columns outputs of the subquery that read columns of the outer query, or that must be computed after the
 *         predicates or the join. The source returns the others.
 */
record PulledUpCorrelation(PlanNode source, List<Expression> predicates, Map<Symbol, Expression> columns)
{
    PulledUpCorrelation
    {
        requireNonNull(source, "source is null");
        predicates = ImmutableList.copyOf(predicates);
        columns = ImmutableMap.copyOf(columns);
    }

    /**
     * Returns the outputs of the subquery as expressions over the source and the outer query.
     */
    Map<Symbol, Expression> outputs(List<Symbol> outputs)
    {
        ImmutableMap.Builder<Symbol, Expression> expressions = ImmutableMap.builder();
        for (Symbol output : ImmutableSet.copyOf(outputs)) {
            expressions.put(output, columns.getOrDefault(output, output.toSymbolReference()));
        }
        return expressions.buildOrThrow();
    }
}
