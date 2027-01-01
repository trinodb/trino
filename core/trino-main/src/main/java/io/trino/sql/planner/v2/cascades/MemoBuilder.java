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

import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.LogicalProperties;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;

import java.util.List;
import java.util.OptionalInt;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * Adds operators to a {@link CascadesMemo}, and derives the {@link GroupProperties} of every
 * group that this creates.
 */
public final class MemoBuilder
{
    private final CascadesMemo memo;
    private final SymbolTable symbols;
    private final LogicalPropertyDeriver propertyDeriver;
    private final GroupStatsEstimator statsEstimator;

    public MemoBuilder(CascadesMemo memo, SymbolTable symbols, GroupStatsEstimator statsEstimator)
    {
        this.memo = requireNonNull(memo, "memo is null");
        this.symbols = requireNonNull(symbols, "symbols is null");
        this.propertyDeriver = new LogicalPropertyDeriver(symbols);
        this.statsEstimator = requireNonNull(statsEstimator, "statsEstimator is null");
    }

    public CascadesMemo memo()
    {
        return memo;
    }

    public SymbolTable symbols()
    {
        return symbols;
    }

    public GroupProperties properties(int group)
    {
        return memo.group(group).properties();
    }

    /**
     * Returns the group that produces the rows of an operator, creating it if necessary.
     */
    public int group(LogicalOperator operator, int... inputGroups)
    {
        return memo.findOrCreateGroup(operator, () -> deriveProperties(operator, inputGroups), inputGroups);
    }

    /**
     * Adds a logical operator that produces the same rows as an existing group.
     *
     * @return the id of the new expression, or empty if there is nothing to add
     */
    public OptionalInt addAlternative(LogicalOperator operator, int targetGroup, int... inputGroups)
    {
        SymbolSet outputSymbols = propertyDeriver.outputSymbols(operator, inputProperties(inputGroups));
        checkArgument(outputSymbols.equals(properties(targetGroup).outputSymbols()), "alternative has different output symbols than its group: %s", operator);
        return memo.addLogicalExpression(operator, targetGroup, inputGroups);
    }

    /**
     * Adds a physical operator that produces the rows of a group.
     */
    void addImplementation(PhysicalOperator operator, int targetGroup, int... inputGroups)
    {
        memo.addPhysicalExpression(operator, targetGroup, inputGroups);
    }

    /**
     * Returns the properties that a group for an operator would have.
     */
    public GroupProperties deriveProperties(LogicalOperator operator, int... inputGroups)
    {
        LogicalProperties properties = propertyDeriver.derive(operator, inputProperties(inputGroups));
        return new GroupProperties(properties, statsEstimator.estimate(operator, properties, inputGroups));
    }

    private List<LogicalProperties> inputProperties(int[] inputGroups)
    {
        return IntStream.of(inputGroups)
                .mapToObj(group -> properties(group).logical())
                .collect(toImmutableList());
    }
}
