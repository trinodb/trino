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
package io.trino.sql.planner.v2.cascades.property;

import io.trino.cost.PlanNodeStatsEstimate;

import static java.util.Objects.requireNonNull;

/**
 * Everything the optimizer knows about the rows of a group: facts that hold for every plan, and an estimate that does
 * not have to be right.
 * <p>
 * Both are derived when the group is created, and shared by all of its expressions. Computing statistics is by far
 * the most expensive part, and sharing them is why the optimizer can afford to look at many plans.
 */
public record GroupProperties(LogicalProperties logical, RowEstimate estimate)
{
    public GroupProperties
    {
        requireNonNull(logical, "logical is null");
        requireNonNull(estimate, "estimate is null");
    }

    public SymbolSet outputSymbols()
    {
        return logical.outputSymbols();
    }

    public RowConstraints constraints()
    {
        return logical.constraints();
    }

    public boolean atMostOneRow()
    {
        return logical.atMostOneRow();
    }

    /**
     * Returns an output symbol that holds the same value as the given symbol, or {@code -1} when
     * the group does not output that value.
     */
    public int outputSymbolFor(int symbol)
    {
        return constraints().findEqual(symbol, outputSymbols());
    }

    public PlanNodeStatsEstimate stats()
    {
        return estimate.stats();
    }

    public StatsConfidence confidence()
    {
        return estimate.confidence();
    }

    public double guessedSelectivity()
    {
        return estimate.guessedSelectivity();
    }

    public double outputRowCount()
    {
        return estimate.outputRowCount();
    }

    public double outputSizeInBytes()
    {
        return estimate.outputSizeInBytes();
    }

    public double maxOutputSizeInBytes()
    {
        return estimate.maxOutputSizeInBytes();
    }

    /**
     * Combines the properties of two groups that turned out to produce the same rows, and keeps the more reliable estimate.
     */
    public GroupProperties merge(GroupProperties other)
    {
        RowEstimate better = other.confidence().isMoreReliableThan(confidence()) ? other.estimate : estimate;
        return new GroupProperties(logical.merge(other.logical), better);
    }
}
