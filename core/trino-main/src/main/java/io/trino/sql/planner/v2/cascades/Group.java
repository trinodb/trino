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

import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.property.FilterableWork;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntList;
import it.unimi.dsi.fastutil.ints.IntLists;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * A set of expressions that all produce the same rows, and the best plans found for them. Only the partial results of
 * an aggregation may differ, see {@link LogicalAggregation}.
 */
public final class Group
{
    private final int id;
    private final IntArrayList logicalExpressions = new IntArrayList();
    private final IntArrayList physicalExpressions = new IntArrayList();
    private final WinnerTable winners = new WinnerTable();

    private GroupProperties properties;
    // The table scans in and below this group, one bit per scan
    private long baseTables;
    private boolean explored;
    private double costLowerBound;
    private FilterableWork filterableWork = FilterableWork.none();

    Group(int id, GroupProperties properties, long baseTables)
    {
        this.id = id;
        this.properties = requireNonNull(properties, "properties is null");
        this.baseTables = baseTables;
    }

    public int id()
    {
        return id;
    }

    public GroupProperties properties()
    {
        return properties;
    }

    /**
     * Returns the table scans in and below this group, one bit per scan. In a query with more scans than bits, some
     * of them share a bit.
     */
    public long baseTables()
    {
        return baseTables;
    }

    /**
     * Returns the ids of the logical expressions, in the order they were added.
     */
    public IntList logicalExpressions()
    {
        return IntLists.unmodifiable(logicalExpressions);
    }

    /**
     * Returns the ids of the physical expressions, in the order they were added.
     */
    public IntList physicalExpressions()
    {
        return IntLists.unmodifiable(physicalExpressions);
    }

    public WinnerTable winners()
    {
        return winners;
    }

    /**
     * Returns whether all rules have been applied to this group, so that it contains every
     * alternative the search will consider.
     */
    boolean isExplored()
    {
        return explored;
    }

    void setExplored()
    {
        explored = true;
    }

    /**
     * Returns a cost that no plan for this group can be below, whatever the goal.
     */
    double costLowerBound()
    {
        return costLowerBound;
    }

    void setCostLowerBound(double costLowerBound)
    {
        checkArgument(costLowerBound >= 0, "costLowerBound is negative or NaN");
        this.costLowerBound = costLowerBound;
    }

    /**
     * Returns how much work a filter on an output symbol would avoid in every plan for this group.
     */
    FilterableWork filterableWork()
    {
        return filterableWork;
    }

    void setFilterableWork(FilterableWork filterableWork)
    {
        this.filterableWork = requireNonNull(filterableWork, "filterableWork is null");
    }

    void addLogicalExpression(int expression)
    {
        logicalExpressions.add(expression);
    }

    void addPhysicalExpression(int expression)
    {
        physicalExpressions.add(expression);
    }

    void removeExpression(int expression)
    {
        logicalExpressions.rem(expression);
        physicalExpressions.rem(expression);
    }

    /**
     * Moves everything from a group that produces the same rows into this one.
     */
    void absorb(Group other)
    {
        logicalExpressions.addAll(other.logicalExpressions);
        physicalExpressions.addAll(other.physicalExpressions);
        baseTables |= other.baseTables;
        properties = properties.merge(other.properties);
        winners.addWinners(other.winners);
    }

    /**
     * Adds tables that a new expression reads, which the others do not.
     *
     * @return whether this changed anything
     */
    boolean addBaseTables(long tables)
    {
        if ((tables & ~baseTables) == 0) {
            return false;
        }
        baseTables |= tables;
        return true;
    }

    /**
     * Forgets everything that was derived from looking at all expressions, because there are new ones in
     * this group or below it.
     */
    void setUnexplored()
    {
        explored = false;
        costLowerBound = 0;
        filterableWork = FilterableWork.none();
        winners.resetLowerBounds();
    }

    @Override
    public String toString()
    {
        return "G" + id + "{logical=" + logicalExpressions + ", physical=" + physicalExpressions + "}";
    }
}
