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

import it.unimi.dsi.fastutil.ints.Int2DoubleMap;
import it.unimi.dsi.fastutil.ints.Int2DoubleMaps;
import it.unimi.dsi.fastutil.ints.Int2DoubleOpenHashMap;

import java.util.OptionalDouble;

/**
 * How much work a filter on one of the symbols of a group could avoid. Such a filter runs in the scan of
 * the table that the symbol comes from, so all operators in between have fewer rows to process.
 *
 * @param cost for each symbol that is a column of a table, what the operators between the table and the
 *         output of the group cost at least
 */
public record FilterableWork(Int2DoubleMap cost)
{
    private static final FilterableWork NONE = new FilterableWork(Int2DoubleMaps.EMPTY_MAP);

    public FilterableWork
    {
        cost = Int2DoubleMaps.unmodifiable(new Int2DoubleOpenHashMap(cost));
    }

    public static FilterableWork none()
    {
        return NONE;
    }

    /**
     * Returns the cost for a symbol, or empty if a filter on it cannot run in the scan of a table.
     */
    public OptionalDouble get(int symbol)
    {
        return cost.containsKey(symbol) ? OptionalDouble.of(cost.get(symbol)) : OptionalDouble.empty();
    }

    /**
     * Combines two ways to produce the same rows. Whichever one is used, a filter avoids at least the result.
     */
    public FilterableWork min(FilterableWork other)
    {
        Int2DoubleMap least = new Int2DoubleOpenHashMap(cost.size());
        cost.int2DoubleEntrySet().forEach(entry -> other.get(entry.getIntKey())
                .ifPresent(otherCost -> least.put(entry.getIntKey(), Math.min(otherCost, entry.getDoubleValue()))));
        return new FilterableWork(least);
    }
}
