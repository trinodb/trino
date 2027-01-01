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
package io.trino.sql.planner.v2.cascades.join;

import io.trino.sql.planner.v2.cascades.property.SymbolSet;

import java.util.List;

/**
 * Operations on sets of relations. A set is a bit mask of the numbers of its relations.
 */
final class RelationSets
{
    private RelationSets() {}

    static boolean isSubset(long relations, long other)
    {
        return (relations & ~other) == 0;
    }

    static boolean intersects(long left, long right)
    {
        return (left & right) != 0;
    }

    /**
     * Returns the relations that have any of the given symbols.
     *
     * @param relationSymbols the symbols of each relation, by its number
     */
    static long relationsWithAny(List<SymbolSet> relationSymbols, SymbolSet symbols)
    {
        long relations = 0;
        for (int relation = 0; relation < relationSymbols.size(); relation++) {
            if (relationSymbols.get(relation).intersects(symbols)) {
                relations |= 1L << relation;
            }
        }
        return relations;
    }
}
