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

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.v2.cascades.property.SymbolEquivalences;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * Relations that are connected by joins, and what has to be respected when they are joined in another
 * order.
 *
 * @param groups the memo group of each relation
 * @param equalities the symbols that the clauses of inner joins and filters require to be equal. Those of
 *         the same relation are already equal.
 * @param predicates all other conjuncts of inner joins and filters. Each one needs at least two relations.
 * @param nonInnerJoins the outer joins and semi joins
 * @param queryOrder the joins in the order of the query, starting at the bottom
 * @param outputSymbols the symbols that are needed above the island
 * @param repeatableRelations the relations that only read a table, and return the same rows when they are read again
 */
record JoinIsland(
        IntImmutableList groups,
        SymbolEquivalences equalities,
        List<JoinPredicate> predicates,
        List<NonInnerJoin> nonInnerJoins,
        List<JoinPair> queryOrder,
        SymbolSet outputSymbols,
        long repeatableRelations)
{
    JoinIsland
    {
        requireNonNull(groups, "groups is null");
        requireNonNull(equalities, "equalities is null");
        predicates = ImmutableList.copyOf(predicates);
        nonInnerJoins = ImmutableList.copyOf(nonInnerJoins);
        queryOrder = ImmutableList.copyOf(queryOrder);
        requireNonNull(outputSymbols, "outputSymbols is null");
    }
}
