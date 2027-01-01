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

import io.trino.sql.ir.Expression;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;

import static java.util.Objects.requireNonNull;

/**
 * A conjunct that is not an equality between two symbols. It is evaluated by the first join that has
 * all of its relations.
 *
 * @param relations the numbers of the relations that have to be joined, as a bit set. There can be more
 *         than the ones that the symbols belong to.
 */
record JoinPredicate(Expression expression, SymbolSet symbols, long relations)
{
    JoinPredicate
    {
        requireNonNull(expression, "expression is null");
        requireNonNull(symbols, "symbols is null");
    }
}
