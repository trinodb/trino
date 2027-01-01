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
package io.trino.sql.planner.v2.cascades.rule;

import io.trino.sql.ir.Expression;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;

import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.v2.analysis.ValueIdentity.areEqualValuesIdentical;

final class JoinFilters
{
    private JoinFilters() {}

    /**
     * Returns whether the filter of a join has the same result for all rows of an input that have equal values, so that one
     * of these rows can stand for all of them. Equal values can still differ, like timestamps in two time zones.
     */
    static boolean isSameForEqualRows(LogicalJoin join, InputGroup input, SymbolTable symbols)
    {
        if (join.filter().isEmpty()) {
            return true;
        }
        Expression filter = join.filter().get();
        SymbolSet inputSymbols = symbols.referencedBy(filter).intersect(input.properties().outputSymbols());
        return isDeterministic(filter) &&
                symbols.symbols(inputSymbols).stream().allMatch(symbol -> areEqualValuesIdentical(symbol.type()));
    }
}
