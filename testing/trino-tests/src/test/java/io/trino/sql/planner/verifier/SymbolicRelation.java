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
package io.trino.sql.planner.verifier;

import com.google.common.collect.ImmutableList;
import com.microsoft.z3.BoolExpr;
import io.trino.sql.planner.Symbol;

import java.util.List;
import java.util.Map;

/**
 * All possible results of a plan node, as a bag of rows. Each row may be there or not.
 *
 * @param fails whether the query fails before it returns the rows
 */
record SymbolicRelation(List<Row> rows, BoolExpr fails)
{
    SymbolicRelation
    {
        rows = ImmutableList.copyOf(rows);
    }

    /**
     * @param present whether the result has this row
     */
    record Row(BoolExpr present, Map<Symbol, SymbolicValue> values)
    {
        SymbolicValue get(Symbol symbol)
        {
            SymbolicValue value = values.get(symbol);
            if (value == null) {
                throw new IllegalArgumentException("Row has no column %s: %s".formatted(symbol, values.keySet()));
            }
            return value;
        }
    }

    List<BoolExpr> present()
    {
        return rows.stream().map(Row::present).toList();
    }
}
