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
import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.Symbol;

import java.util.List;
import java.util.Set;

import static io.trino.sql.planner.v2.analysis.Correlations.isOnlyCompared;
import static io.trino.sql.planner.v2.analysis.ValueIdentity.areEqualValuesIdentical;

/**
 * The bindings of a subquery that compares columns of its own for equality with all correlated columns, wherever it reads
 * them. It returns no rows for any other binding, so nothing has to read the outer query to find them.
 *
 * @param conditions the columns that the subquery only compares with true
 */
record SubqueryKeys(List<Symbol> columns, Set<Symbol> conditions)
        implements BindingDomain
{
    SubqueryKeys
    {
        columns = ImmutableList.copyOf(columns);
        conditions = ImmutableSet.copyOf(conditions);
    }

    static SubqueryKeys create(OuterExpressions expressions, Set<Symbol> correlation)
    {
        for (Symbol column : correlation) {
            if (!areEqualValuesIdentical(column.type()) && !isOnlyCompared(expressions.subquery(), column)) {
                throw new UnsupportedSubqueryException("Subquery can tell equal values of type " + column.type() + " apart");
            }
        }
        return new SubqueryKeys(ImmutableList.copyOf(correlation), expressions.conditions());
    }

    @Override
    public List<Symbol> correlatedColumns()
    {
        return columns;
    }

    @Override
    public BindingPlan createPlan()
    {
        throw new UnsupportedSubqueryException("Subquery has no columns that are equal to all correlated columns");
    }

    @Override
    public boolean isReplaceable()
    {
        return true;
    }

    @Override
    public boolean isMatchedByEquality()
    {
        return true;
    }

    @Override
    public KeyMatch keyMatch(int column)
    {
        return conditions.contains(columns.get(column)) ? KeyMatch.CONDITION : KeyMatch.EQUAL;
    }
}
