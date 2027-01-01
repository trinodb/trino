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

/**
 * Bindings that a subquery runs for on its own, so that the outer query is joined with its result in the end. Several parts
 * of the subquery can use the bindings. Neumann and Kemper call them the domain of the dependent join.
 */
sealed interface BindingDomain
        extends SubqueryBindings
        permits DistinctBindings, SubqueryKeys
{
    /**
     * Returns whether a subquery can use its own columns in place of the bindings, if it requires that they are equal.
     * They contain bindings that the outer query does not have, and cannot tell equal values apart.
     */
    boolean isReplaceable();

    /**
     * Returns whether the subquery finds the rows of a binding by an equality, so that an equality also joins them with the
     * outer query. Otherwise a null is a value like any other, which the subquery runs for and can return rows for.
     */
    boolean isMatchedByEquality();

    /**
     * Returns how a join finds the rows with the same value in one of the {@link #columns()}.
     */
    KeyMatch keyMatch(int column);

    enum KeyMatch
    {
        /**
         * The rows have the same value if they have the same values in the other columns.
         */
        DETERMINED,
        /**
         * The value is always true on the side of the subquery.
         */
        CONDITION,
        /**
         * The values are equal, and not null.
         */
        EQUAL,
        /**
         * The values are equal, or both null.
         */
        IDENTICAL,
    }
}
