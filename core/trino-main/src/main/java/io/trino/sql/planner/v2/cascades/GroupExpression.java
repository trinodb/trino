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

import io.trino.sql.planner.v2.cascades.operator.Operator;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * An operator whose inputs are groups. It stands for every plan that applies the operator to one
 * plan from each input group.
 */
public final class GroupExpression
{
    /**
     * The number of rules that an expression can keep track of, one in each bit of a {@code long}. A search has many
     * expressions and looks at this often, so it is not a larger set.
     */
    public static final int MAX_RULES = Long.SIZE;

    private final Operator operator;
    // replaced only when an input group is merged into another one
    private IntImmutableList inputGroups;
    private boolean explored;
    // a bit for each rule, by its index
    private long appliedRules;

    GroupExpression(Operator operator, IntImmutableList inputGroups)
    {
        this.operator = requireNonNull(operator, "operator is null");
        this.inputGroups = requireNonNull(inputGroups, "inputGroups is null");
    }

    public Operator operator()
    {
        return operator;
    }

    public IntImmutableList inputGroups()
    {
        return inputGroups;
    }

    boolean matches(Operator otherOperator, IntImmutableList otherInputGroups)
    {
        return inputGroups.equals(otherInputGroups) && operator.equals(otherOperator);
    }

    void setInputGroups(IntImmutableList inputGroups)
    {
        this.inputGroups = requireNonNull(inputGroups, "inputGroups is null");
    }

    /**
     * Returns whether the exploration of this expression has at least been started.
     */
    boolean isExplored()
    {
        return explored;
    }

    void setExplored()
    {
        explored = true;
    }

    void setUnexplored()
    {
        explored = false;
    }

    /**
     * Records that a rule is being applied to this expression.
     *
     * @param ruleIndex the position of the rule in the rule set, below {@link #MAX_RULES}
     * @return whether this is the first time
     */
    boolean markRuleApplied(int ruleIndex)
    {
        checkArgument(ruleIndex >= 0 && ruleIndex < MAX_RULES, "invalid rule index: %s", ruleIndex);
        long mask = 1L << ruleIndex;
        boolean first = (appliedRules & mask) == 0;
        appliedRules |= mask;
        return first;
    }

    @Override
    public String toString()
    {
        StringBuilder result = new StringBuilder(operator.toString());
        inputGroups.forEach(inputGroup -> result.append(" G").append(inputGroup));
        return result.toString();
    }
}
