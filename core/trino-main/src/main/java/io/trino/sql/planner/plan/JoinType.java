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
package io.trino.sql.planner.plan;

public enum JoinType
{
    INNER("InnerJoin"),
    LEFT("LeftJoin"),
    RIGHT("RightJoin"),
    FULL("FullJoin"),
    LEFT_SEMI("LeftSemiJoin"), // Each left row with at least one match, once
    LEFT_ANTI("LeftAntiJoin"), // Each left row with no match, once
    RIGHT_SEMI("RightSemiJoin"), // Each right row with at least one match, once
    RIGHT_ANTI("RightAntiJoin"), // Each right row with no match, once
    LEFT_MARK("LeftMarkJoin"), // Each left row once, with the right columns of one of its matches, or nulls without one
    RIGHT_MARK("RightMarkJoin"); // Each right row once, with the left columns of one of its matches, or nulls without one

    private final String joinLabel;

    JoinType(String joinLabel)
    {
        this.joinLabel = joinLabel;
    }

    public String getJoinLabel()
    {
        return joinLabel;
    }

    /**
     * Whether the join only keeps or drops the rows of one side, and never outputs a column of the other side
     */
    public boolean isSemiOrAnti()
    {
        return outputsOnlyLeft() || outputsOnlyRight();
    }

    /**
     * Whether the join outputs each row of one side once, like an outer join that preserves that side but stops at
     * the first match. Which match fills the columns of the other side is not defined, so the planner only outputs
     * columns that are the same in every match, such as a constant TRUE that marks the rows with a match.
     */
    public boolean isMark()
    {
        return this == LEFT_MARK || this == RIGHT_MARK;
    }

    /**
     * Whether every left row is output at least once
     */
    public boolean preservesLeft()
    {
        return this == LEFT || this == FULL || this == LEFT_MARK;
    }

    /**
     * Whether every right row is output at least once
     */
    public boolean preservesRight()
    {
        return this == RIGHT || this == FULL || this == RIGHT_MARK;
    }

    public boolean outputsOnlyLeft()
    {
        return this == LEFT_SEMI || this == LEFT_ANTI;
    }

    public boolean outputsOnlyRight()
    {
        return this == RIGHT_SEMI || this == RIGHT_ANTI;
    }

    /**
     * Whether the output depends on which right rows were matched by any left row. Every left row
     * that can match a right row must then reach the one task holding that right row.
     */
    public boolean tracksRightMatches()
    {
        return this == RIGHT || this == FULL || this == RIGHT_MARK || outputsOnlyRight();
    }
}
