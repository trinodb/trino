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

/**
 * How far to trust the estimated row count of a group, from most to least reliable.
 * <p>
 * The optimizer always has a number to compare plans with, even when a connector has no
 * statistics. The confidence says when that number is only a guess, so that a choice which would be
 * disastrous if the guess is wrong, such as broadcasting a table of unknown size, can be ruled out.
 */
public enum StatsConfidence
{
    /**
     * The row count is known, not estimated.
     */
    EXACT,
    /**
     * The row count is derived from table statistics.
     */
    ESTIMATED,
    /**
     * The row count is derived from table statistics, but also from a {@code LIKE} predicate. The statistics say nothing
     * about patterns, so every one is assumed to match the same fraction of the rows.
     */
    ROUGHLY_ESTIMATED,
    /**
     * The row count is a default, because statistics are missing.
     */
    HEURISTIC_DEFAULT;

    public boolean isMoreReliableThan(StatsConfidence other)
    {
        return compareTo(other) < 0;
    }

    public StatsConfidence leastConfident(StatsConfidence other)
    {
        return isMoreReliableThan(other) ? other : this;
    }
}
