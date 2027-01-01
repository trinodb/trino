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

import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.sql.planner.Symbol;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * How many rows a group is expected to produce, and what they look like. This only affects which plan looks cheapest,
 * so a better estimate may replace it at any time.
 *
 * @param stats estimated row count and column statistics. The row count is never unknown.
 * @param confidence how reliable the row count is
 * @param guessedSelectivity the estimated rows as a fraction of the most rows there can be if every guess was
 *         wrong, such as one about a predicate, about how many rows of a semi join have a match, or about the
 *         number of groups. This is 1 without a guess. The guesses are good enough to compare plans, but not to
 *         rely on the result being small.
 * @param outputSizeInBytes estimated size of all output rows
 */
public record RowEstimate(PlanNodeStatsEstimate stats, StatsConfidence confidence, double guessedSelectivity, double outputSizeInBytes)
{
    public RowEstimate
    {
        requireNonNull(stats, "stats is null");
        requireNonNull(confidence, "confidence is null");
        checkArgument(!stats.isOutputRowCountUnknown(), "row count is unknown");
        checkArgument(guessedSelectivity > 0 && guessedSelectivity <= 1, "guessedSelectivity must be between 0 and 1: %s", guessedSelectivity);
        checkArgument(outputSizeInBytes >= 0, "outputSizeInBytes is negative or unknown");
    }

    /**
     * Returns an estimate for rows that have the given columns.
     */
    public static RowEstimate of(PlanNodeStatsEstimate stats, StatsConfidence confidence, double guessedSelectivity, List<Symbol> outputSymbols)
    {
        return new RowEstimate(stats, confidence, guessedSelectivity, stats.getOutputSizeInBytes(outputSymbols));
    }

    public double outputRowCount()
    {
        return stats.getOutputRowCount();
    }

    /**
     * Returns the size of all output rows if the predicates that nothing is known about keep every row.
     */
    public double maxOutputSizeInBytes()
    {
        return outputSizeInBytes / guessedSelectivity;
    }
}
