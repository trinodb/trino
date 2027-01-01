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
package io.trino.sql.planner.v2.cascades.operator;

import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.TopNRankingNode.RankingType;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Sorted;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Keeps the rows of each partition that are ranked first, and adds their rank.
 * <p>
 * A partial step does this for the rows that each driver happens to have, and does not add the rank. All that the final step
 * keeps are among them, wherever the rows of a partition are.
 *
 * @param partitionBy the symbols whose values make up a partition. Without any, all rows are in the same one.
 * @param ranking the symbol for the rank
 * @param maxRanking the highest rank to keep
 */
public record LogicalTopNRanking(IntImmutableList partitionBy, Sorted ordering, RankingType rankingType, int ranking, int maxRanking, boolean partial)
        implements LogicalOperator
{
    public LogicalTopNRanking
    {
        requireNonNull(partitionBy, "partitionBy is null");
        requireNonNull(ordering, "ordering is null");
        requireNonNull(rankingType, "rankingType is null");
        checkArgument(maxRanking > 0, "maxRanking is not positive: %s", maxRanking);
    }

    public static LogicalTopNRanking from(TopNRankingNode node, SymbolTable symbols)
    {
        return new LogicalTopNRanking(
                symbols.ids(node.getPartitionBy()),
                OrderingSpec.from(node.getOrderingScheme(), symbols),
                node.getRankingType(),
                symbols.id(node.getRankingSymbol()),
                node.getMaxRankingPerPartition(),
                node.isPartial());
    }

    public LogicalTopNRanking partialStep()
    {
        return new LogicalTopNRanking(partitionBy, ordering, rankingType, ranking, maxRanking, true);
    }
}
