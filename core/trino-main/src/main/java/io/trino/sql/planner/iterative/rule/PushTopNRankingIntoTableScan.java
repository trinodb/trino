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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.metadata.Metadata;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNRankingNode;

import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SystemSessionProperties.isAllowPushdownIntoConnectors;
import static io.trino.matching.Capture.newCapture;
import static io.trino.sql.planner.plan.Patterns.source;
import static io.trino.sql.planner.plan.Patterns.tableScan;
import static io.trino.sql.planner.plan.Patterns.topNRanking;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.ROW_NUMBER;
import static java.util.Objects.requireNonNull;

public class PushTopNRankingIntoTableScan
        implements Rule<TopNRankingNode>
{
    private static final Capture<TableScanNode> TABLE_SCAN = newCapture();
    private static final Pattern<TopNRankingNode> PATTERN = topNRanking()
            .with(source().matching(tableScan().capturedAs(TABLE_SCAN)));
    private static final String RANKING_COLUMN = "_trino_row_number";

    private final Metadata metadata;

    public PushTopNRankingIntoTableScan(Metadata metadata)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
    }

    @Override
    public Pattern<TopNRankingNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public boolean isEnabled(Session session)
    {
        return isAllowPushdownIntoConnectors(session);
    }

    @Override
    public Result apply(TopNRankingNode ranking, Captures captures, Context context)
    {
        TableScanNode scan = captures.get(TABLE_SCAN);
        if (ranking.getRankingType() != ROW_NUMBER || ranking.isPartial() || ranking.getPartitionBy().isEmpty() ||
                scan.isUpdateTarget() || scan.getEnforcedConstraint().isNone() || scan.getUseConnectorNodePartitioning().isPresent()) {
            return Result.empty();
        }

        Map<String, ColumnHandle> assignments = scan.getAssignments().entrySet().stream()
                .collect(toImmutableMap(entry -> entry.getKey().name(), Map.Entry::getValue));
        return metadata.applyTopNRanking(
                        context.getSession(),
                        scan.getTable(),
                        ranking.getPartitionBy().stream().map(Symbol::name).toList(),
                        ranking.getOrderingScheme().toSortItems(),
                        ranking.getMaxRankingPerPartition(),
                        assignments,
                        RANKING_COLUMN)
                .map(handle -> {
                    ColumnHandle rankingColumn = metadata.getColumnHandles(context.getSession(), handle).get(RANKING_COLUMN);
                    return Result.ofPlanNode(new TableScanNode(
                            context.getIdAllocator().getNextId(),
                            handle,
                            ranking.getOutputSymbols(),
                            ImmutableMap.<Symbol, ColumnHandle>builder()
                                    .putAll(scan.getAssignments())
                                    .put(ranking.getRankingSymbol(), rankingColumn)
                                    .buildOrThrow(),
                            TupleDomain.all(),
                            Optional.empty(),
                            false,
                            Optional.empty()));
                })
                .orElseGet(Result::empty);
    }
}
