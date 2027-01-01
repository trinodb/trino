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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.metadata.AbstractMockMetadata;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.SortItem;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.TopNRankingNode.RankingType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.connector.SortOrder.DESC_NULLS_FIRST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.RANK;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.ROW_NUMBER;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPushTopNRankingIntoTableScan
        extends BaseRuleTest
{
    private static final ColumnHandle REGION_KEY = new MockConnectorColumnHandle("regionkey", BIGINT);
    private static final ColumnHandle NATION_KEY = new MockConnectorColumnHandle("nationkey", BIGINT);
    private static final ColumnHandle ROW_NUMBER_COLUMN = new MockConnectorColumnHandle("_trino_row_number", BIGINT);

    @Test
    public void testPushRowNumber()
    {
        TableHandle input = tester().getCurrentCatalogTableHandle("tiny", "nation");
        var metadata = new AbstractMockMetadata()
        {
            @Override
            public Optional<TableHandle> applyTopNRanking(
                    Session session,
                    TableHandle table,
                    List<String> partitionBy,
                    List<SortItem> sortItems,
                    int maxRowsPerPartition,
                    Map<String, ColumnHandle> assignments,
                    String rankingColumnName)
            {
                assertThat(table).isEqualTo(input);
                assertThat(partitionBy).containsExactly("regionkey");
                assertThat(sortItems).containsExactly(new SortItem("nationkey", DESC_NULLS_FIRST));
                assertThat(maxRowsPerPartition).isEqualTo(2);
                assertThat(assignments).isEqualTo(ImmutableMap.of("regionkey", REGION_KEY, "nationkey", NATION_KEY));
                assertThat(rankingColumnName).isEqualTo("_trino_row_number");
                return Optional.of(table);
            }

            @Override
            public Map<String, ColumnHandle> getColumnHandles(Session session, TableHandle table)
            {
                return ImmutableMap.of("_trino_row_number", ROW_NUMBER_COLUMN);
            }
        };
        tester().assertThat(new PushTopNRankingIntoTableScan(metadata))
                .on(p -> ranking(p, input, ROW_NUMBER))
                .matches(tableScan(
                        input.connectorHandle()::equals,
                        TupleDomain.all(),
                        ImmutableMap.of("row_number", ROW_NUMBER_COLUMN::equals, "regionkey", REGION_KEY::equals, "nationkey", NATION_KEY::equals)));
        tester().assertThat(new PushTopNRankingIntoTableScan(metadata))
                .on(p -> ranking(p, input, RANK))
                .doesNotFire();
    }

    @Test
    public void testConnectorWithoutRankingPushdown()
    {
        TableHandle input = tester().getCurrentCatalogTableHandle("tiny", "nation");
        tester().assertThat(new PushTopNRankingIntoTableScan(tester().getMetadata()))
                .on(p -> ranking(p, input, ROW_NUMBER))
                .doesNotFire();
    }

    private static TopNRankingNode ranking(PlanBuilder builder, TableHandle input, RankingType rankingType)
    {
        Symbol region = builder.symbol("regionkey", BIGINT);
        Symbol nation = builder.symbol("nationkey", BIGINT);
        Symbol rowNumber = builder.symbol("row_number", BIGINT);
        OrderingScheme ordering = new OrderingScheme(ImmutableList.of(nation), ImmutableMap.of(nation, DESC_NULLS_FIRST));
        return builder.topNRanking(
                new DataOrganizationSpecification(ImmutableList.of(region), Optional.of(ordering)),
                rankingType,
                2,
                rowNumber,
                builder.tableScan(input, ImmutableList.of(region, nation), ImmutableMap.of(region, REGION_KEY, nation, NATION_KEY)));
    }
}
