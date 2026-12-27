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

package io.trino.sql.planner;

import com.google.common.collect.ImmutableMap;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.tpch.TpchTable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

import static com.google.common.collect.ImmutableList.toImmutableList;

/**
 * This class tests cost-based optimization rules. It contains unmodified TPC-H queries.
 * This class is using Iceberg connector unpartitioned TPC-H tables.
 */
public class TestTpchCostBasedPlan
        extends BaseCostBasedPlanTest
{
    public TestTpchCostBasedPlan()
    {
        super("tpch_sf1000_parquet", false);
    }

    @ParameterizedTest
    @MethodSource("getQueryResourcePaths")
    public void testV2AcceptsEveryFragment(String queryResourcePath)
    {
        Map<PlanFragmentId, String> declines = switch (queryResourcePath) {
            // Filtered NOT EXISTS right join whose build aggregation lost the local exchange above it: V2 splits a filtered build per stream only for a one-key inner join
            case "/sql/trino/tpch/q21.sql" -> ImmutableMap.of(new PlanFragmentId("2"), "Single stream required above exchange");
            default -> ImmutableMap.of();
        };
        assertV2AcceptsEveryFragment(queryResourcePath, declines);
    }

    @Override
    protected List<String> getTableNames()
    {
        return TpchTable.getTables().stream()
                .map(TpchTable::getTableName)
                .collect(toImmutableList());
    }

    @Override
    protected String getTableResourceDirectory()
    {
        return "iceberg/tpch/sf1000/unpartitioned/";
    }

    @Override
    protected String getTableTargetDirectory()
    {
        return "iceberg-tpch-sf1000-parquet/";
    }

    @Override
    protected List<String> getQueryResourcePaths()
    {
        return TPCH_SQL_FILES;
    }

    static void main()
    {
        new TestTpchCostBasedPlan().generate();
    }
}
