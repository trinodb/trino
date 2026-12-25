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
package io.trino.tests.tpc;

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.plugin.tpcds.TpcdsPlugin;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static io.trino.SystemSessionProperties.SHARE_COMMON_FRAGMENTS;
import static io.trino.tests.tpc.TpcSqlTestRunner.createHiveTpcQueryRunner;
import static io.trino.tests.tpc.TpcSqlTestRunner.readStatements;
import static org.assertj.core.api.Assertions.assertThat;

final class TestTpcdsQueries
        extends AbstractTestQueryFramework
{
    private static final List<String> TABLES = List.of(
            "call_center",
            "catalog_page",
            "catalog_returns",
            "catalog_sales",
            "customer",
            "customer_address",
            "customer_demographics",
            "date_dim",
            "household_demographics",
            "income_band",
            "inventory",
            "item",
            "promotion",
            "reason",
            "ship_mode",
            "store",
            "store_returns",
            "store_sales",
            "time_dim",
            "warehouse",
            "web_page",
            "web_returns",
            "web_sales",
            "web_site");

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return createHiveTpcQueryRunner("tpcds", new TpcdsPlugin(), "tpcds", ImmutableMap.of(), TABLES);
    }

    @ParameterizedTest
    @MethodSource("queries")
    void testQuery(String queryId)
            throws IOException
    {
        TpcSqlTestRunner.run(getQueryRunner(), "tpcds/q" + queryId);
    }

    // queries with common table expressions that read each other, or that are read several times
    @ParameterizedTest
    @ValueSource(strings = {"14_1", "23_1", "47", "64"})
    void testQueryWithSharedFragments(String queryId)
            throws IOException
    {
        Session session = Session.builder(getSession())
                .setSystemProperty(SHARE_COMMON_FRAGMENTS, "true")
                .build();
        String testCase = "tpcds/q" + queryId;
        assertThat((String) computeScalar(session, "EXPLAIN " + readStatements(testCase).getLast())).contains("Output consumers: ");
        TpcSqlTestRunner.run(getQueryRunner(), session, testCase);
    }

    private static Stream<String> queries()
    {
        Set<Integer> queriesWithVariants = Set.of(14, 23, 24, 39);
        return Stream.concat(
                        IntStream.rangeClosed(1, 99)
                                .filter(query -> !queriesWithVariants.contains(query))
                                .mapToObj(query -> "%02d".formatted(query)),
                        Stream.of("14_1", "14_2", "23_1", "23_2", "24_1", "24_2", "39_1", "39_2"))
                .sorted();
    }
}
