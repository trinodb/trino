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
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static io.trino.tests.tpc.TpcSqlTestRunner.createHiveTpcQueryRunner;

final class TestTpchQueries
        extends AbstractTestQueryFramework
{
    private static final List<String> TABLES = List.of(
            "nation",
            "region",
            "part",
            "supplier",
            "partsupp",
            "customer",
            "orders",
            "lineitem");

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return createHiveTpcQueryRunner(
                "tpch",
                new TpchPlugin(),
                "tpch",
                ImmutableMap.of("tpch.column-naming", "STANDARD", "tpch.double-type-mapping", "DECIMAL"),
                TABLES);
    }

    @ParameterizedTest
    @MethodSource("queries")
    void testQuery(String queryId)
            throws IOException
    {
        TpcSqlTestRunner.run(getQueryRunner(), "hive_tpch/q" + queryId);
    }

    private static Stream<String> queries()
    {
        return IntStream.rangeClosed(1, 22)
                .mapToObj(query -> "%02d".formatted(query));
    }
}
