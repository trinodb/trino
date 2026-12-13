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

import io.trino.plugin.hive.TestingHivePlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

public class TestTpchQueries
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
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder()
                        .setCatalog("hive")
                        .setSchema("tpch")
                        .build())
                .setWorkerCount(1)
                .build();
        try {
            Path hiveDataDir = queryRunner.getCoordinator().getBaseDataDir().resolve("hive_data");
            queryRunner.installPlugin(new TestingHivePlugin(hiveDataDir));
            queryRunner.createCatalog("hive", "hive");

            queryRunner.installPlugin(new TpchPlugin());
            queryRunner.createCatalog("tpch", "tpch", Map.of(
                    "tpch.column-naming", "STANDARD",
                    "tpch.double-type-mapping", "DECIMAL"));

            queryRunner.execute("CREATE SCHEMA hive.tpch");
            try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                List<? extends Future<?>> futures = TABLES.stream()
                        .map(table -> executor.submit(() ->
                                queryRunner.execute("CREATE TABLE hive.tpch.%1$s WITH (format = 'PARQUET') AS SELECT * FROM tpch.sf1.%1$s".formatted(table))))
                        .toList();
                for (Future<?> future : futures) {
                    future.get();
                }
            }
            return queryRunner;
        }
        catch (Throwable e) {
            queryRunner.close();
            throw e;
        }
    }

    @ParameterizedTest
    @MethodSource("queries")
    @Execution(CONCURRENT)
    public void testQuery(String queryId)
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
