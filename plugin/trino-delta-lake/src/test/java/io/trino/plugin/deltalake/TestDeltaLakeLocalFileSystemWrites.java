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
package io.trino.plugin.deltalake;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.concurrent.MoreFutures;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDeltaLakeLocalFileSystemWrites
        extends AbstractTestQueryFramework
{
    private static final List<String> SCHEMES = ImmutableList.of("file", "local");

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Path root = Files.createTempDirectory("delta-local");
        closeAfterClass(() -> deleteRecursively(root, ALLOW_INSECURE));
        QueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder().build()).build();
        // TestingDeltaLakePlugin binds its own file system for the local scheme
        queryRunner.installPlugin(new DeltaLakePlugin());
        for (String scheme : SCHEMES) {
            String catalog = "delta_" + scheme;
            queryRunner.createCatalog(catalog, "delta_lake", ImmutableMap.of(
                    "hive.metastore", "file",
                    "hive.metastore.catalog.dir", scheme + ":///" + catalog,
                    "fs.local.enabled", "true",
                    "local.location", root.toString()));
            queryRunner.execute("CREATE SCHEMA " + catalog + ".test");
        }
        return queryRunner;
    }

    @Test
    public void testInsert()
    {
        for (String scheme : SCHEMES) {
            String tableName = "delta_" + scheme + ".test.test_insert_" + randomNameSuffix();
            assertUpdate("CREATE TABLE " + tableName + " (id INTEGER)");
            assertUpdate("INSERT INTO " + tableName + " VALUES 1, 2", 2);
            assertThat(query("SELECT * FROM " + tableName)).matches("VALUES 1, 2");
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Test
    public void testListing()
    {
        for (String scheme : SCHEMES) {
            String catalog = "delta_" + scheme;
            String table = "test_listing_" + randomNameSuffix();
            assertUpdate("CREATE TABLE " + catalog + ".test." + table + " (id INTEGER)");
            assertUpdate("INSERT INTO " + catalog + ".test." + table + " VALUES 1", 1);
            assertThat(query("SHOW SCHEMAS FROM " + catalog + " LIKE 'test'")).matches("VALUES VARCHAR 'test'");
            assertThat(query("SHOW TABLES FROM " + catalog + ".test LIKE '" + table + "'")).matches("VALUES VARCHAR '" + table + "'");
            assertUpdate("CALL " + catalog + ".system.vacuum('test', '" + table + "', '7d')");
            assertUpdate("DROP TABLE " + catalog + ".test." + table);
        }
    }

    @Test
    public void testConcurrentInserts()
            throws Exception
    {
        int threads = 4;
        ExecutorService executor = newFixedThreadPool(threads);
        try {
            for (String scheme : SCHEMES) {
                String schemaName = "delta_" + scheme + ".test";
                String table = "test_concurrent_inserts_" + randomNameSuffix();
                String tableName = schemaName + "." + table;
                assertUpdate("CREATE TABLE " + tableName + " (id INTEGER)");

                CyclicBarrier barrier = new CyclicBarrier(threads);
                List<Callable<Void>> inserts = IntStream.rangeClosed(1, threads)
                        .mapToObj(id -> (Callable<Void>) () -> {
                            barrier.await(10, SECONDS);
                            getQueryRunner().execute("INSERT INTO " + tableName + " VALUES " + id);
                            return null;
                        })
                        .collect(toImmutableList());
                executor.invokeAll(inserts).forEach(MoreFutures::getDone);

                // Each insert commits its own version, so none overwrote the log entry of another
                assertThat(query("SELECT * FROM " + tableName)).matches("VALUES 1, 2, 3, 4");
                assertThat(query("SELECT max(version) FROM " + schemaName + ".\"" + table + "$history\""))
                        .matches("VALUES BIGINT '4'");
                assertUpdate("DROP TABLE " + tableName);
            }
        }
        finally {
            executor.shutdownNow();
        }
    }
}
