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
package io.trino.plugin.iceberg;

import com.google.inject.Key;
import io.trino.Session;
import io.trino.blob.cache.local.LocalBlobCachePlugin;
import io.trino.cache.CacheManagerRegistry;
import io.trino.spiller.SpillerStats;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tpch.TpchTable.ORDERS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Spill and the file system cache of a server that only has {@code node.local-storage-path}.
 */
final class TestIcebergLocalStorage
        extends AbstractTestQueryFramework
{
    private Path directory;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        directory = Files.createTempDirectory("local-storage");
        closeAfterClass(() -> deleteRecursively(directory, ALLOW_INSECURE));
        return IcebergQueryRunner.builder()
                .addExtraProperty("node.local-storage-path", directory.toString())
                .addExtraProperty("spiller-max-used-space-threshold", "1.0")
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .addIcebergProperty("fs.cache.enabled", "true")
                .withPlugin(new LocalBlobCachePlugin())
                .setAdditionalSetup(queryRunner -> ((DistributedQueryRunner) queryRunner).getCoordinator()
                        .getInstance(Key.get(CacheManagerRegistry.class))
                        .loadCacheManagers())
                .setInitialTables(ORDERS)
                // The directories of the cache belong to one server
                .setWorkerCount(0)
                .build();
    }

    @Test
    void testSpillAndCacheUseLocalStorage()
            throws IOException
    {
        // The groups take more memory than the query may use
        Session session = Session.builder(getSession())
                .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "16MB")
                .setSystemProperty(TASK_CONCURRENCY, "2")
                .build();
        @Language("SQL") String sql =
                """
                SELECT count(comment)
                FROM (
                    SELECT max(comment) comment
                    FROM orders CROSS JOIN UNNEST(sequence(1, 20)) t(copy)
                    GROUP BY orderkey, copy)
                """;
        assertQueryFails(Session.builder(session).setSystemProperty(SPILL_ENABLED, "false").build(), sql, "Query exceeded per-node memory limit of 16MB.*");

        SpillerStats spillerStats = getDistributedQueryRunner().getCoordinator().getInstance(Key.get(SpillerStats.class));
        long spilledBytes = spillerStats.getTotalSpilledBytes();
        assertQuery(session, sql, "VALUES 300000");
        assertThat(spillerStats.getTotalSpilledBytes()).isGreaterThan(spilledBytes);
        // Spill files can be deleted after the client has the result
        assertEventually(() -> assertThat(directory.resolve("spill")).isEmptyDirectory());
        try (Stream<Path> files = Files.walk(directory.resolve("cache/v1/data"))) {
            assertThat(files.filter(Files::isRegularFile)).isNotEmpty();
        }
    }
}
