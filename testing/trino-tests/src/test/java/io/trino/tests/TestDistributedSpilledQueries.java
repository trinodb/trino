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
package io.trino.tests;

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.SystemSessionProperties;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.AbstractTestQueries;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Map;

import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.UUID.randomUUID;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDistributedSpilledQueries
        extends AbstractTestQueries
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return createSpillingQueryRunner();
    }

    @Test
    public void testSpillEnabledOnWorkersOnly(@TempDir Path spillPath)
            throws Exception
    {
        // Each node has its own default of spill_enabled, and the coordinator decides which joins can spill
        try (QueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder().setCatalog("tpch").setSchema(TINY_SCHEMA_NAME).build())
                .setWorkerCount(1)
                .addExtraProperty("spill-enabled", "true")
                .addExtraProperty("spiller-spill-path", spillPath.toString())
                .addCoordinatorProperty("spill-enabled", "false")
                .build()) {
            queryRunner.installPlugin(new TpchPlugin());
            queryRunner.createCatalog("tpch", "tpch");
            assertThat(queryRunner.execute("SELECT count(*) FROM orders JOIN customer USING (custkey)").getOnlyValue()).isEqualTo(15000L);
        }
    }

    public static QueryRunner createSpillingQueryRunner()
            throws Exception
    {
        Session defaultSession = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema(TINY_SCHEMA_NAME)
                .setSystemProperty(SystemSessionProperties.TASK_CONCURRENCY, "2")
                .setSystemProperty(SystemSessionProperties.SPILL_ENABLED, "true")
                .setSystemProperty(SystemSessionProperties.AGGREGATION_OPERATOR_UNSPILL_MEMORY_LIMIT, "128kB")
                .build();

        Map<String, String> extraProperties = ImmutableMap.<String, String>builder()
                .put("spiller-spill-path", Path.of(System.getProperty("java.io.tmpdir"), "trino", "spills", randomUUID().toString()).toString())
                .put("spiller-max-used-space-threshold", "1.0")
                .put("memory-revoking-threshold", "0.0") // revoke always
                .put("memory-revoking-target", "0.0")
                .buildOrThrow();

        QueryRunner queryRunner = DistributedQueryRunner.builder(defaultSession)
                .setWorkerCount(1)
                .setExtraProperties(extraProperties)
                .build();

        try {
            queryRunner.installPlugin(new TpchPlugin());
            queryRunner.createCatalog("tpch", "tpch");
            return queryRunner;
        }
        catch (Exception e) {
            queryRunner.close();
            throw e;
        }
    }
}
