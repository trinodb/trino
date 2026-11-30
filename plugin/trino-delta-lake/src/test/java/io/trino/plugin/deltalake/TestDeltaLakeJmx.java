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

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.plugin.jmx.JmxPlugin;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.testing.TestingSession.testSessionBuilder;

final class TestDeltaLakeJmx
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("jmx")
                .setSchema("current")
                .build();

        QueryRunner queryRunner = DistributedQueryRunner.builder(session).build();
        try {
            queryRunner.installPlugin(new JmxPlugin());
            queryRunner.createCatalog("jmx", "jmx");

            queryRunner.installPlugin(new DeltaLakePlugin());
            ImmutableMap<String, String> commonProperties = ImmutableMap.<String, String>builder()
                    .put("hive.metastore-cache-ttl", "10m")
                    .put("fs.s3.enabled", "true")
                    .put("s3.endpoint", "http://localhost:4566")
                    .put("s3.region", "us-east-1")
                    .put("s3.aws-access-key", "test")
                    .put("s3.aws-secret-key", "test")
                    .buildOrThrow();
            queryRunner.createCatalog(
                    "delta_thrift",
                    "delta_lake",
                    ImmutableMap.<String, String>builder()
                            .putAll(commonProperties)
                            .put("hive.metastore", "thrift")
                            .put("hive.metastore.uri", "thrift://localhost:9083")
                            .buildOrThrow());
            queryRunner.createCatalog(
                    "delta_glue",
                    "delta_lake",
                    ImmutableMap.<String, String>builder()
                            .putAll(commonProperties)
                            .put("hive.metastore", "glue")
                            .put("hive.metastore.glue.region", "us-east-1")
                            .put("hive.metastore.glue.aws-access-key", "test")
                            .put("hive.metastore.glue.aws-secret-key", "test")
                            .buildOrThrow());

            return queryRunner;
        }
        catch (Throwable e) {
            closeAllSuppress(e, queryRunner);
            throw e;
        }
    }

    @Test
    void testJmxTablesExposedByDeltaLakeConnectorBackedByThriftMetastore()
    {
        assertQuery(
                "SHOW TABLES IN jmx.current LIKE '%name=delta_thrift%'",
                """
                VALUES
                    'io.airlift.bootstrap:name=delta_thrift,type=lifecyclemanager',
                    'io.trino.filesystem.s3:name=delta_thrift,type=s3filesystemstats',
                    'io.trino.metastore.cache:name=delta_thrift,type=cachinghivemetastore',
                    'io.trino.plugin.hive.metastore.thrift:name=delta_thrift,type=thrifthivemetastore',
                    'io.trino.plugin.hive.metastore.thrift:name=delta_thrift,type=thriftmetastorestats',
                    'io.trino.plugin.base.metrics:catalog=delta_thrift,name=delta_thrift,type=fileformatdatasourcestats',
                    'trino.plugin.deltalake.metastore:catalog=delta_thrift,name=delta_thrift,type=deltalaketablemetadatascheduler',
                    'trino.plugin.deltalake.statistics:catalog=delta_thrift,name=delta_thrift,type=cachingtablestatisticsprovider',
                    'trino.plugin.deltalake.transactionlog:catalog=delta_thrift,name=delta_thrift,type=transactionlogaccess'
                """);
    }

    @Test
    void testJmxTablesExposedByDeltaLakeConnectorBackedByGlueMetastore()
    {
        assertQuery(
                "SHOW TABLES IN jmx.current LIKE '%name=delta_glue%'",
                """
                VALUES
                    'io.airlift.bootstrap:name=delta_glue,type=lifecyclemanager',
                    'io.trino.filesystem.s3:name=delta_glue,type=s3filesystemstats',
                    'io.trino.metastore.cache:name=delta_glue,type=cachinghivemetastore',
                    'io.trino.plugin.hive.metastore.glue:name=delta_glue,type=gluehivemetastore',
                    'io.trino.plugin.hive.metastore.glue:name=delta_glue,type=gluemetastorestats',
                    'io.trino.plugin.base.metrics:catalog=delta_glue,name=delta_glue,type=fileformatdatasourcestats',
                    'trino.plugin.deltalake.metastore:catalog=delta_glue,name=delta_glue,type=deltalaketablemetadatascheduler',
                    'trino.plugin.deltalake.statistics:catalog=delta_glue,name=delta_glue,type=cachingtablestatisticsprovider',
                    'trino.plugin.deltalake.transactionlog:catalog=delta_glue,name=delta_glue,type=transactionlogaccess'
                """);
    }
}
