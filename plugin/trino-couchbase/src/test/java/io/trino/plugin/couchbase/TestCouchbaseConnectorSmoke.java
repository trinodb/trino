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
package io.trino.plugin.couchbase;

import com.couchbase.client.java.Bucket;
import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.json.JsonObject;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.testcontainers.couchbase.BucketDefinition;
import org.testcontainers.couchbase.CouchbaseContainer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestCouchbaseConnectorSmoke
        extends AbstractTestQueryFramework
{
    private static final String BUCKET = "test";
    private static final String SCOPE = "_default";

    private CouchbaseContainer container;
    private Path schemaFolder;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        container = new CouchbaseContainer("couchbase/server:community-7.6.2")
                .withCredentials("admin", "password")
                .withBucket(new BucketDefinition(BUCKET))
                .withStartupTimeout(Duration.ofMinutes(5));
        container.start();

        try (Cluster cluster = Cluster.connect(container.getConnectionString(), container.getUsername(), container.getPassword())) {
            Bucket bucket = cluster.bucket(BUCKET);
            bucket.waitUntilReady(Duration.ofMinutes(1));
            bucket.collections().createCollection(SCOPE, "people");
            var people = bucket.scope(SCOPE).collection("people");
            people.upsert("1", JsonObject.create().put("name", "alice").put("age", 30).put("score", 1.5).put("active", true));
            people.upsert("2", JsonObject.create().put("name", "bob").put("age", 40).put("score", 2.5).put("active", false));
            people.upsert("3", JsonObject.create().put("name", "carol").put("tags", JsonObject.create().put("a", 1)));
            createPrimaryIndex(cluster);
        }

        schemaFolder = Files.createTempDirectory("couchbase-schema");
        Files.writeString(schemaFolder.resolve("people.json"),
                """
                {"columns": [
                    {"name": "name", "type": "varchar"},
                    {"name": "age", "type": "bigint"},
                    {"name": "score", "type": "double"},
                    {"name": "active", "type": "boolean"},
                    {"name": "tags", "type": "varchar"}]}
                """);

        QueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder()
                        .setCatalog("couchbase")
                        .setSchema(SCOPE)
                        .build())
                .build();
        queryRunner.installPlugin(new CouchbasePlugin());
        queryRunner.createCatalog("couchbase", "couchbase", Map.of(
                "couchbase.cluster", container.getConnectionString(),
                "couchbase.username", container.getUsername(),
                "couchbase.password", container.getPassword(),
                "couchbase.bucket", BUCKET,
                "couchbase.scope", SCOPE,
                "couchbase.schema-folder", schemaFolder.toString(),
                "couchbase.page-size", "2"));
        return queryRunner;
    }

    // a freshly created collection is visible to the query service only after a short delay
    private static void createPrimaryIndex(Cluster cluster)
            throws InterruptedException
    {
        long deadline = System.nanoTime() + Duration.ofMinutes(1).toNanos();
        while (true) {
            try {
                cluster.query("CREATE PRIMARY INDEX ON `%s`.`%s`.`people`".formatted(BUCKET, SCOPE));
                return;
            }
            catch (RuntimeException e) {
                if (System.nanoTime() > deadline) {
                    throw e;
                }
                Thread.sleep(500);
            }
        }
    }

    @AfterAll
    void tearDown()
    {
        if (container != null) {
            container.stop();
        }
    }

    @Test
    void testShowTables()
    {
        assertQuery("SHOW TABLES", "VALUES 'people'");
    }

    @Test
    void testDescribe()
    {
        assertQuery(
                "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'people'",
                "VALUES ('name', 'varchar'), ('age', 'bigint'), ('score', 'double'), ('active', 'boolean'), ('tags', 'varchar')");
    }

    @Test
    void testSelect()
    {
        // page-size is 2, so this spans multiple pages
        assertQuery(
                "SELECT name, age, score, active FROM people WHERE name IN ('alice', 'bob')",
                "VALUES ('alice', 30, 1.5, true), ('bob', 40, 2.5, false)");
        assertQuery("SELECT name FROM people WHERE age IS NULL", "VALUES 'carol'");
        assertQuery("SELECT tags FROM people WHERE name = 'carol'", "VALUES '{\"a\":1}'");
    }

    @Test
    void testCount()
    {
        assertQuery("SELECT count(*) FROM people", "VALUES 3");
    }
}
