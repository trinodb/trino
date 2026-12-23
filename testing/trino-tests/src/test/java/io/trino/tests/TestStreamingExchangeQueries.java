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
import com.google.inject.Key;
import io.trino.Session;
import io.trino.operator.DirectExchangeClientFactory;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.plugin.hive.TestingHivePlugin;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.tests.tpch.TpchQueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.file.Path;

import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.SCALE_WRITERS;
import static io.trino.execution.v2.V2SessionProperties.V2_CONTROL_PLANE_ENABLED;
import static io.trino.execution.v2.V2SessionProperties.V2_CONTROL_PLANE_STRICT;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs distributed queries whose exchanges stream pages with credit over HTTP/2 between the nodes.
 */
public class TestStreamingExchangeQueries
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        DistributedQueryRunner queryRunner = TpchQueryRunner.builder()
                .addExtraProperty("exchange.protocol", "STREAM")
                // the tasks of V2 serve their streams as well, but run only for the queries that ask for V2
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .amendSession(session -> session.setSystemProperty(V2_EXECUTION_ENABLED, "false"))
                .build();
        Path hiveDataDir = queryRunner.getCoordinator().getBaseDataDir().resolve("hive_data");
        queryRunner.installPlugin(new TestingHivePlugin(hiveDataDir));
        queryRunner.createCatalog("hive", "hive");
        queryRunner.execute("CREATE SCHEMA hive.test");
        // the V2 control plane does not place tasks by connector partitioning yet
        queryRunner.createCatalog("tpch_unpartitioned", "tpch", ImmutableMap.of("tpch.partitioning-enabled", "false"));
        return queryRunner;
    }

    @Test
    public void testNodesStreamExchanges()
    {
        // a node that cannot stream, because its exchange HTTP client lacks HTTP/2, pulls pages instead
        for (TestingTrinoServer server : getDistributedQueryRunner().getServers()) {
            DirectExchangeClientFactory factory = (DirectExchangeClientFactory) server.getInstance(Key.get(DirectExchangeClientSupplier.class));
            assertThat(factory.isStreamingEnabled()).isTrue();
        }
    }

    @Test
    public void testPartitionedJoin()
    {
        assertQuery(
                joinSession("PARTITIONED"),
                """
                SELECT l.orderkey, sum(l.extendedprice * (1 - l.discount)) AS revenue, o.orderdate, o.shippriority
                FROM customer c
                JOIN orders o ON c.custkey = o.custkey
                JOIN lineitem l ON l.orderkey = o.orderkey
                WHERE c.mktsegment = 'BUILDING' AND o.orderdate < DATE '1995-03-15' AND l.shipdate > DATE '1995-03-15'
                GROUP BY l.orderkey, o.orderdate, o.shippriority
                """);
    }

    @Test
    public void testBroadcastJoin()
    {
        assertQuery(
                joinSession("BROADCAST"),
                "SELECT o.orderkey, c.name, c.acctbal FROM orders o JOIN customer c ON o.custkey = c.custkey WHERE o.orderkey % 7 = 0");
    }

    @Test
    public void testArbitraryDistribution()
    {
        // scaled writers receive their rows from producers that hand each page to whichever writer asks first
        Session session = Session.builder(getSession())
                .setSystemProperty(SCALE_WRITERS, "true")
                .build();
        assertUpdate(session, "CREATE TABLE hive.test.orders_copy AS SELECT * FROM orders", "SELECT count(*) FROM orders");
        assertQuery("SELECT count(*), sum(orderkey), sum(custkey) FROM hive.test.orders_copy", "SELECT count(*), sum(orderkey), sum(custkey) FROM orders");
        assertUpdate("DROP TABLE hive.test.orders_copy");
    }

    @Test
    public void testMergedOrderBy()
    {
        // a distributed sort merges the sorted streams of all its tasks
        assertQueryOrdered("SELECT orderkey, totalprice, comment FROM orders ORDER BY totalprice DESC, orderkey");
    }

    @Test
    public void testLimitClosesExchanges()
    {
        // the consumer closes its streams while the producers still have pages, and the framework checks
        // after the class that every task finished and released its memory
        assertThat(computeActual("SELECT * FROM lineitem LIMIT 10").getRowCount()).isEqualTo(10);
        assertQueryOrdered("SELECT orderkey, linenumber FROM lineitem ORDER BY orderkey, linenumber LIMIT 10");
    }

    @Test
    @Timeout(60)
    public void testV2ControlPlane()
    {
        // the control plane runs its tasks outside the task manager's tasks, and their buffers serve the streams of the
        // stages that read them; strict fails a query the control plane does not admit
        Session session = Session.builder(getSession())
                .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                .setSystemProperty(V2_CONTROL_PLANE_ENABLED, "true")
                .setSystemProperty(V2_CONTROL_PLANE_STRICT, "true")
                .build();
        assertQuery(session, "SELECT custkey % 10, count(*), sum(orderkey) FROM tpch_unpartitioned.tiny.orders GROUP BY 1", "SELECT custkey % 10, count(*), sum(orderkey) FROM orders GROUP BY custkey % 10");
    }

    private Session joinSession(String joinDistributionType)
    {
        return Session.builder(getSession())
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, joinDistributionType)
                .build();
    }
}
