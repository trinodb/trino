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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.execution.QueryStats;
import io.trino.operator.OperatorStats;
import io.trino.plugin.exchange.filesystem.FileSystemExchangePlugin;
import io.trino.spi.metrics.Count;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.tests.tpch.TpchQueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.SystemSessionProperties.EXCHANGE_ADAPTIVE_COMPRESSION_ENABLED;
import static io.trino.SystemSessionProperties.EXCHANGE_COMPRESSION_CODEC;
import static io.trino.SystemSessionProperties.EXCHANGE_PACKED_BLOCK_ENCODINGS_ENABLED;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static java.nio.file.Files.createTempDirectory;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPackedExchangeQueries
        extends AbstractTestQueryFramework
{
    // NONE and LZ4 compress values inside the packed block encodings, LZ4 also compresses what they leave, and ZSTD
    // compresses the page
    private static final List<String> COMPRESSION_CODECS = ImmutableList.of("NONE", "LZ4", "ZSTD");
    // The V2 sink reports its own name
    private static final Set<String> TASK_OUTPUT_TYPES = ImmutableSet.of("TaskOutputOperator", "TaskOutputSink");

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        // the cluster keeps the default block encodings; queries opt in with the session property, as in production
        Path exchangeDirectory = createTempDirectory("packed_exchange");
        closeAfterClass(() -> deleteRecursively(exchangeDirectory, ALLOW_INSECURE));
        QueryRunner queryRunner = TpchQueryRunner.builder().build();
        queryRunner.installPlugin(new FileSystemExchangePlugin());
        queryRunner.loadExchangeManager("filesystem", ImmutableMap.of("exchange.base-directories", exchangeDirectory.toString()));
        return queryRunner;
    }

    @Test
    public void testTpchQueries()
    {
        for (String compressionCodec : COMPRESSION_CODECS) {
            Session session = packedExchangeSession(true, compressionCodec);
            // Q1
            assertQuery(
                    session,
                    """
                    SELECT returnflag, linestatus, sum(quantity), sum(extendedprice), sum(extendedprice * (1 - discount)), avg(quantity), avg(discount), count(*)
                    FROM lineitem
                    WHERE shipdate <= DATE '1998-09-02'
                    GROUP BY returnflag, linestatus
                    """);
            // Q3
            assertQuery(
                    session,
                    """
                    SELECT l.orderkey, sum(l.extendedprice * (1 - l.discount)) AS revenue, o.orderdate, o.shippriority
                    FROM customer c
                    JOIN orders o ON c.custkey = o.custkey
                    JOIN lineitem l ON l.orderkey = o.orderkey
                    WHERE c.mktsegment = 'BUILDING' AND o.orderdate < DATE '1995-03-15' AND l.shipdate > DATE '1995-03-15'
                    GROUP BY l.orderkey, o.orderdate, o.shippriority
                    """);
            // Q9 shape: a chain of joins, each repartitioning on a different key
            assertQuery(
                    session,
                    """
                    SELECT n.name, extract(year FROM o.orderdate), sum(l.extendedprice * (1 - l.discount))
                    FROM part p
                    JOIN lineitem l ON p.partkey = l.partkey
                    JOIN orders o ON o.orderkey = l.orderkey
                    JOIN customer c ON c.custkey = o.custkey
                    JOIN nation n ON c.nationkey = n.nationkey
                    WHERE p.name LIKE '%green%'
                    GROUP BY n.name, extract(year FROM o.orderdate)
                    """);
            // wide rows with text to the coordinator
            assertQuery(session, "SELECT orderkey, custkey, orderstatus, totalprice, orderdate, orderpriority, clerk, comment FROM orders");
            // distributed sort, merged on the coordinator
            assertQueryOrdered(session, "SELECT orderkey, totalprice, comment FROM orders ORDER BY totalprice DESC, orderkey");
            // broadcast and cross joins replicate the build side
            assertQuery(
                    Session.builder(session).setSystemProperty(JOIN_DISTRIBUTION_TYPE, "BROADCAST").build(),
                    "SELECT o.orderkey, c.name, c.acctbal FROM orders o JOIN customer c ON o.custkey = c.custkey WHERE o.orderkey % 7 = 0");
            assertQuery(session, "SELECT n.name, r.name FROM nation n CROSS JOIN region r");
        }
    }

    @Test
    public void testSerializerMetrics()
    {
        // the task output operator reports the metrics of its serializer, which count the blocks written packed
        for (String compressionCodec : COMPRESSION_CODECS) {
            assertQueryStats(
                    packedExchangeSession(true, compressionCodec),
                    "SELECT orderkey, comment FROM orders",
                    stats -> assertThat(stats.getOperatorSummaries())
                            .filteredOn(operator -> TASK_OUTPUT_TYPES.contains(operator.getOperatorType()))
                            .map(OperatorStats::getMetrics)
                            .map(metrics -> metrics.getMetrics().get("exchangeSerializerPackedBlocks"))
                            .filteredOn(Objects::nonNull)
                            .anySatisfy(packedBlocks -> assertThat(((Count<?>) packedBlocks).getTotal()).isPositive()),
                    result -> assertThat(result.getRowCount()).isEqualTo(15_000));
        }
    }

    @Test
    public void testAdaptiveCompression()
    {
        // text compresses on its way to the coordinator, and hashes, which do not compress, are sent as they are, mostly
        // without trying the compressor
        for (String compressionCodec : ImmutableList.of("LZ4", "ZSTD")) {
            Session session = Session.builder(packedExchangeSession(false, compressionCodec))
                    .setSystemProperty(EXCHANGE_ADAPTIVE_COMPRESSION_ENABLED, "true")
                    .build();
            assertQueryStats(
                    session,
                    "SELECT comment FROM orders",
                    stats -> {
                        assertThat(serializerMetric(stats, "exchangeSerializerOutputBytes")).isLessThan(serializerMetric(stats, "exchangeSerializerInputBytes") * 4 / 5);
                        assertThat(serializerMetric(stats, "exchangeSerializerSkippedBlocks")).isZero();
                    },
                    result -> assertThat(result.getRowCount()).isEqualTo(15_000));
            assertQueryStats(
                    session,
                    "SELECT sha256(to_utf8(comment)) FROM lineitem",
                    stats -> {
                        long inputBytes = serializerMetric(stats, "exchangeSerializerInputBytes");
                        assertThat(inputBytes).isPositive();
                        assertThat(serializerMetric(stats, "exchangeSerializerOutputBytes")).isGreaterThanOrEqualTo(inputBytes);
                        assertThat(serializerMetric(stats, "exchangeSerializerSkippedBlocks")).isPositive();
                    },
                    result -> assertThat(result.getRowCount()).isEqualTo(60_175));
            // with packed block encodings
            assertQuery(
                    Session.builder(packedExchangeSession(true, compressionCodec))
                            .setSystemProperty(EXCHANGE_ADAPTIVE_COMPRESSION_ENABLED, "true")
                            .build(),
                    "SELECT orderkey, custkey, orderstatus, totalprice, orderdate, comment FROM orders");
        }
    }

    @Test
    public void testTypesThroughExchanges()
    {
        assertSameResults(
                """
                SELECT custkey % 97 AS bucket,
                    count(*),
                    array_agg(name ORDER BY custkey),
                    array_agg(CAST(acctbal AS DECIMAL(38, 2)) ORDER BY custkey),
                    array_agg(CAST(custkey AS SMALLINT) ORDER BY custkey),
                    array_agg(CAST(nationkey AS TINYINT) ORDER BY custkey),
                    array_agg(CAST(acctbal AS REAL) ORDER BY custkey),
                    array_agg(acctbal > 0 ORDER BY custkey),
                    array_agg(CAST(from_unixtime(custkey) AS TIMESTAMP(9)) ORDER BY custkey),
                    array_agg(IF(custkey % 3 = 0, NULL, phone) ORDER BY custkey),
                    array_agg(json_parse('{"name":"' || name || '","nation":' || CAST(nationkey AS varchar) || '}') ORDER BY custkey)
                FROM customer
                GROUP BY custkey % 97
                """);
        // ROW(ARRAY(MAP(VARCHAR, ROW(BIGINT, DOUBLE)))) repartitioned and sent to the coordinator
        assertSameResults(
                """
                SELECT orderkey % 101 AS bucket,
                    array_agg(ROW(ARRAY[MAP(ARRAY[orderstatus, orderpriority], ARRAY[ROW(custkey, totalprice), NULL])]) ORDER BY orderkey)
                FROM orders
                GROUP BY orderkey % 101
                """);
    }

    @Test
    public void testFaultTolerantExecution()
    {
        // task retries spool exchange data, encrypted, through the exchange manager
        for (String compressionCodec : COMPRESSION_CODECS) {
            Session session = Session.builder(packedExchangeSession(true, compressionCodec))
                    .setSystemProperty(RETRY_POLICY, "TASK")
                    .build();
            assertQuery(
                    session,
                    """
                    SELECT l.orderkey, sum(l.extendedprice * (1 - l.discount)) AS revenue, o.orderdate, o.shippriority
                    FROM customer c
                    JOIN orders o ON c.custkey = o.custkey
                    JOIN lineitem l ON l.orderkey = o.orderkey
                    WHERE c.mktsegment = 'BUILDING' AND o.orderdate < DATE '1995-03-15' AND l.shipdate > DATE '1995-03-15'
                    GROUP BY l.orderkey, o.orderdate, o.shippriority
                    """);
            assertQueryOrdered(session, "SELECT orderkey, totalprice, comment FROM orders ORDER BY totalprice DESC, orderkey");
        }
    }

    private void assertSameResults(@Language("SQL") String sql)
    {
        MaterializedResult expected = computeActual(packedExchangeSession(false, "NONE"), sql);
        for (String compressionCodec : COMPRESSION_CODECS) {
            MaterializedResult actual = computeActual(packedExchangeSession(true, compressionCodec), sql);
            assertEqualsIgnoreOrder(actual.getMaterializedRows(), expected.getMaterializedRows(), "Rows for query [%s] with %s".formatted(sql, compressionCodec));
        }
    }

    private static long serializerMetric(QueryStats stats, String metric)
    {
        return stats.getOperatorSummaries().stream()
                .filter(operator -> TASK_OUTPUT_TYPES.contains(operator.getOperatorType()))
                .map(operator -> operator.getMetrics().getMetrics().get(metric))
                .filter(Objects::nonNull)
                .mapToLong(count -> ((Count<?>) count).getTotal())
                .sum();
    }

    private Session packedExchangeSession(boolean enabled, String compressionCodec)
    {
        return Session.builder(getSession())
                .setSystemProperty(EXCHANGE_PACKED_BLOCK_ENCODINGS_ENABLED, Boolean.toString(enabled))
                .setSystemProperty(EXCHANGE_COMPRESSION_CODEC, compressionCodec)
                .build();
    }
}
