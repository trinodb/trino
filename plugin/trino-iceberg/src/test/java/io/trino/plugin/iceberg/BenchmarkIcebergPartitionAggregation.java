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

import io.trino.Session;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import static io.trino.SystemSessionProperties.ALLOW_PUSHDOWN_INTO_CONNECTORS;
import static io.trino.jmh.Benchmarks.benchmark;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.openjdk.jmh.annotations.Mode.AverageTime;

@State(Scope.Benchmark)
@OutputTimeUnit(MILLISECONDS)
@BenchmarkMode(AverageTime)
@Fork(1)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
public class BenchmarkIcebergPartitionAggregation
{
    @Param({"100", "10000"})
    private int partitions = 100;

    @Param("1000")
    private int rowsPerPartition = 1000;

    @Param({"true", "false"})
    private boolean pushdown = true;

    private QueryRunner queryRunner;
    private Session session;

    @Setup
    public void setUp()
            throws Exception
    {
        queryRunner = IcebergQueryRunner.builder()
                .addIcebergProperty("iceberg.max-partitions-per-writer", String.valueOf(partitions))
                .build();
        session = Session.builder(queryRunner.getDefaultSession())
                .setSystemProperty(ALLOW_PUSHDOWN_INTO_CONNECTORS, String.valueOf(pushdown))
                .build();
        queryRunner.execute(
                """
                CREATE TABLE test_table WITH (partitioning = ARRAY['p', 'q']) AS
                SELECT p, CAST(p %% 10 AS varchar) q, r
                FROM UNNEST(sequence(1, %s)) t(p), UNNEST(sequence(1, %s)) u(r)
                """.formatted(partitions, rowsPerPartition));
    }

    @TearDown
    public void tearDown()
    {
        queryRunner.close();
        queryRunner = null;
    }

    @Benchmark
    public MaterializedResult minMax()
    {
        return queryRunner.execute(session, "SELECT min(p), max(p) FROM test_table");
    }

    @Benchmark
    public MaterializedResult countDistinct()
    {
        return queryRunner.execute(session, "SELECT count(DISTINCT p) FROM test_table");
    }

    @Benchmark
    public MaterializedResult distinct()
    {
        return queryRunner.execute(session, "SELECT DISTINCT p FROM test_table");
    }

    @Benchmark
    public MaterializedResult groupBy()
    {
        return queryRunner.execute(session, "SELECT q, max(p) FROM test_table GROUP BY q");
    }

    @Benchmark
    public MaterializedResult filtered()
    {
        return queryRunner.execute(session, "SELECT max(p) FROM test_table WHERE q = '1'");
    }

    @Test
    public void verify()
            throws Exception
    {
        for (boolean pushdown : new boolean[] {true, false}) {
            BenchmarkIcebergPartitionAggregation benchmark = new BenchmarkIcebergPartitionAggregation();
            benchmark.pushdown = pushdown;
            benchmark.setUp();
            try {
                assertThat(benchmark.minMax().getMaterializedRows().getFirst().getFields()).containsExactly(1L, 100L);
                assertThat(benchmark.countDistinct().getOnlyValue()).isEqualTo(100L);
                assertThat(benchmark.distinct().getRowCount()).isEqualTo(100);
                assertThat(benchmark.groupBy().getRowCount()).isEqualTo(10);
                assertThat(benchmark.filtered().getOnlyValue()).isEqualTo(91L);
            }
            finally {
                benchmark.tearDown();
            }
        }
    }

    static void main()
            throws Exception
    {
        benchmark(BenchmarkIcebergPartitionAggregation.class).run();
    }
}
