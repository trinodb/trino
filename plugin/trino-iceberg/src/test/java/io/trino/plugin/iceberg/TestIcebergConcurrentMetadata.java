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

import io.opentelemetry.sdk.trace.data.SpanData;
import io.trino.Session;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.testing.services.junit.SequentialMethods;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.stream.IntStream;

import static io.trino.SystemSessionProperties.CONCURRENT_METADATA_ENABLED;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static java.lang.String.format;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

@SequentialMethods
public class TestIcebergConcurrentMetadata
        extends AbstractTestQueryFramework
{
    private static final int TABLE_COUNT = 12;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = IcebergQueryRunner.builder().build();
        for (int i = 0; i < TABLE_COUNT; i++) {
            String partitioning = i % 2 == 0 ? " WITH (partitioning = ARRAY['regionkey'])" : "";
            queryRunner.execute(format("CREATE TABLE t%s%s AS SELECT nationkey, regionkey, name FROM tpch.tiny.nation", i, partitioning));
        }
        // a second snapshot, so table scans load more than one manifest
        queryRunner.execute("INSERT INTO t0 SELECT nationkey + 100, regionkey, name FROM tpch.tiny.nation");
        queryRunner.execute("CREATE VIEW joined_view AS SELECT t1.nationkey, t2.name FROM t1 JOIN t2 ON t1.nationkey = t2.nationkey JOIN t3 ON t2.nationkey = t3.nationkey");
        queryRunner.execute("CREATE MATERIALIZED VIEW joined_mv AS SELECT t4.nationkey, t5.name FROM t4 JOIN t5 ON t4.nationkey = t5.nationkey");
        queryRunner.execute("REFRESH MATERIALIZED VIEW joined_mv");
        queryRunner.execute("CREATE TABLE dropped AS SELECT * FROM tpch.tiny.region");
        queryRunner.execute("CREATE VIEW broken_view AS SELECT * FROM dropped");
        queryRunner.execute("DROP TABLE dropped");
        return queryRunner;
    }

    @Test
    public void testManyTableJoin()
    {
        assertSameAsSequential("SELECT count(*), max(t0.name) FROM t0" +
                IntStream.range(1, TABLE_COUNT)
                        .mapToObj(i -> format(" JOIN t%s ON t0.nationkey = t%s.nationkey", i, i))
                        .collect(joining()));
    }

    @Test
    public void testSelfJoinsShareSnapshot()
    {
        // every scan has a predicate of its own, so the statistics of each scan are loaded from the same snapshot concurrently
        String sql = "SELECT count(*) FROM " +
                IntStream.range(0, TABLE_COUNT)
                        .mapToObj(i -> "t0 s" + i)
                        .collect(joining(", ")) +
                " WHERE " +
                IntStream.range(0, TABLE_COUNT)
                        .mapToObj(i -> format("s%s.nationkey = %s", i, i))
                        .collect(joining(" AND "));
        assertSameAsSequential(sql);

        computeActual(session(true), sql);
        assertThat(spanCount("ConcurrentConnectorMetadata.getTableStatistics")).isEqualTo(TABLE_COUNT);
    }

    @Test
    public void testViewAndMaterializedView()
    {
        assertSameAsSequential("SELECT count(*) FROM joined_view v JOIN joined_mv m ON v.nationkey = m.nationkey JOIN t6 ON t6.nationkey = m.nationkey");
    }

    @Test
    public void testErrorsMatchSequential()
    {
        assertSameFailure("SELECT * FROM t0 JOIN missing ON t0.nationkey = missing.nationkey JOIN t1 ON t0.nationkey = t1.nationkey");
        assertSameFailure("SELECT * FROM t0 JOIN t1 ON t0.nationkey = t1.nationkey JOIN broken_view ON true");
        assertSameFailure("SELECT * FROM t0 JOIN missing_schema.t1 ON true JOIN missing_catalog.tpch.t1 ON true");
    }

    @Test
    public void testConnectorCallsAreConcurrent()
    {
        String sql = "SELECT count(*) FROM t0" +
                IntStream.range(1, TABLE_COUNT)
                        .mapToObj(i -> format(" JOIN t%s ON t0.nationkey = t%s.nationkey", i, i))
                        .collect(joining());

        computeActual(session(false), sql);
        assertThat(spanCount("ConcurrentConnectorMetadata.")).isZero();

        computeActual(session(true), sql);
        assertThat(spanCount("ConcurrentConnectorMetadata.getTableHandle")).isEqualTo(TABLE_COUNT);
        assertThat(spanCount("ConcurrentConnectorMetadata.getTableStatistics")).isEqualTo(TABLE_COUNT);
    }

    private void assertSameAsSequential(@Language("SQL") String sql)
    {
        MaterializedResult expected = computeActual(session(false), sql);
        assertEqualsIgnoreOrder(computeActual(session(true), sql).getMaterializedRows(), expected.getMaterializedRows());
        assertThat(explain(session(true), sql)).isEqualTo(explain(session(false), sql));
    }

    private void assertSameFailure(@Language("SQL") String sql)
    {
        Throwable expected = catchThrowable(() -> computeActual(session(false), sql));
        assertThat(expected).isNotNull();
        Throwable actual = catchThrowable(() -> computeActual(session(true), sql));
        assertThat(actual).hasMessage(expected.getMessage());
    }

    private String explain(Session session, @Language("SQL") String sql)
    {
        return (String) computeActual(session, "EXPLAIN " + sql).getOnlyValue();
    }

    private long spanCount(String namePrefix)
    {
        return getQueryRunner().getSpans().stream()
                .map(SpanData::getName)
                .filter(name -> name.startsWith(namePrefix))
                .count();
    }

    private Session session(boolean concurrent)
    {
        return Session.builder(getSession())
                .setSystemProperty(CONCURRENT_METADATA_ENABLED, Boolean.toString(concurrent))
                .build();
    }
}
