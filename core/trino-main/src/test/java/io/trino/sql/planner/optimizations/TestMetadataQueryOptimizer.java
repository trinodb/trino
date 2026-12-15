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
package io.trino.sql.planner.optimizations;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.DiscretePredicates;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.testing.PlanTester;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.output;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.testing.TestingSession.testSessionBuilder;

public class TestMetadataQueryOptimizer
        extends BasePlanTest
{
    private static final ColumnHandle P = new MockConnectorColumnHandle("p", BIGINT);
    private static final ColumnHandle Q = new MockConnectorColumnHandle("q", DOUBLE);
    private static final ColumnHandle T = new MockConnectorColumnHandle("t", VARCHAR);

    @Override
    protected PlanTester createPlanTester()
    {
        PlanTester planTester = PlanTester.create(testSessionBuilder()
                .setCatalog("test")
                .setSchema("default")
                .setSystemProperty("optimize_metadata_queries", "true")
                .build());
        planTester.createCatalog("test", MockConnectorFactory.builder()
                .withGetColumns(_ -> ImmutableList.of(
                        new ColumnMetadata("p", BIGINT),
                        new ColumnMetadata("q", DOUBLE),
                        new ColumnMetadata("t", VARCHAR),
                        new ColumnMetadata("v", BIGINT)))
                .withGetTableProperties((_, handle) -> new ConnectorTableProperties(
                        TupleDomain.all(),
                        Optional.empty(),
                        Optional.of(new DiscretePredicates(
                                ImmutableList.of(P, Q, T),
                                partitions(((MockConnectorTableHandle) handle).getTableName().getTableName()))),
                        ImmutableList.of()))
                .build(), ImmutableMap.of());
        return planTester;
    }

    private static List<TupleDomain<ColumnHandle>> partitions(String table)
    {
        return switch (table) {
            case "empty" -> ImmutableList.of();
            case "nulls" -> ImmutableList.of(TupleDomain.fromFixedValues(ImmutableMap.of(
                    P, NullableValue.asNull(BIGINT),
                    Q, NullableValue.asNull(DOUBLE),
                    T, NullableValue.asNull(VARCHAR))));
            case "many" -> IntStream.rangeClosed(0, 1_000)
                    .mapToObj(value -> TupleDomain.fromFixedValues(ImmutableMap.of(P, NullableValue.of(BIGINT, (long) value))))
                    .collect(toImmutableList());
            case "incomplete" -> ImmutableList.of(TupleDomain.all());
            default -> ImmutableList.of(
                    TupleDomain.none(),
                    TupleDomain.fromFixedValues(ImmutableMap.of(
                            P, NullableValue.asNull(BIGINT),
                            Q, NullableValue.asNull(DOUBLE),
                            T, NullableValue.asNull(VARCHAR))),
                    TupleDomain.fromFixedValues(ImmutableMap.of(
                            P, NullableValue.of(BIGINT, 9L),
                            Q, NullableValue.of(DOUBLE, Double.NEGATIVE_INFINITY),
                            T, NullableValue.of(VARCHAR, utf8Slice("z")))),
                    TupleDomain.fromFixedValues(ImmutableMap.of(
                            P, NullableValue.of(BIGINT, 2L),
                            Q, NullableValue.of(DOUBLE, -1.0),
                            T, NullableValue.of(VARCHAR, utf8Slice("a")))),
                    TupleDomain.fromFixedValues(ImmutableMap.of(
                            P, NullableValue.of(BIGINT, 5L),
                            Q, NullableValue.of(DOUBLE, 7.0),
                            T, NullableValue.of(VARCHAR, utf8Slice("c")))));
        };
    }

    @Test
    public void testGlobalMinMax()
    {
        assertPlan(
                "SELECT min(p), max(p), min(q), max(q), min(t), max(t) FROM partitions",
                output(values(
                        ImmutableList.of("min_p", "max_p", "min_q", "max_q", "min_t", "max_t"),
                        ImmutableList.of(ImmutableList.of(
                                new Constant(BIGINT, 2L),
                                new Constant(BIGINT, 9L),
                                new Constant(DOUBLE, Double.NEGATIVE_INFINITY),
                                new Constant(DOUBLE, 7.0),
                                new Constant(VARCHAR, utf8Slice("a")),
                                new Constant(VARCHAR, utf8Slice("z")))))));
    }

    @Test
    public void testMinMaxManyPartitions()
    {
        assertPlan(
                "SELECT min(p), max(p) FROM many",
                output(values(
                        ImmutableList.of("min", "max"),
                        ImmutableList.of(ImmutableList.of(new Constant(BIGINT, 0L), new Constant(BIGINT, 1_000L))))));
    }

    @Test
    public void testEmptyAndNullPartitions()
    {
        for (String table : ImmutableList.of("empty", "nulls")) {
            assertPlan(
                    "SELECT min(p), max(p) FROM " + table,
                    output(values(
                            ImmutableList.of("min", "max"),
                            ImmutableList.of(ImmutableList.of(new Constant(BIGINT, null), new Constant(BIGINT, null))))));
        }
    }

    @Test
    public void testFallback()
    {
        assertPlan("SELECT min(p) FROM incomplete", anyTree(tableScan("incomplete")));
        assertPlan("SELECT min(v) FROM partitions", anyTree(tableScan("partitions")));
        assertPlan("SELECT min(p), count(*) FROM partitions", anyTree(tableScan("partitions")));
        assertPlan("SELECT min(p) FROM partitions WHERE v > 0", anyTree(tableScan("partitions")));
        assertPlan(
                "SELECT min(p) FROM partitions",
                Session.builder(getPlanTester().getDefaultSession()).setSystemProperty("optimize_metadata_queries", "false").build(),
                anyTree(tableScan("partitions")));
    }
}
