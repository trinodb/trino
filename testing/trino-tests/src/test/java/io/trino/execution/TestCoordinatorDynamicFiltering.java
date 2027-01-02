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
package io.trino.execution;

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.operator.RetryPolicy;
import io.trino.spi.QueryId;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.testing.TestingMetadata;
import io.trino.testing.services.junit.SequentialMethods;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Set;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.DYNAMIC_FILTERING_WAIT_POLICY;
import static io.trino.SystemSessionProperties.EXECUTION_POLICY;
import static io.trino.SystemSessionProperties.JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.execution.DynamicFilterConfig.DynamicFilterWaitPolicy.ADAPTIVE;
import static io.trino.operator.RetryPolicy.NONE;
import static io.trino.spi.predicate.Domain.multipleValues;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.BROADCAST;
import static org.assertj.core.api.Assertions.assertThat;

@SequentialMethods
public class TestCoordinatorDynamicFiltering
        extends AbstractTestCoordinatorDynamicFiltering
{
    private static final TestingMetadata.TestingColumnHandle SUPP_KEY_HANDLE = new TestingMetadata.TestingColumnHandle("suppkey", 2, BIGINT);
    private static final TestingMetadata.TestingColumnHandle KEY_HANDLE = new TestingMetadata.TestingColumnHandle("key", 0, BIGINT);

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return DistributedQueryRunner.builder(getDefaultSession())
                .setExtraProperties(ImmutableMap.of(
                        "retry-policy", getRetryPolicy().name(),
                        // keep limits lower to test edge cases
                        "dynamic-filtering.partitioned.max-distinct-values-per-driver", "10",
                        "dynamic-filtering.max-distinct-values-per-driver", "10",
                        "dynamic-filtering.range-row-limit-per-driver", "2000",
                        "dynamic-filtering.partitioned.range-row-limit-per-driver", "500"))
                .build();
    }

    @Override
    protected RetryPolicy getRetryPolicy()
    {
        return NONE;
    }

    @Test
    @Timeout(30)
    public void testAdaptiveWaitPolicy()
    {
        // all stages start at once, so the scan of lineitem asks for splits before the join collects the dynamic filter
        Session session = Session.builder(getSession())
                .setSystemProperty(DYNAMIC_FILTERING_WAIT_POLICY, ADAPTIVE.name())
                .setSystemProperty(EXECUTION_POLICY, "all-at-once")
                .build();
        QueryId queryId = assertQueryDynamicFilters(
                session,
                "SELECT * FROM lineitem JOIN tpch.tiny.supplier ON lineitem.suppkey = supplier.suppkey AND supplier.name = 'Supplier#000000001'",
                Set.of(SUPP_KEY_HANDLE),
                collectedDomain -> assertThat(collectedDomain).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(SUPP_KEY_HANDLE, singleValue(BIGINT, 1L)))));

        // the scan of lineitem, on a streaming path to the join, waits until the coordinator collects the dynamic filter
        assertThat(getDistributedQueryRunner().getCoordinator().getFullQueryInfo(queryId).getStages().orElseThrow().getStages().stream()
                .flatMap(stage -> stage.stageStats().getSplitSourceMetrics().values().stream())
                .map(Metrics::getMetrics)
                .filter(metrics -> metrics.containsKey("Dynamic filter wait time")))
                .singleElement()
                .satisfies(metrics -> assertThat(metrics).containsKeys("Dynamic filters waited (streaming)", "Dynamic filters released (collected)"));
    }

    @Test
    @Timeout(120)
    public void testLargeDynamicFilter()
            throws Exception
    {
        // The list of values takes less than 8 MB in memory, but more than the 16 MB that HTTP clients accept by default when
        // it is sent to the coordinator
        int valueCount = 900_000;
        try (DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(getDefaultSession())
                .addExtraProperty("dynamic-filtering.max-size-per-operator", "8MB")
                .build()) {
            queryRunner.installPlugin(new TestingPlugin());
            queryRunner.createCatalog("test", "test", ImmutableMap.of());
            queryRunner.execute("CREATE TABLE probe (key bigint)");

            Session session = Session.builder(noJoinReordering(BROADCAST))
                    // spread the values, so that no driver collects more than the limit for each driver
                    .setSystemProperty(TASK_CONCURRENCY, "32")
                    .setSystemProperty(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                    .build();
            Domain expectedDomain = multipleValues(BIGINT, LongStream.rangeClosed(1, valueCount).map(value -> value * 2).boxed().collect(toImmutableList()));
            assertQueryDynamicFilters(
                    queryRunner,
                    session,
                    "SELECT * FROM probe JOIN TABLE(sequence(2, %s, 2)) build ON probe.key = build.sequential_number".formatted(valueCount * 2),
                    Set.of(KEY_HANDLE),
                    collectedDomain -> assertThat(collectedDomain).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(KEY_HANDLE, expectedDomain))));
        }
    }
}
