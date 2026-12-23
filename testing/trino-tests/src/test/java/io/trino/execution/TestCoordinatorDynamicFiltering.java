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
import io.trino.spi.predicate.TupleDomain;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.testing.TestingMetadata;
import io.trino.testing.services.junit.SequentialMethods;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Set;

import static io.trino.SystemSessionProperties.DYNAMIC_FILTERING_WAIT_POLICY;
import static io.trino.SystemSessionProperties.EXECUTION_POLICY;
import static io.trino.execution.DynamicFilterConfig.DynamicFilterWaitPolicy.ADAPTIVE;
import static io.trino.operator.RetryPolicy.NONE;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;

@SequentialMethods
public class TestCoordinatorDynamicFiltering
        extends AbstractTestCoordinatorDynamicFiltering
{
    private static final TestingMetadata.TestingColumnHandle SUPP_KEY_HANDLE = new TestingMetadata.TestingColumnHandle("suppkey", 2, BIGINT);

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
}
