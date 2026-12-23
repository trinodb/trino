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
package io.trino.server;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import io.trino.server.DynamicFilterWaitClassifier.PathClass;
import io.trino.server.DynamicFilterWaitClassifier.ScanPath;
import io.trino.split.DynamicFilterWaitTier;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.server.DynamicFilterWaitClassifier.PathClass.BLOCKING;
import static io.trino.server.DynamicFilterWaitClassifier.PathClass.STREAMING;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.DynamicFilters.createDynamicFilterExpression;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDynamicFilterWaitClassifier
{
    private static final DynamicFilterId FILTER = new DynamicFilterId("df");

    @Test
    public void testPathClasses()
    {
        PlanBuilder planBuilder = planBuilder();

        // scan -> exchange -> probe
        TableScanNode probe = scan(planBuilder, "probe");
        JoinNode root = join(planBuilder, planBuilder.gatheringExchange(REMOTE, consume(planBuilder, probe)), scan(planBuilder, "build"));
        assertThat(pathClasses(root)).isEqualTo(ImmutableMap.of(probe.getId(), STREAMING));
        assertThat(DynamicFilterWaitClassifier.classify(root).tier(probe.getId(), FILTER)).isEqualTo(DynamicFilterWaitTier.STREAMING);

        // through a partial aggregation and the probe side of another join
        probe = scan(planBuilder, "probe");
        root = join(planBuilder, join(planBuilder, aggregation(planBuilder, PARTIAL, consume(planBuilder, probe)), scan(planBuilder, "other"), Optional.empty()), scan(planBuilder, "build"));
        assertThat(pathClasses(root)).isEqualTo(ImmutableMap.of(probe.getId(), STREAMING));

        // under a final aggregation
        probe = scan(planBuilder, "probe");
        root = join(planBuilder, aggregation(planBuilder, FINAL, planBuilder.gatheringExchange(REMOTE, aggregation(planBuilder, PARTIAL, consume(planBuilder, probe)))), scan(planBuilder, "build"));
        assertThat(pathClasses(root)).isEqualTo(ImmutableMap.of(probe.getId(), BLOCKING));
        assertThat(DynamicFilterWaitClassifier.classify(root).tier(probe.getId(), FILTER)).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);

        // under the build side of another join, as in TPC-DS q04
        TableScanNode customer = scan(planBuilder, "customer");
        JoinNode factJoin = join(planBuilder, scan(planBuilder, "fact"), consume(planBuilder, customer), Optional.empty());
        assertThat(pathClasses(join(planBuilder, planBuilder.gatheringExchange(REMOTE, factJoin), scan(planBuilder, "build")))).isEqualTo(ImmutableMap.of(customer.getId(), BLOCKING));

        // a union with a streaming branch and a branch under a final aggregation
        TableScanNode streamingBranch = scan(planBuilder, "streaming");
        TableScanNode blockingBranch = scan(planBuilder, "blocking");
        PlanNode streamingSource = consume(planBuilder, streamingBranch);
        PlanNode blockingSource = aggregation(planBuilder, FINAL, consume(planBuilder, blockingBranch));
        root = join(planBuilder, union(planBuilder, streamingSource, blockingSource), scan(planBuilder, "build"));
        assertThat(pathClasses(root)).isEqualTo(ImmutableMap.of(streamingBranch.getId(), STREAMING, blockingBranch.getId(), BLOCKING));

        // an operator the classifier does not know
        probe = scan(planBuilder, "probe");
        root = join(planBuilder, planBuilder.distinctLimit(10, ImmutableList.of(probe.getOutputSymbols().getFirst()), consume(planBuilder, probe)), scan(planBuilder, "build"));
        assertThat(pathClasses(root)).isEqualTo(ImmutableMap.of(probe.getId(), BLOCKING));
    }

    private static Map<PlanNodeId, PathClass> pathClasses(PlanNode root)
    {
        return DynamicFilterWaitClassifier.analyze(root).stream()
                .collect(toImmutableMap(ScanPath::scan, ScanPath::pathClass));
    }

    private static PlanBuilder planBuilder()
    {
        return new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
    }

    private static TableScanNode scan(PlanBuilder planBuilder, String name)
    {
        return planBuilder.tableScan(ImmutableList.of(planBuilder.symbol(name + "_key", BIGINT)), false);
    }

    private static FilterNode consume(PlanBuilder planBuilder, TableScanNode scan)
    {
        Symbol key = scan.getOutputSymbols().getFirst();
        return planBuilder.filter(
                createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), FILTER, BIGINT, key.toSymbolReference()),
                scan);
    }

    private static PlanNode aggregation(PlanBuilder planBuilder, Step step, PlanNode source)
    {
        return planBuilder.aggregation(builder -> builder
                .step(step)
                .singleGroupingSet(source.getOutputSymbols().getFirst())
                .source(source));
    }

    private static UnionNode union(PlanBuilder planBuilder, PlanNode first, PlanNode second)
    {
        Symbol unionKey = planBuilder.symbol("union_key", BIGINT);
        return planBuilder.union(
                ImmutableListMultimap.of(unionKey, first.getOutputSymbols().getFirst(), unionKey, second.getOutputSymbols().getFirst()),
                ImmutableList.of(first, second));
    }

    /**
     * Joins on the first output symbols of both sides, producing {@link #FILTER} from the build side.
     */
    private static JoinNode join(PlanBuilder planBuilder, PlanNode probe, PlanNode build)
    {
        return join(planBuilder, probe, build, Optional.of(FILTER));
    }

    private static JoinNode join(PlanBuilder planBuilder, PlanNode probe, PlanNode build, Optional<DynamicFilterId> dynamicFilter)
    {
        Symbol probeKey = probe.getOutputSymbols().getFirst();
        Symbol buildKey = build.getOutputSymbols().getFirst();
        return planBuilder.join(
                INNER,
                probe,
                build,
                ImmutableList.of(new EquiJoinClause(probeKey, buildKey)),
                probe.getOutputSymbols(),
                build.getOutputSymbols(),
                Optional.empty(),
                dynamicFilter.map(filterId -> ImmutableMap.of(filterId, buildKey)).orElse(ImmutableMap.of()));
    }
}
