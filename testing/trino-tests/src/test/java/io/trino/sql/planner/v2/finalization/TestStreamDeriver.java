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
package io.trino.sql.planner.v2.finalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.TestingTableFunctions.IdentityPassThroughFunction;
import io.trino.connector.TestingTableFunctions.TwoScalarArgumentsFunction;
import io.trino.plugin.tpcds.TpcdsPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.spi.connector.ConstantProperty;
import io.trino.spi.connector.LocalProperty;
import io.trino.sql.planner.BaseCostBasedPlanTest;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.optimizations.LocalProperties;
import io.trino.sql.planner.optimizations.StreamPropertyDerivations;
import io.trino.sql.planner.optimizations.StreamPropertyDerivations.StreamProperties;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.testing.PlanTester;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.SystemSessionProperties.isSpillEnabled;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.sql.planner.BaseCostBasedPlanTest.TPCDS_SQL_FILES;
import static io.trino.sql.planner.BaseCostBasedPlanTest.TPCH_SQL_FILES;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * Checks that {@link StreamDeriver} finds out the same about the streams of a plan as the default optimizer, which the validation of
 * the final plan uses.
 */
@TestInstance(PER_CLASS)
class TestStreamDeriver
{
    private PlanTester planTester;

    @BeforeAll
    void setUp()
    {
        planTester = PlanTester.create(testSessionBuilder().setCatalog("tpch").setSchema("sf1").build(), 8);
        planTester.installPlugin(new TpchPlugin());
        planTester.createCatalog("tpch", "tpch", ImmutableMap.of("tpch.column-naming", "SIMPLIFIED"));
        planTester.installPlugin(new TpcdsPlugin());
        planTester.createCatalog("tpcds", "tpcds", ImmutableMap.of());
        planTester.createCatalog(
                "mock",
                MockConnectorFactory.builder()
                        .withTableFunctions(ImmutableSet.of(new IdentityPassThroughFunction(), new TwoScalarArgumentsFunction()))
                        .build(),
                ImmutableMap.of());
    }

    @AfterAll
    void tearDown()
    {
        planTester.close();
        planTester = null;
    }

    @Test
    void testTpch()
    {
        assertDerivations("tpch", TPCH_SQL_FILES.stream().map(BaseCostBasedPlanTest::readQuery).collect(toImmutableList()));
    }

    @Test
    void testTpcds()
    {
        assertDerivations("tpcds", TPCDS_SQL_FILES.stream().map(BaseCostBasedPlanTest::readQuery).collect(toImmutableList()));
    }

    @Test
    void testOrganizedOperators()
    {
        Set<Class<?>> operators = assertDerivations("tpch", ImmutableList.of(
                "SELECT orderkey, rank() OVER (PARTITION BY orderkey ORDER BY linenumber), sum(tax) OVER (PARTITION BY orderkey, partkey ORDER BY quantity) FROM lineitem",
                "SELECT count(*) OVER (PARTITION BY custkey), max(total) OVER (PARTITION BY custkey ORDER BY total) FROM (SELECT custkey, sum(totalprice) AS total FROM orders GROUP BY custkey)",
                "SELECT rank() OVER (ORDER BY custkey) FROM (SELECT * FROM orders ORDER BY custkey LIMIT 100)",
                pattern("ONE ROW PER MATCH AFTER MATCH SKIP TO NEXT ROW"),
                pattern("ALL ROWS PER MATCH AFTER MATCH SKIP PAST LAST ROW"),
                pattern("ALL ROWS PER MATCH AFTER MATCH SKIP TO NEXT ROW"),
                """
                SELECT orderkey, count(*) OVER w
                FROM lineitem
                WINDOW w AS (PARTITION BY orderkey ORDER BY linenumber ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING PATTERN (A B+) DEFINE B AS B.quantity > PREV(B.quantity))
                """,
                "SELECT partkey, count(*) FROM TABLE(mock.system.identity_pass_through_function(TABLE(lineitem) PARTITION BY partkey KEEP WHEN EMPTY ORDER BY quantity)) GROUP BY partkey",
                "SELECT orderkey, count(*) FROM TABLE(mock.system.identity_pass_through_function(TABLE(SELECT * FROM lineitem WHERE suppkey = 1) PARTITION BY orderkey PRUNE WHEN EMPTY)) GROUP BY orderkey",
                "SELECT DISTINCT * FROM TABLE(mock.system.two_arguments_function('a', 1))"));
        assertThat(operators).contains(WindowNode.class, PatternRecognitionNode.class, TableFunctionProcessorNode.class);
    }

    private static String pattern(String rowsPerMatch)
    {
        return "SELECT custkey, count(*) FROM orders MATCH_RECOGNIZE (PARTITION BY custkey ORDER BY orderdate MEASURES LAST(orderdate) AS last_date " +
                rowsPerMatch +
                " PATTERN (A B+) DEFINE B AS B.totalprice > PREV(B.totalprice)) GROUP BY custkey";
    }

    /**
     * Returns the operators of all plans.
     */
    private Set<Class<?>> assertDerivations(String catalog, List<String> queries)
    {
        Set<Class<?>> operators = new HashSet<>();
        for (boolean spillEnabled : ImmutableList.of(false, true)) {
            Session session = Session.builder(planTester.getDefaultSession())
                    .setCatalog(catalog)
                    .setSystemProperty(TASK_CONCURRENCY, "4")
                    .setSystemProperty(SPILL_ENABLED, Boolean.toString(spillEnabled))
                    .build();
            for (String query : queries) {
                planTester.inTransaction(session, transactionSession -> {
                    Plan plan = planTester.createPlan(transactionSession, query, planTester.getPlanOptimizersFactory(false).getPlanOptimizers(transactionSession), OPTIMIZED, NOOP, createPlanOptimizersStatsCollector());
                    new Derivations(transactionSession, query, operators).derive(plan.getRoot());
                    return null;
                });
            }
        }
        return operators;
    }

    /**
     * @param organizationOverstated whether the default optimizer takes the rows for better organized than they are
     */
    private record Derived(Streams streams, StreamProperties properties, boolean organizationOverstated) {}

    private final class Derivations
    {
        private final Session session;
        private final String query;
        private final Set<Class<?>> operators;
        private final StreamDeriver streamDeriver;
        private final SymbolAllocator symbolAllocator = new SymbolAllocator(ImmutableList.of());

        private Derivations(Session session, String query, Set<Class<?>> operators)
        {
            this.session = session;
            this.query = query;
            this.operators = operators;
            this.streamDeriver = new StreamDeriver(planTester.getPlannerContext(), session);
        }

        Derived derive(PlanNode node)
        {
            List<Derived> sources = node.getSources().stream()
                    .map(this::derive)
                    .collect(toImmutableList());
            Streams streams = streamDeriver.derive(node, sources.stream().map(Derived::streams).collect(toImmutableList()));
            StreamProperties properties = StreamPropertyDerivations.deriveProperties(node, sources.stream().map(Derived::properties).collect(toImmutableList()), planTester.getPlannerContext(), session, symbolAllocator);

            operators.add(node.getClass());
            String description = "%s: %s and %s in%n%s".formatted(node.getClass().getSimpleName(), streams, properties.getLocalProperties(), query);
            assertThat(streams.kind().name()).describedAs(description).isEqualTo(properties.getDistribution().name());
            streams.partitionedOn().ifPresent(columns -> assertThat(properties.isPartitionedOn(columns)).describedAs(description).isTrue());
            properties.getPartitioningColumns().ifPresent(columns -> assertThat(streams.isPartitionedOn(columns)).describedAs(description).isTrue());
            assertThat(streams.ordered()).describedAs(description).isEqualTo(properties.isOrdered());
            boolean organizationOverstated = !properties.getLocalProperties().isEmpty() &&
                    (overstatesOrganization(node, sources) || sources.stream().anyMatch(Derived::organizationOverstated));
            if (organizationOverstated) {
                return new Derived(streams, properties, true);
            }
            // The order of the leading constants has no meaning
            List<LocalProperty<Symbol>> organization = streams.organization().orderedProperties();
            assertThat(LocalProperties.extractLeadingConstants(organization))
                    .describedAs(description)
                    .isEqualTo(LocalProperties.extractLeadingConstants(properties.getLocalProperties()));
            assertThat(LocalProperties.stripLeadingConstants(organization))
                    .describedAs(description)
                    .isEqualTo(LocalProperties.stripLeadingConstants(properties.getLocalProperties()));
            return new Derived(streams, properties, false);
        }

        /**
         * Returns whether the default optimizer claims more for this operator than what is true. {@link StreamDeriver} does not.
         */
        private boolean overstatesOrganization(PlanNode node, List<Derived> sources)
        {
            if (node instanceof AggregationNode aggregation) {
                // A partial aggregation returns a group more than once when it runs out of memory
                return aggregation.getStep().isOutputPartial();
            }
            if (node instanceof JoinNode && isSpillEnabled(session)) {
                // A join that spills breaks up the groups of its probe rows. What was constant within each group
                // is then taken for constant in all rows.
                return LocalProperties.stripLeadingConstants(sources.getFirst().properties().getLocalProperties()).stream()
                        .anyMatch(ConstantProperty.class::isInstance);
            }
            return false;
        }
    }
}
