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
package io.trino.sql.planner.verifier;

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.cost.CachingTableStatsProvider;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.cost.ScalarStatsCalculator;
import io.trino.execution.querystats.PlanOptimizersStatsCollector;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.OptimizerTuning;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.PlanOptimizersFactory;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.v2.normalization.PlanNormalizer;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;

import java.util.List;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.LogicalPlanner.Stage.CREATED;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.SymbolsExtractor.extractOutputSymbols;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;

/**
 * Plans queries on tables with the columns a, b and c of type bigint. The name of the schema has the number of rows that the
 * optimizer expects for the tables r, s and t, such as {@code 10_1000_10}, which decides about the order of joins.
 */
final class VerifierPlans
        implements AutoCloseable
{
    private static final List<String> TABLES = ImmutableList.of("r", "s", "t");
    private static final List<ColumnMetadata> COLUMNS = ImmutableList.of(
            new ColumnMetadata("a", BIGINT),
            new ColumnMetadata("b", BIGINT),
            new ColumnMetadata("c", BIGINT));

    enum Optimizer
    {
        /// The plan that the search of the V2 optimizer starts from
        V2_NORMALIZER,
        V2,
        DEFAULT,
    }

    private final PlanTester planTester;
    private final PlanOptimizersFactory optimizers;
    private final PlanNormalizer normalizer;

    VerifierPlans()
    {
        Session session = Session.builder(TEST_SESSION)
                .setCatalog("mock")
                .setSchema("1000_1000_1000")
                .build();
        planTester = PlanTester.create(session, 8);
        planTester.createCatalog(
                "mock",
                MockConnectorFactory.builder()
                        .withGetColumns(_ -> COLUMNS)
                        .withGetTableStatistics(VerifierPlans::statistics)
                        .build(),
                ImmutableMap.of());
        // A plan for a single node is always from the default optimizer
        optimizers = planTester.getPlanOptimizersFactory(false);
        normalizer = new PlanNormalizer(
                planTester.getPlannerContext(),
                planTester.getStatsCalculator(),
                new ScalarStatsCalculator(planTester.getPlannerContext()),
                planTester.getTaskCountEstimator(),
                planTester.getNodePartitioningManager(),
                planTester.getSplitManager(),
                planTester.getPageSourceManager(),
                _ -> false,
                _ -> false,
                OptimizerTuning.DEFAULT.topNMinDeferredSizePerRow());
    }

    private static TableStatistics statistics(SchemaTableName table)
    {
        double rows = Double.parseDouble(Splitter.on('_').splitToList(table.getSchemaName()).get(TABLES.indexOf(table.getTableName())));
        TableStatistics.Builder statistics = TableStatistics.builder().setRowCount(Estimate.of(rows));
        COLUMNS.forEach(column -> statistics.setColumnStatistics(
                new MockConnectorColumnHandle(column.getName(), column.getType()),
                ColumnStatistics.builder()
                        .setNullsFraction(Estimate.of(0.1))
                        .setDistinctValuesCount(Estimate.of(Math.sqrt(rows)))
                        .build()));
        return statistics.build();
    }

    PlannerContext plannerContext()
    {
        return planTester.getPlannerContext();
    }

    /**
     * Returns the plan that has exactly the operations of the query, before any optimization
     */
    PlanNode original(@Language("SQL") String sql)
    {
        return original(planTester.getDefaultSession(), sql);
    }

    PlanNode original(Session session, @Language("SQL") String sql)
    {
        return planTester.inTransaction(session, transactionSession -> originalInTransaction(transactionSession, sql));
    }

    private PlanNode originalInTransaction(Session session, String sql)
    {
        return planTester.createPlan(session, sql, ImmutableList.of(), CREATED, NOOP, createPlanOptimizersStatsCollector()).getRoot();
    }

    Session session(String schema)
    {
        return Session.builder(planTester.getDefaultSession()).setSchema(schema).build();
    }

    PlanNode optimize(Session session, @Language("SQL") String sql, Optimizer optimizer)
    {
        Session optimizerSession = Session.builder(session)
                .setSystemProperty(V2_OPTIMIZER_ENABLED, Boolean.toString(optimizer != Optimizer.DEFAULT))
                .build();
        return planTester.inTransaction(optimizerSession, transactionSession -> {
            if (optimizer != Optimizer.V2_NORMALIZER) {
                PlanOptimizersStatsCollector statistics = createPlanOptimizersStatsCollector();
                PlanNode plan = planTester.createPlan(transactionSession, sql, optimizers.getPlanOptimizers(transactionSession), OPTIMIZED_AND_VALIDATED, NOOP, statistics).getRoot();
                boolean usedV2Optimizer = statistics.getV2OptimizerStatistics().isPresent() && statistics.getV2OptimizerFallbackReason().isEmpty();
                checkState(usedV2Optimizer == (optimizer != Optimizer.DEFAULT), "The plan is from another optimizer than %s", optimizer);
                return plan;
            }
            PlanNode plan = originalInTransaction(transactionSession, sql);
            return normalizer.optimize(plan, new PlanOptimizer.Context(
                    transactionSession,
                    new SymbolAllocator(extractOutputSymbols(plan)),
                    // The nodes of the initial plan have lower ids
                    new PlanNodeIdAllocator(1000),
                    NOOP,
                    createPlanOptimizersStatsCollector(),
                    new CachingTableStatsProvider(planTester.getPlannerContext().getMetadata(), transactionSession, () -> false),
                    RuntimeInfoProvider.noImplementation()));
        });
    }

    @Override
    public void close()
    {
        planTester.close();
    }
}
