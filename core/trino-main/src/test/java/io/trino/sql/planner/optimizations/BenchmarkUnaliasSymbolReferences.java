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
import com.google.common.collect.ImmutableListMultimap;
import io.trino.cost.CachingTableStatsProvider;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.execution.warnings.WarningCollector;
import io.trino.sql.ir.IsNull;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import org.junit.jupiter.api.Test;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static org.assertj.core.api.Assertions.assertThat;

@SuppressWarnings("MethodMayBeStatic")
@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@BenchmarkMode(Mode.AverageTime)
@Fork(value = 2, jvmArgsAppend = "--add-modules=jdk.incubator.vector")
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class BenchmarkUnaliasSymbolReferences
{
    public enum PlanShape
    {
        SMALL_PROJECT_FILTER,
        SMALL_JOIN_NARROW,
        SMALL_JOIN_WITH_PROJECT,
        SMALL_JOIN_CHAIN,
        WIDE_JOIN,
        STACKED_PROJECTIONS,
        CORRELATED_SUBQUERY,
        EXCHANGE,
        VALUES,
        UNION,
    }

    @State(Scope.Thread)
    public static class BenchmarkData
    {
        @Param
        private PlanShape shape = PlanShape.SMALL_JOIN_NARROW;

        private UnaliasSymbolReferences optimizer;
        private PlanNode plan;
        private PlanOptimizer.Context context;

        @Setup
        public void setup()
        {
            optimizer = new UnaliasSymbolReferences();
            PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
            PlanBuilder p = new PlanBuilder(idAllocator, PLANNER_CONTEXT, TEST_SESSION);
            context = new PlanOptimizer.Context(
                    TEST_SESSION,
                    emptySymbolAllocator(),
                    idAllocator,
                    WarningCollector.NOOP,
                    createPlanOptimizersStatsCollector(),
                    new CachingTableStatsProvider(PLANNER_CONTEXT.getMetadata(), TEST_SESSION, () -> false),
                    RuntimeInfoProvider.noImplementation());
            plan = buildPlan(p, shape);
        }
    }

    @Benchmark
    public PlanNode optimize(BenchmarkData data)
    {
        return data.optimizer.optimize(data.plan, data.context);
    }

    @Test
    public void verify()
    {
        BenchmarkUnaliasSymbolReferences benchmark = new BenchmarkUnaliasSymbolReferences();
        for (PlanShape shape : PlanShape.values()) {
            BenchmarkData data = new BenchmarkData();
            data.shape = shape;
            data.setup();
            assertThat(benchmark.optimize(data)).isNotNull();
        }
    }

    private static PlanNode buildPlan(PlanBuilder p, PlanShape shape)
    {
        return switch (shape) {
            case SMALL_PROJECT_FILTER -> buildSmallProjectFilter(p);
            case SMALL_JOIN_NARROW -> buildSmallJoinNarrow(p);
            case SMALL_JOIN_WITH_PROJECT -> {
                JoinNode join = joinWithProjection(p, 4);
                yield output(p, p.filter(new IsNull(join.getRightOutputSymbols().get(1).toSymbolReference()), join));
            }
            case SMALL_JOIN_CHAIN -> buildSmallJoinChain(p);
            case WIDE_JOIN -> output(p, joinWithProjection(p, 200));
            case STACKED_PROJECTIONS -> buildStackedProjections(p, 50, 50);
            case CORRELATED_SUBQUERY -> buildCorrelatedSubquery(p, 20);
            case EXCHANGE -> p.gatheringExchange(ExchangeNode.Scope.LOCAL, p.tableScan(createSymbols(p, "c", 50), false));
            case VALUES -> p.values(10, createSymbols(p, "c", 50).toArray(Symbol[]::new));
            case UNION -> {
                List<Symbol> left = createSymbols(p, "l", 50);
                List<Symbol> right = createSymbols(p, "r", 50);
                ImmutableListMultimap.Builder<Symbol, Symbol> mapping = ImmutableListMultimap.builder();
                for (int i = 0; i < left.size(); i++) {
                    mapping.putAll(p.symbol("out" + i, BIGINT), left.get(i), right.get(i));
                }
                yield p.union(mapping.build(), ImmutableList.of(p.tableScan(left, false), p.tableScan(right, false)));
            }
        };
    }

    private static PlanNode buildSmallProjectFilter(PlanBuilder p)
    {
        List<Symbol> columns = createSymbols(p, "c", 4);
        Symbol alias = p.symbol("c0_alias", BIGINT);
        PlanNode scan = p.tableScan(columns, false);
        PlanNode filter = p.filter(new IsNull(columns.getFirst().toSymbolReference()), scan);
        Assignments assignments = Assignments.builder()
                .put(alias, columns.getFirst().toSymbolReference())
                .putIdentity(columns.get(1))
                .putIdentity(columns.get(2))
                .putIdentity(columns.get(3))
                .build();
        return output(p, p.project(assignments, filter));
    }

    private static PlanNode buildSmallJoinNarrow(PlanBuilder p)
    {
        List<Symbol> left = createSymbols(p, "l", 3);
        List<Symbol> right = createSymbols(p, "r", 3);
        return output(p, p.join(
                INNER,
                p.tableScan(left, false),
                p.tableScan(right, false),
                new JoinNode.EquiJoinClause(left.getFirst(), right.getFirst())));
    }

    private static JoinNode joinWithProjection(PlanBuilder p, int columnsPerSide)
    {
        List<Symbol> left = createSymbols(p, "l", columnsPerSide);
        PlanNode right = projectAliases(p, p.tableScan(createSymbols(p, "r", columnsPerSide), false), "ra");
        return p.join(
                INNER,
                p.tableScan(left, false),
                right,
                new JoinNode.EquiJoinClause(left.getFirst(), right.getOutputSymbols().getFirst()));
    }

    private static PlanNode buildSmallJoinChain(PlanBuilder p)
    {
        int columnsPerTable = 4;
        PlanNode current = p.tableScan(createSymbols(p, "t0_c", columnsPerTable), false);
        for (int table = 1; table < 4; table++) {
            PlanNode scan = p.tableScan(createSymbols(p, "t" + table + "_c", columnsPerTable), false);
            PlanNode right = projectAliases(p, scan, "t" + table + "_a");
            current = p.join(
                    INNER,
                    current,
                    right,
                    new JoinNode.EquiJoinClause(current.getOutputSymbols().getFirst(), right.getOutputSymbols().getFirst()));
        }
        return output(p, current);
    }

    private static PlanNode buildStackedProjections(PlanBuilder p, int depth, int width)
    {
        PlanNode current = p.tableScan(createSymbols(p, "base", width), false);
        // Each projection maps directly to canonical inputs. The benchmark measures the cost of traversing stacked projections.
        for (int level = 0; level < depth; level++) {
            current = projectAliases(p, current, "level" + level + "_c");
            if (level % 10 == 0) {
                current = p.filter(new IsNull(current.getOutputSymbols().getFirst().toSymbolReference()), current);
            }
            if (level % 15 == 0) {
                current = p.gatheringExchange(ExchangeNode.Scope.LOCAL, current);
            }
        }
        return output(p, current);
    }

    private static PlanNode buildCorrelatedSubquery(PlanBuilder p, int outerColumns)
    {
        PlanNode outer = projectAliases(p, p.tableScan(createSymbols(p, "outer_base", outerColumns), false), "outer_alias");
        Symbol correlation = outer.getOutputSymbols().getFirst();
        List<Symbol> innerColumns = createSymbols(p, "inner", 4);
        PlanNode subquery = p.filter(
                and(new IsNull(innerColumns.getFirst().toSymbolReference()), new IsNull(correlation.toSymbolReference())),
                p.tableScan(innerColumns, false));
        return output(p, p.correlatedJoin(ImmutableList.of(correlation), outer, LEFT, TRUE, subquery));
    }

    private static PlanNode projectAliases(PlanBuilder p, PlanNode source, String prefix)
    {
        Assignments.Builder assignments = Assignments.builder();
        List<Symbol> inputs = source.getOutputSymbols();
        for (int i = 0; i < inputs.size(); i++) {
            assignments.put(p.symbol(prefix + "_" + i, BIGINT), inputs.get(i).toSymbolReference());
        }
        return p.project(assignments.build(), source);
    }

    private static PlanNode output(PlanBuilder p, PlanNode source)
    {
        List<Symbol> outputs = source.getOutputSymbols();
        return p.output(columnNames(outputs.size()), outputs, source);
    }

    private static List<Symbol> createSymbols(PlanBuilder p, String prefix, int count)
    {
        ImmutableList.Builder<Symbol> symbols = ImmutableList.builderWithExpectedSize(count);
        for (int i = 0; i < count; i++) {
            symbols.add(p.symbol(prefix + "_" + i, BIGINT));
        }
        return symbols.build();
    }

    private static List<String> columnNames(int count)
    {
        ImmutableList.Builder<String> names = ImmutableList.builderWithExpectedSize(count);
        for (int i = 0; i < count; i++) {
            names.add("out_" + i);
        }
        return names.build();
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkUnaliasSymbolReferences.class).run();
    }
}
