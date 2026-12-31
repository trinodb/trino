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
package io.trino.tests.v2;

import com.google.common.base.Splitter;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.MapDifference;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.hash.Hashing;
import com.google.common.io.Resources;
import io.airlift.log.Logger;
import io.trino.Session;
import io.trino.execution.StageInfo;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.operator.OperatorStats;
import io.trino.operator.PipelineStats;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.plugin.tpcds.TpcdsPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.DynamicFilterService.DynamicFilterDomainStats;
import io.trino.server.DynamicFilterService.DynamicFiltersStats;
import io.trino.sql.DynamicFilters;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import io.trino.tests.v2.EngineParity.Comparison;
import io.trino.tests.v2.EngineParity.Engine;
import io.trino.tests.v2.EngineParity.Outcome;
import io.trino.tests.v2.ExecutionRoute.OperatorStep;
import io.trino.tests.v2.ExecutionRoute.PipelineRoute;
import io.trino.tests.v2.ExecutionRoute.TaskEnd;
import io.trino.tests.v2.ExecutionRoute.TaskRoute;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.getStackTraceAsString;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.JOIN_SHORT_CIRCUIT_ENABLED;
import static io.trino.execution.TaskState.CANCELED;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.operator.project.PageProcessorMetrics.DYNAMIC_FILTER_OUTPUT_POSITIONS;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.tests.v2.EngineParity.Engine.STOCK;
import static io.trino.tests.v2.EngineParity.Engine.V2;
import static io.trino.tests.v2.EngineParity.assertEvidence;
import static io.trino.tests.v2.EngineParity.assertExactRoute;
import static io.trino.tests.v2.EngineParity.assertSameOutcome;
import static io.trino.tests.v2.EngineParity.assertSentRows;
import static io.trino.tests.v2.EngineParity.assertStageMatched;
import static io.trino.tests.v2.EngineParity.assertTerminalStates;
import static io.trino.tests.v2.EngineParity.assertV2Route;
import static io.trino.tests.v2.EngineParity.describe;
import static io.trino.tests.v2.EngineParity.routeSummary;
import static io.trino.tests.v2.ExecutionEvidence.disabled;
import static io.trino.tests.v2.ExecutionEvidence.plannerScope;
import static io.trino.tests.v2.ExecutionRoute.operatorRows;
import static io.trino.tests.v2.ExecutionRouteInventory.V2_BINDINGS;
import static io.trino.tests.v2.QualificationCase.statement;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.counting;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Replays the 168 benchmark statements with V2 disabled and requested: 22 TPC-H and 103 TPC-DS
 * statements on the tiny schemas, and 43 ClickBench statements on a synthetic 16,384 row table.
 * The TPC-DS statements read a memory copy of the tiny schema, because on arm64 the generator
 * fails scans on either engine through a JDK race: it formats values with String.format, whose
 * DecimalFormatSymbols cache the JDK publishes without synchronization, so another thread can read
 * it before its locale is set.
 * This is a small-data compatibility replay. It says nothing about capacity or service, which need
 * representative data and distributed load.
 */
@Execution(SAME_THREAD)
public class TestEngineCorpusReplay
        extends AbstractTestQueryFramework
{
    private static final Logger log = Logger.get(TestEngineCorpusReplay.class);
    private static final Pattern LIMIT = Pattern.compile("\\bLIMIT\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern TRAILING_LIMIT = Pattern.compile("\\s+(OFFSET \\d+\\s+)?LIMIT \\d+$");
    private static final int TPCDS_COPY_ATTEMPTS = 10;
    // ClickBench statements whose LIMIT cuts through rows tied on the sort key, with the result fields
    // holding that key. Most synthetic columns are unique per row, so most groups hold one row, and
    // every region holds 1,024 rows. A statement without ORDER BY has no key, and any rows are legal.
    private static final Map<String, List<Integer>> TIED_LIMITS = ImmutableMap.<String, List<Integer>>builder()
            .put("clickbench/c10", ImmutableList.of(2))
            .put("clickbench/c11", ImmutableList.of(1))
            .put("clickbench/c12", ImmutableList.of(2))
            .put("clickbench/c13", ImmutableList.of(1))
            .put("clickbench/c14", ImmutableList.of(1))
            .put("clickbench/c15", ImmutableList.of(2))
            .put("clickbench/c16", ImmutableList.of(1))
            .put("clickbench/c17", ImmutableList.of(2))
            .put("clickbench/c18", ImmutableList.of())
            .put("clickbench/c19", ImmutableList.of(3))
            .put("clickbench/c22", ImmutableList.of(2))
            .put("clickbench/c31", ImmutableList.of(2))
            .put("clickbench/c32", ImmutableList.of(2))
            .put("clickbench/c33", ImmutableList.of(2))
            .put("clickbench/c34", ImmutableList.of(1))
            .put("clickbench/c35", ImmutableList.of(2))
            .put("clickbench/c36", ImmutableList.of(4))
            .buildOrThrow();
    private static final List<String> CLICKBENCH = read("/v2/clickbench/queries.sql", ImmutableMap.of()).lines().collect(toImmutableList());
    // Matches any plan node ID, since an unrelated plan change renumbers the nodes
    private static final Pattern PARTITIONED_DYNAMIC_FILTER = Pattern.compile("Unsupported partitioned dynamic filter at \\d+");
    // Statements with one stage that V2 leaves to stock, by stage, with the reason. An aggregation sits between the
    // stage's partitioned join and the local exchange that partitions its build (since c8bd0791bb6), and V2 does not
    // yet collect dynamic filters from such a build. V2 support is a tracked follow-up.
    private static final Map<String, Map<Integer, Pattern>> STOCK_FALLBACKS = ImmutableMap.of(
            "tpcds/q64", ImmutableMap.of(2, PARTITIONED_DYNAMIC_FILTER),
            "tpcds/q75", ImmutableMap.of(1, PARTITIONED_DYNAMIC_FILTER));
    // Statements whose every planned task enters every driver on V2, except in the stages of STOCK_FALLBACKS, even
    // where the replay judges they may stop early
    private static final Set<String> EXACT_ROUTES = ImmutableSet.of(
            "clickbench/c10",
            "clickbench/c22",
            "clickbench/c23",
            "clickbench/c29",
            "tpcds/q06",
            "tpcds/q18",
            "tpcds/q22",
            "tpcds/q23a",
            "tpcds/q23b",
            "tpcds/q27",
            "tpcds/q28",
            "tpcds/q30",
            "tpcds/q36",
            "tpcds/q38",
            "tpcds/q47",
            "tpcds/q49",
            "tpcds/q51",
            "tpcds/q58",
            "tpcds/q61",
            "tpcds/q67",
            "tpcds/q70",
            "tpcds/q75",
            "tpcds/q80",
            "tpcds/q86",
            "tpcds/q97",
            "tpch/q15");
    // Statements whose fact table scans consume the dynamic filters of partitioned joins: each
    // runs at least one such scan and its exact route, even where the replay judges it may stop early
    private static final Set<String> DYNAMIC_FILTER_SCANS = ImmutableSet.of(
            "tpcds/q03",
            "tpcds/q21",
            "tpcds/q37",
            "tpcds/q42",
            "tpcds/q43",
            "tpcds/q52",
            "tpcds/q55",
            "tpcds/q62",
            "tpcds/q66",
            "tpcds/q76",
            "tpcds/q79",
            "tpcds/q82",
            "tpcds/q99");
    // Statements whose V2 tasks probe with the page hash join or nested-loop join, with the probe
    // operator: each runs its exact route, and every driver of each probe pipeline entered V2
    private static final Map<String, String> BATCH_PROBES = ImmutableMap.<String, String>builder()
            .put("tpcds/q07", "HashJoinOperator")
            .put("tpcds/q13", "HashJoinOperator")
            .put("tpcds/q15", "HashJoinOperator")
            .put("tpcds/q17", "HashJoinOperator")
            .put("tpcds/q19", "HashJoinOperator")
            .put("tpcds/q25", "HashJoinOperator")
            .put("tpcds/q26", "HashJoinOperator")
            .put("tpcds/q29", "HashJoinOperator")
            .put("tpcds/q33", "HashJoinOperator")
            .put("tpcds/q34", "HashJoinOperator")
            .put("tpcds/q39a", "HashJoinOperator")
            .put("tpcds/q39b", "HashJoinOperator")
            .put("tpcds/q40", "HashJoinOperator")
            .put("tpcds/q46", "HashJoinOperator")
            .put("tpcds/q48", "HashJoinOperator")
            .put("tpcds/q50", "HashJoinOperator")
            .put("tpcds/q56", "HashJoinOperator")
            .put("tpcds/q60", "HashJoinOperator")
            .put("tpcds/q68", "HashJoinOperator")
            .put("tpcds/q71", "HashJoinOperator")
            .put("tpcds/q73", "HashJoinOperator")
            .put("tpcds/q84", "HashJoinOperator")
            .put("tpcds/q85", "HashJoinOperator")
            .put("tpch/q07", "HashJoinOperator")
            .put("tpch/q09", "HashJoinOperator")
            .put("tpch/q13", "HashJoinOperator")
            .put("tpch/q19", "HashJoinOperator")
            .put("tpch/q03", "HashJoinOperator")
            .put("tpch/q04", "HashJoinOperator")
            .put("tpch/q05", "HashJoinOperator")
            .put("tpch/q08", "HashJoinOperator")
            .put("tpch/q10", "HashJoinOperator")
            .put("tpch/q12", "HashJoinOperator")
            .put("tpch/q18", "HashJoinOperator")
            .put("tpcds/q09", "NestedLoopJoinOperator")
            .put("tpcds/q28", "NestedLoopJoinOperator")
            .put("tpcds/q61", "NestedLoopJoinOperator")
            .put("tpch/q11", "NestedLoopJoinOperator")
            .buildOrThrow();
    // The stage of a partitioned join that probes a remote source, builds from a gathered one and
    // sends its output on, by pipeline
    private static final List<List<String>> STOCK_REMOTE_JOIN = ImmutableList.of(
            ImmutableList.of("ExchangeOperator", "LocalExchangeSinkOperator"),
            ImmutableList.of("LocalExchangeSourceOperator", "DynamicFilterSourceOperator", "HashBuilderOperator"),
            ImmutableList.of("ExchangeOperator", "LookupJoinOperator", "PartitionedOutputOperator"));
    private static final List<List<String>> V2_REMOTE_JOIN = ImmutableList.of(
            ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
            ImmutableList.of("LocalExchangeSource", "HashBuilderSink"),
            ImmutableList.of("RemoteExchangeSource", "HashJoinOperator", "PartitionedOutputSink"));

    private EngineParity parity;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return createReplayRunner();
    }

    private static DistributedQueryRunner createReplayRunner()
            throws Exception
    {
        // V2 is on for the cluster; statements outside a parity arm stay on stock
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema("tiny")
                .setSystemProperty(V2_EXECUTION_ENABLED, "false")
                .build();
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(2)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                // Cleanup checks read every task's final state, which the default purges after 10 seconds
                .addExtraProperty("task.info.max-age", "1m")
                .build();
        try {
            queryRunner.installPlugin(new TpchPlugin());
            // As in the product test environment. With doubles, q15 compares two sums added in
            // different orders for equality, and either engine may lose its row.
            queryRunner.createCatalog("tpch", "tpch", ImmutableMap.of("tpch.double-type-mapping", "DECIMAL"));
            queryRunner.installPlugin(new TpcdsPlugin());
            queryRunner.createCatalog("tpcds", "tpcds");
            queryRunner.installPlugin(new MemoryPlugin());
            queryRunner.createCatalog("memory", "memory");
            queryRunner.execute("CREATE SCHEMA memory.tpcds_tiny");
            for (Object table : queryRunner.execute("SHOW TABLES FROM tpcds.tiny").getOnlyColumnAsSet()) {
                copyTpcdsTable(queryRunner, (String) table);
            }
            queryRunner.execute("CREATE SCHEMA memory.clickbench");
            queryRunner.execute(read("/v2/clickbench/hits_raw.sql", ImmutableMap.of()));
            return queryRunner;
        }
        catch (Exception e) {
            throw closeAllSuppress(e, queryRunner);
        }
    }

    private static void copyTpcdsTable(QueryRunner queryRunner, String table)
    {
        for (int attempt = 1; ; attempt++) {
            try {
                queryRunner.execute("DROP TABLE IF EXISTS memory.tpcds_tiny." + table);
                queryRunner.execute("CREATE TABLE memory.tpcds_tiny.%s AS SELECT * FROM tpcds.tiny.%s".formatted(table, table));
                return;
            }
            catch (RuntimeException e) {
                String failure = getStackTraceAsString(e);
                if (attempt == TPCDS_COPY_ATTEMPTS || !failure.contains("\"java.text.DecimalFormatSymbols.getLocale()\" is null") || !failure.contains("at io.trino.tpcds.")) {
                    throw e;
                }
                log.info("Copying TPC-DS table %s hit the generator race on attempt %s", table, attempt);
            }
        }
    }

    @BeforeAll
    public void createParity()
    {
        parity = new EngineParity(getDistributedQueryRunner(), getSession(), Optional.empty());
    }

    /**
     * Replays each statement on stock and V2, in that order, before anything is checked. V2 is then
     * checked against stock with {@link #assertMatchesStock}, and its route with
     * {@link #assertCoverage}. Both are checked, with each verdict logged, before the first failure
     * is thrown, so a failure of one cannot hide what the other showed.
     */
    @ParameterizedTest
    @MethodSource("statements")
    public void testBatchReplay(String name)
    {
        replayBatch(name, ImmutableMap.of());
    }

    /**
     * Statements with a join that has an empty side on the tiny schema, with join short circuit off.
     * One of the semi join builds of TPC-DS q95 is empty, so by default every engine cancels the
     * stages feeding its probe. TPC-DS q24a and q24b compare each customer's spending at a store
     * with a fraction of the average, which a cross join broadcasts. The cross join's probe is empty,
     * so by default it may end before the stage computing the average finishes, and that stage ends
     * canceled on stock in most runs but not all. TPC-H q17's filter on part matches no row, so its
     * join's build is empty, and by default the probe may end before a stage scanning lineitem
     * finishes, which ends canceled on stock in some runs. The corpus therefore replays q17, q24a
     * and q24b only here. With short circuit off, no join ends early, and every task meets the exact
     * route.
     */
    @ParameterizedTest
    @MethodSource("statementsWithoutJoinShortCircuit")
    public void testBatchReplayWithoutJoinShortCircuit(String name)
    {
        Outcome v2 = replayBatch(name, ImmutableMap.of(JOIN_SHORT_CIRCUIT_ENABLED, "false"));
        assertExactRoute("%s V2: %s".formatted(name, v2.queryId()), v2, ImmutableMap.of());
    }

    // Replays the statement on stock and V2 and returns the V2 run
    private Outcome replayBatch(String name, Map<String, String> session)
    {
        String sql = sql(name);
        QualificationCase.Builder builder = replayCase(name, sql, session);
        QualificationCase completes = builder.build();
        QualificationCase stopsEarly = builder.stopsEarly().build();

        Outcome stock = run(name, "stock", completes, STOCK);
        Outcome v2 = run(name, "V2", completes, V2);
        Supplier<Outcome> stockRepeat = once(name + " stock repeat", () -> run(name, "stock repeat", completes, STOCK));
        Supplier<List<MaterializedRow>> unlimited = once(name + " without LIMIT", () -> withoutLimit(name, sql));

        List<Throwable> failures = new ArrayList<>();
        try {
            boolean early = mayStopEarly(sql, stock, v2, stockRepeat);
            assertMatchesStock(name, early ? stopsEarly : completes, stock, v2, stockRepeat, unlimited);
            // With no task canceled, every join read its whole build, even under a LIMIT
            if (stock.errorCode().isEmpty() && !canceledTasks(stock) && !canceledTasks(v2)) {
                assertSameCollectedFilters(name, stock, v2);
            }
            if (v2.errorCode().isEmpty()) {
                int scans = assertDynamicFilterScans(name, v2, early && !DYNAMIC_FILTER_SCANS.contains(name));
                if (DYNAMIC_FILTER_SCANS.contains(name)) {
                    assertThat(scans).describedAs("%s: scans of %s that consume a dynamic filter", name, v2.queryId()).isPositive();
                }
            }
            log.info("Replay %s V2 checks passed%s", name, early ? " as a statement that may stop early" : "");
        }
        catch (AssertionError | RuntimeException e) {
            log.info("Replay %s V2 checks failed: %s", name, String.valueOf(e.getMessage()).lines().findFirst().orElse(""));
            failures.add(e);
        }
        try {
            assertCoverage(name, "V2", v2);
            if (EXACT_ROUTES.contains(name) || DYNAMIC_FILTER_SCANS.contains(name) || BATCH_PROBES.containsKey(name)) {
                assertExactRoute("%s V2: %s".formatted(name, v2.queryId()), v2, STOCK_FALLBACKS.getOrDefault(name, ImmutableMap.of()));
            }
            if (name.equals("tpcds/q90")) {
                assertEnteredCrossJoinProbes(name, stock, v2);
            }
            if (BATCH_PROBES.containsKey(name)) {
                assertBatchProbes("%s: %s".formatted(name, v2.queryId()), v2, BATCH_PROBES.get(name));
            }
        }
        catch (AssertionError | RuntimeException e) {
            log.info("Replay %s V2 coverage failed: %s", name, String.valueOf(e.getMessage()).lines().findFirst().orElse(""));
            failures.add(e);
        }
        if (!failures.isEmpty()) {
            Throwable first = failures.getFirst();
            failures.stream().skip(1).forEach(first::addSuppressed);
            throwIfUnchecked(first);
            throw new AssertionError(first);
        }
        return v2;
    }

    /**
     * Every task of the V2 run reports V2 with no fallback, except that each task of a stage in
     * {@link #STOCK_FALLBACKS} reports stock with a matching reason. Only a task that ended before it
     * received a plan may report no engine, as it ran nothing on either.
     */
    private static void assertCoverage(String name, String arm, Outcome outcome)
    {
        Map<Integer, Pattern> fallbacks = STOCK_FALLBACKS.getOrDefault(name, ImmutableMap.of());
        List<TaskRoute> unexpected = outcome.route().tasks().stream()
                .filter(task -> {
                    if (task.neverPlanned() && task.engine().isEmpty() && task.fallback().isEmpty()) {
                        return false;
                    }
                    Pattern fallback = fallbacks.get(task.stage());
                    if (fallback == null) {
                        return !task.engine().equals(Optional.of("v2")) || task.fallback().isPresent();
                    }
                    return !task.engine().equals(Optional.of("stock")) || !task.fallback().map(reason -> fallback.matcher(reason).matches()).orElse(false);
                })
                .collect(toImmutableList());
        assertThat(unexpected)
                .describedAs("%s %s: tasks of %s on an unexpected engine\n%s", name, arm, outcome.queryId(), describe(outcome.route()))
                .isEmpty();
    }

    /**
     * Each scan under a filter that reads a dynamic filter reads in batches and filters them in the
     * same pipeline, and each filter it reads comes from a join or a semi join. Whether a domain
     * arrives before a scan reads its rows depends on timing, so the rows the scans and their row
     * filters kept are only logged. A statement that may stop early may cancel a scan's tasks before
     * they run, so only one that completes must have run each scan.
     */
    private int assertDynamicFilterScans(String name, Outcome outcome, boolean early)
    {
        String where = "%s: %s".formatted(name, outcome.queryId());
        Set<DynamicFilterId> joinFilters = stages(outcome).stream()
                .flatMap(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class, SemiJoinNode.class).findAll().stream())
                .flatMap(node -> switch (node) {
                    case JoinNode join -> join.getDynamicFilters().keySet().stream();
                    case SemiJoinNode semiJoin -> semiJoin.getDynamicFilterId().stream();
                    default -> Stream.<DynamicFilterId>empty();
                })
                .collect(toImmutableSet());
        int scans = 0;
        for (StageInfo stage : stages(outcome)) {
            for (PlanNode node : searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(FilterNode.class).findAll()) {
                FilterNode filter = (FilterNode) node;
                List<DynamicFilterId> consumed = DynamicFilters.extractDynamicFilters(filter.getPredicate()).dynamicConjuncts().stream()
                        .map(DynamicFilters.Descriptor::getId)
                        .collect(toImmutableList());
                if (consumed.isEmpty() || !(filter.getSource() instanceof TableScanNode scan)) {
                    continue;
                }
                scans++;
                String scanWhere = "%s: scan %s under filter %s in stage %s".formatted(where, scan.getId(), filter.getId(), stage.stageId().id());
                assertThat(joinFilters).describedAs("%s: filters of the joins", scanWhere).containsAll(consumed);
                ImmutableList.Builder<List<OperatorStats>> scanPipelines = ImmutableList.builder();
                for (TaskInfo task : stage.tasks()) {
                    for (PipelineStats pipeline : task.stats().pipelines()) {
                        List<OperatorStats> operators = pipeline.getOperatorSummaries();
                        if (operators.stream().noneMatch(operator -> operator.getPlanNodeId().equals(scan.getId()))) {
                            continue;
                        }
                        // A statement that may stop early can cancel a task while it binds this scan's pipeline. A driver
                        // binds the source first and checks for the cancel before it binds each later operator, so the
                        // pipeline can end with only its source bound, and that source read nothing.
                        if (early && operators.size() == 1 && incompleteStartup(outcome.route(), task.taskStatus().taskId(), pipeline.getPipelineId())) {
                            assertThat(operators.getFirst().getOperatorType()).describedAs("%s\n%s", scanWhere, describe(outcome.route())).isEqualTo("TableScanBatchSource");
                            continue;
                        }
                        scanPipelines.add(operators);
                    }
                }
                List<List<OperatorStats>> pipelines = scanPipelines.build();
                if (!early) {
                    assertThat(pipelines).describedAs(scanWhere).isNotEmpty();
                }
                assertThat(pipelines).describedAs("%s\n%s", scanWhere, describe(outcome.route())).allSatisfy(operators -> {
                    assertThat(operators).extracting(OperatorStats::getOperatorType).describedAs(scanWhere).startsWith("TableScanBatchSource", "FilterOperator");
                    assertThat(operators.get(1).getPlanNodeId()).describedAs(scanWhere).isEqualTo(filter.getId());
                });
                log.info("Replay %s batch dynamic filter scan: filters %s, splits under a dynamic filter %s, rows read %s, rows the row filter kept %s",
                        scanWhere,
                        consumed,
                        pipelines.stream().mapToLong(operators -> operators.getFirst().getDynamicFilterSplitsProcessed()).sum(),
                        pipelines.stream().mapToLong(operators -> operators.getFirst().getOutputPositions()).sum(),
                        pipelines.stream()
                                .map(operators -> operators.get(1).getMetrics().getMetrics().get(DYNAMIC_FILTER_OUTPUT_POSITIONS))
                                .filter(Objects::nonNull)
                                .map(Object::toString)
                                .collect(joining(",", "[", "]")));
            }
        }
        return scans;
    }

    /**
     * Whether canceling, aborting or failing the task stopped this pipeline during startup, before
     * any driver bound its sink, as
     * {@link ExecutionEvidence#incompleteStartup(TaskRoute, PipelineRoute)} reads it from the
     * outcome's route.
     */
    private static boolean incompleteStartup(ExecutionRoute route, TaskId taskId, int pipelineId)
    {
        return route.tasks().stream()
                .filter(task -> task.taskId().equals(taskId))
                .anyMatch(task -> task.pipelines().stream()
                        .filter(pipeline -> pipeline.pipelineId() == pipelineId)
                        .anyMatch(pipeline -> ExecutionEvidence.incompleteStartup(task, pipeline)));
    }

    private static void assertBatchProbes(String where, Outcome outcome, String probeOperator)
    {
        List<PipelineRoute> probes = outcome.route().tasks().stream()
                .flatMap(task -> task.pipelines().stream())
                .filter(pipeline -> pipeline.operators().stream().anyMatch(operator -> operator.operatorType().equals(probeOperator)))
                .collect(toImmutableList());
        assertThat(probes).describedAs("%s: pipelines that probe with the join", where).isNotEmpty();
        for (PipelineRoute pipeline : probes) {
            assertThat(pipeline.driverStartedEvents())
                    .describedAs("%s: driver entries of pipeline %s %s", where, pipeline.pipelineId(), pipeline.operators().stream().map(OperatorStep::operatorType).toList())
                    .isEqualTo(pipeline.totalDrivers());
        }
        log.info("Replay %s %s: %s probe pipelines, operators %s",
                where,
                probeOperator,
                probes.size(),
                probes.stream()
                        .map(pipeline -> pipeline.operators().stream().map(OperatorStep::operatorType).collect(joining(",")))
                        .distinct()
                        .sorted()
                        .collect(joining(" | ", "[", "]")));
    }

    /**
     * Store sales probing store returns in an inner join partitioned on several INTEGER keys, with a
     * dynamic filter on each build key, which V2 runs in every task: q50 on three keys and q93 on two.
     * The tiny schema has only one reason, so q93 returns no rows, and either engine may end its join
     * early, as stock did; the corpus replays q93 unchanged. Two controls witness its join instead,
     * and say nothing of the route of the corpus statement: q93 with no join ending early on an empty
     * build, and q93 naming the one reason, so the join matches rows.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("multiKeyIntegerJoins")
    public void testMultiKeyIntegerJoin(String name, String sql, Map<String, String> session, int keys, boolean matches)
    {
        Comparison comparison = replay(name, sql, session);
        assertSucceeded(name, comparison);

        JoinStage stock = multiKeyJoin(name, comparison.stock(), keys);
        JoinStage v2 = multiKeyJoin(name, comparison.v2(), keys);
        String where = "%s: join %s of %s in stage %s".formatted(name, v2.join().getId(), comparison.v2().queryId(), v2.stage());
        assertThat(v2.join().getId()).describedAs(where).isEqualTo(stock.join().getId());

        // Every planned task runs on V2
        assertExactRoute(where, comparison.v2(), ImmutableMap.of());

        // Each arm collects the filter of each build key. The memory connector lists no split of the probe
        // scan until the coordinator holds them all, and the final stats keep what it holds when the
        // query ends, so this does not depend on timing.
        assertCollectedFilters(name, where, comparison.stock(), stock.join());
        assertCollectedFilters(name, where, comparison.v2(), v2.join());

        // Both arms finish the join stage, with as many tasks and drivers in each pipeline
        assertStageMatched(where, comparison, stock.stage(), v2.stage());
        for (TaskRoute task : stock.tasks()) {
            assertEqualsIgnoreOrder(pipelines(task), STOCK_REMOTE_JOIN, "%s: pipelines of %s".formatted(where, task.taskId()));
        }
        for (TaskRoute task : v2.tasks()) {
            assertEqualsIgnoreOrder(pipelines(task), V2_REMOTE_JOIN, "%s: pipelines of %s".formatted(where, task.taskId()));
        }

        // The V2 join reads and keeps as many rows as stock's
        List<Long> rows = operatorRows(stock.tasks(), "LookupJoinOperator");
        assertThat(operatorRows(v2.tasks(), "HashJoinOperator")).describedAs(where).isEqualTo(rows);
        // Rows the join kept do not show that the statement matched past it, so the answer must too. The
        // replay found V2's answer equal to stock's.
        int answer = comparison.stock().result().orElseThrow().getRowCount();
        if (matches) {
            assertThat(rows.get(1)).describedAs("%s: rows the join kept", where).isPositive();
            assertThat(answer).describedAs("%s: rows of %s", name, comparison.stock().queryId()).isPositive();
        }
        else {
            assertThat(answer).describedAs("%s: rows of %s", name, comparison.stock().queryId()).isZero();
        }
    }

    /**
     * Broadcast cross joins that build their own dynamic filters. TPC-H Q22 compares each customer's
     * balance with the average balance: the customer scan probes the join in a source-distributed
     * fragment and consumes the join's filter, waiting for the build. TPC-DS q54 bounds month
     * sequences by two scalar subqueries in a hash-distributed fragment with no scan, so only other
     * stages consume those filters. V2 gives stock's exact answer, and the coordinator collects the
     * domains stock collects, except that it may miss a filter V2 applied in the join's own stage,
     * see {@link #appliedInJoinStage}. Every task of the join stage finishes on V2, with every
     * driver completed.
     * <p>
     * A run that completes runs every planned task on V2 by the exact route. On this data q54 cancels
     * upstream tasks on stock in the same run, so the replay's early-stop rule judges it may stop
     * early, as it does in {@link #testBatchReplay}, and the exact route, which suits only a statement
     * that completes, cannot hold on any engine. Such a run proves instead that no task falls back or
     * reports another engine, and every task it did not cancel meets the exact route, see
     * {@link EngineParity#assertV2Route}.
     */
    @ParameterizedTest
    @MethodSource("crossJoinDynamicFilters")
    public void testCrossJoinDynamicFilters(String name, String partitioning, int joins)
    {
        ReplayRun run = replayRun(name, sql(name), ImmutableMap.of());
        Comparison comparison = run.comparison();
        assertSucceeded(name, comparison);

        CrossJoins stock = crossJoins(name, comparison.stock());
        CrossJoins v2 = crossJoins(name, comparison.v2());
        String where = "%s: stage %s of %s".formatted(name, v2.stage(), comparison.v2().queryId());
        assertThat(v2.joins()).describedAs(where).extracting(JoinNode::getId).isEqualTo(stock.joins().stream().map(JoinNode::getId).toList());
        assertThat(v2.partitioning().toString()).describedAs(where).isEqualTo(partitioning);
        assertReplicatedCrossJoins(where, v2, joins);

        assertV2Route(run.testCase(), where, comparison.v2());
        assertBatchProbes(where, comparison.v2(), "NestedLoopJoinOperator");
        assertThat(v2.tasks()).describedAs("%s\n%s", where, describe(comparison.v2().route())).isNotEmpty().allSatisfy(task -> {
            assertThat(task.state()).isEqualTo(FINISHED);
            assertThat(task.engine()).contains("v2");
            assertThat(task.fallback()).isEmpty();
            assertThat(task.pipelines()).allSatisfy(pipeline -> {
                assertThat(pipeline.completedDrivers()).isEqualTo(pipeline.totalDrivers());
                assertThat(pipeline.driverStartedEvents()).isEqualTo(pipeline.totalDrivers());
            });
            List<String> operators = task.pipelines().stream()
                    .flatMap(pipeline -> pipeline.operators().stream())
                    .map(OperatorStep::operatorType)
                    .toList();
            assertThat(operators).filteredOn("NestedLoopBuildSink"::equals).hasSize(joins);
            assertThat(operators).filteredOn("NestedLoopJoinOperator"::equals).hasSize(joins);
        });

        Set<DynamicFilterId> appliedInJoinStage = appliedInJoinStage(comparison.v2());
        for (JoinNode join : v2.joins()) {
            assertThat(join.getDynamicFilters()).describedAs(where).isNotEmpty();
            Map<DynamicFilterId, String> domains = filterDomains(comparison.stock(), join);
            assertThat(domains.keySet()).describedAs("%s: filters stock collected for join %s", where, join.getId()).isEqualTo(join.getDynamicFilters().keySet());
            Map<DynamicFilterId, String> v2Domains = filterDomains(comparison.v2(), join);
            assertThat(domains).describedAs("%s: domains V2 collected for join %s", where, join.getId()).containsAllEntriesOf(v2Domains);
            assertThat(Sets.difference(domains.keySet(), v2Domains.keySet()))
                    .describedAs("%s: filters of join %s the coordinator missed on V2, which must have been applied in the join's own stage", where, join.getId())
                    .isSubsetOf(appliedInJoinStage);
        }
    }

    public static List<Arguments> crossJoinDynamicFilters()
    {
        return ImmutableList.of(
                Arguments.of("tpch/q22", SOURCE_DISTRIBUTION.toString(), 1),
                Arguments.of("tpcds/q54", FIXED_HASH_DISTRIBUTION.toString(), 2));
    }

    private static void assertReplicatedCrossJoins(String where, CrossJoins arm, int joins)
    {
        assertThat(arm.partitioning()).describedAs(where).isNotEqualTo(SINGLE_DISTRIBUTION);
        assertThat(arm.joins()).describedAs(where).hasSize(joins).allSatisfy(join -> {
            assertThat(join.getDistributionType()).contains(REPLICATED);
            assertThat(join.getRight()).isInstanceOfSatisfying(ExchangeNode.class, build -> {
                assertThat(build.getScope()).isEqualTo(LOCAL);
                assertThat(build.getType()).isEqualTo(GATHER);
                assertThat(getOnlyElement(build.getSources())).isInstanceOfSatisfying(RemoteSourceNode.class, remote ->
                        assertThat(remote.getExchangeType()).isEqualTo(REPLICATE));
            });
        });
    }

    private Comparison replay(String name, String sql, Map<String, String> session)
    {
        return replayRun(name, sql, session).comparison();
    }

    // A replay, and the case its arms were checked as, marked to stop early when the replay's early-stop rule holds
    private record ReplayRun(Comparison comparison, QualificationCase testCase) {}

    private ReplayRun replayRun(String name, String sql, Map<String, String> session)
    {
        QualificationCase.Builder builder = replayCase(name, sql, session);
        QualificationCase completes = builder.build();
        QualificationCase stopsEarly = builder.stopsEarly().build();

        Outcome stock = run(name, "stock", completes, STOCK);
        Outcome v2 = run(name, "V2", completes, V2);
        // Each question that needs a second stock observation runs its own repeat
        Supplier<Outcome> stockRepeat = () -> run(name, "stock repeat", completes, STOCK);
        QualificationCase testCase = mayStopEarly(sql, stock, v2, stockRepeat) ? stopsEarly : completes;
        assertMatchesStock(name, testCase, stock, v2, stockRepeat, () -> withoutLimit(name, sql));
        return new ReplayRun(new Comparison(stock, v2), testCase);
    }

    private static QualificationCase.Builder replayCase(String name, String sql, Map<String, String> session)
    {
        QualificationCase.Builder builder = statement(name.replace('/', '_'), sql)
                .expect(plannerScope())
                // Compared after the runs, once it is known whether the statement stops early
                .unstableParallelism();
        session.forEach(builder::session);
        if (TIED_LIMITS.containsKey(name)) {
            builder.incomparableResult();
        }
        return builder;
    }

    // The checks of the replay, in their order, of one V2 arm against stock
    private static void assertMatchesStock(String name, QualificationCase testCase, Outcome stock, Outcome v2, Supplier<Outcome> stockRepeat, Supplier<List<MaterializedRow>> unlimited)
    {
        // Answers first, so a failure of the checks below says the answers matched
        assertSameOutcome(testCase, stock, v2);
        if (TIED_LIMITS.containsKey(name) && stock.errorCode().isEmpty()) {
            assertLegalTies(name, TIED_LIMITS.get(name), unlimited.get(), stock, v2);
        }
        assertTerminalStates(testCase, stock);
        assertSentRows(testCase, stock);
        assertEvidence(testCase, stock, disabled());
        assertTerminalStates(testCase, v2);
        assertSentRows(testCase, v2);
        assertEvidence(testCase, v2, testCase.expectation());
        if (!testCase.stopsEarly()) {
            assertSameParallelism(name, stock, v2, stockRepeat);
        }
        else {
            assertSameFinishedWidths(name, stock, v2, stockRepeat);
        }
    }

    // Runs the work on first use only. Work that failed is not run again, so shared work never becomes a retry.
    private static <T> Supplier<T> once(String description, Supplier<T> work)
    {
        AtomicBoolean started = new AtomicBoolean();
        return Suppliers.memoize(() -> {
            checkState(!started.getAndSet(true), "%s failed and is not run again", description);
            return work.get();
        });
    }

    // A matching error qualifies the general replay, but not a route
    private static void assertSucceeded(String name, Comparison comparison)
    {
        for (Outcome outcome : ImmutableList.of(comparison.stock(), comparison.v2())) {
            assertThat(outcome.errorCode()).describedAs("%s: error of %s\n%s", name, outcome.queryId(), outcome.failure().orElse("")).isEmpty();
        }
    }

    private record JoinStage(int stage, JoinNode join, List<TaskRoute> tasks) {}

    // The statement's one join that matches, and the tasks of its stage
    private JoinStage joinStage(String name, Outcome outcome, Predicate<JoinNode> matches)
    {
        List<JoinStage> joins = joinStages(outcome, matches);
        assertThat(joins).describedAs("%s: matching joins of %s", name, outcome.queryId()).hasSize(1);
        return getOnlyElement(joins);
    }

    // The statement's joins that match, each with the tasks of its stage
    private List<JoinStage> joinStages(Outcome outcome, Predicate<JoinNode> matches)
    {
        return stages(outcome).stream()
                .flatMap(stage -> searchFrom(stage.plan().getRoot())
                        .where(node -> node instanceof JoinNode join && matches.test(join))
                        .findAll().stream()
                        .map(join -> new JoinStage(
                                stage.stageId().id(),
                                (JoinNode) join,
                                stageTasks(outcome, stage.stageId().id()))))
                .collect(toImmutableList());
    }

    /**
     * TPC-DS q90 crosses two counts in its single-node output fragment and divides by the second,
     * which is zero in the tiny schema, so both engines fail after the join. V2 runs the join stage
     * stock runs, and each of its tasks entered the driver of its probe pipeline.
     */
    private void assertEnteredCrossJoinProbes(String name, Outcome stock, Outcome v2)
    {
        CrossJoins expected = crossJoins(name, stock);
        CrossJoins actual = crossJoins(name, v2);
        String where = "%s: join %s of %s in stage %s".formatted(name, actual.top().getId(), v2.queryId(), actual.stage());
        assertThat(actual.top().getId()).describedAs(where).isEqualTo(expected.top().getId());
        assertThat(actual.tasks()).describedAs("%s\n%s", where, describe(v2.route())).isNotEmpty().allSatisfy(task -> assertThat(task.pipelines())
                .filteredOn(pipeline -> pipeline.operators().stream().anyMatch(operator -> operator.operatorType().equals("NestedLoopJoinOperator")))
                .singleElement()
                .satisfies(probe -> assertThat(probe.driverStartedEvents()).isPositive()));
    }

    private record CrossJoins(int stage, PartitioningHandle partitioning, List<JoinNode> joins, List<TaskRoute> tasks)
    {
        // The join that no other join probes, which local planning reaches first
        JoinNode top()
        {
            return getOnlyElement(joins.stream()
                    .filter(join -> joins.stream().noneMatch(other -> other.getLeft().getId().equals(join.getId())))
                    .toList());
        }
    }

    // The cross joins of the statement's one stage with cross joins, and the tasks of that stage
    private CrossJoins crossJoins(String name, Outcome outcome)
    {
        StageInfo stage = matchingStage(name, outcome, "cross joins", node -> node instanceof JoinNode join && join.isCrossJoin());
        List<JoinNode> joins = searchFrom(stage.plan().getRoot())
                .where(node -> node instanceof JoinNode join && join.isCrossJoin())
                .findAll().stream()
                .map(JoinNode.class::cast)
                .collect(toImmutableList());
        return new CrossJoins(stage.stageId().id(), stage.plan().getPartitioning(), joins, stageTasks(outcome, stage.stageId().id()));
    }

    private List<StageInfo> stages(Outcome outcome)
    {
        return parity.stages(outcome);
    }

    // The statement's one stage with a plan node that matches
    private StageInfo matchingStage(String name, Outcome outcome, String description, Predicate<PlanNode> matches)
    {
        List<StageInfo> stages = stages(outcome).stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).where(matches).matches())
                .collect(toImmutableList());
        assertThat(stages).describedAs("%s: stages of %s with %s", name, outcome.queryId(), description).hasSize(1);
        return getOnlyElement(stages);
    }

    private static List<TaskRoute> stageTasks(Outcome outcome, int stage)
    {
        return outcome.route().stageTasks(stage);
    }

    /**
     * The statement's one join on several keys: store sales probing store returns, with no residual
     * filter. Its SQL may say LEFT JOIN, as q93 does, but a later condition on store returns keeps
     * only matched rows, so the plan is an inner join with the same sides.
     */
    private JoinStage multiKeyJoin(String name, Outcome outcome, int keys)
    {
        JoinStage stage = joinStage(name, outcome, join -> join.getCriteria().size() > 1);
        JoinNode join = stage.join();
        String where = "%s: join %s of %s".formatted(name, join.getId(), outcome.queryId());
        assertRemoteIntegerJoin(where, join, keys);
        assertThat(join.getFilter()).describedAs(where).isEmpty();
        assertThat(join.getLeft().getOutputSymbols()).describedAs(where).allSatisfy(symbol -> assertThat(symbol.name()).startsWith("ss_"));
        assertThat(join.getRight().getOutputSymbols()).describedAs(where).allSatisfy(symbol -> assertThat(symbol.name()).startsWith("sr_"));
        return stage;
    }

    /**
     * An inner join partitioned on INTEGER keys, probing a repartitioned remote source and building
     * from a gathered one, with a dynamic filter on each build key.
     */
    private static void assertRemoteIntegerJoin(String where, JoinNode join, int keys)
    {
        assertThat(join.getType()).describedAs(where).isEqualTo(INNER);
        assertThat(join.getCriteria()).describedAs(where).hasSize(keys).allSatisfy(clause -> {
            assertThat(clause.getLeft().type()).isEqualTo(INTEGER);
            assertThat(clause.getRight().type()).isEqualTo(INTEGER);
        });
        assertEqualsIgnoreOrder(join.getDynamicFilters().values(), buildKeys(join), where);
        assertRemoteInputs(where, join);
    }

    // Partitioned, probing a repartitioned remote source and building from one gathered remote source
    private static void assertRemoteInputs(String where, JoinNode join)
    {
        assertThat(join.getDistributionType()).describedAs(where).contains(PARTITIONED);
        assertThat(join.getLeft()).describedAs(where).isInstanceOfSatisfying(RemoteSourceNode.class, probe ->
                assertThat(probe.getExchangeType()).isEqualTo(REPARTITION));
        assertThat(join.getRight()).describedAs(where).isInstanceOfSatisfying(ExchangeNode.class, build -> {
            assertThat(build.getScope()).isEqualTo(LOCAL);
            assertThat(build.getType()).isEqualTo(GATHER);
            assertThat(getOnlyElement(build.getSources())).isInstanceOfSatisfying(RemoteSourceNode.class, remote ->
                    assertThat(remote.getExchangeType()).isEqualTo(REPARTITION));
        });
    }

    private static List<Symbol> buildKeys(JoinNode join)
    {
        return join.getCriteria().stream()
                .map(EquiJoinClause::getRight)
                .collect(toImmutableList());
    }

    /**
     * Each join collects the dynamic filters it collected on stock. Only the filters compare, not
     * their domains, which depend on each engine's collection limits and on which task builds which
     * keys. A filter the coordinator missed counts as collected when V2 applied it in the join's own
     * stage, see {@link #appliedInJoinStage}.
     */
    private void assertSameCollectedFilters(String name, Outcome stock, Outcome v2)
    {
        Map<PlanNodeId, Set<DynamicFilterId>> expected = collectedFilters(stock);
        Set<DynamicFilterId> appliedInJoinStage = appliedInJoinStage(v2);
        Map<PlanNodeId, Set<DynamicFilterId>> actual = collectedFilters(v2).entrySet().stream()
                .collect(toImmutableMap(Map.Entry::getKey, join -> {
                    Set<DynamicFilterId> missed = Sets.difference(Sets.intersection(expected.getOrDefault(join.getKey(), ImmutableSet.of()), appliedInJoinStage), join.getValue());
                    if (!missed.isEmpty()) {
                        log.info("Replay %s: join %s of %s applied filters %s in its own stage, inferred from filtered splits, which the coordinator had not collected when the query ended", name, join.getKey(), v2.queryId(), missed);
                    }
                    return Sets.union(join.getValue(), missed).immutableCopy();
                }));
        assertThat(actual)
                .describedAs("%s: dynamic filters collected by each join of %s, with filters it applied in the join's own stage %s, expected those of %s", name, v2.queryId(), appliedInJoinStage, stock.queryId())
                .isEqualTo(expected);
    }

    // The dynamic filters the coordinator collected, by the join that produces them
    private Map<PlanNodeId, Set<DynamicFilterId>> collectedFilters(Outcome outcome)
    {
        Set<DynamicFilterId> collected = dynamicFilters(outcome).getDynamicFilterDomainStats().stream()
                .map(DynamicFilterDomainStats::getDynamicFilterId)
                .collect(toImmutableSet());
        return stages(outcome).stream()
                .flatMap(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findAll().stream())
                .map(JoinNode.class::cast)
                .filter(join -> !join.getDynamicFilters().isEmpty())
                .collect(toImmutableMap(JoinNode::getId, join -> Sets.intersection(join.getDynamicFilters().keySet(), collected).immutableCopy()));
    }

    /**
     * The dynamic filters whose every consuming scan runs in the stage of the join that builds them
     * and opened splits under a dynamic filter that was not ALL. Such a scan waits for its own task's
     * build before it reads, so the filter was applied even when the query ended before the
     * coordinator fetched it. A filter another stage consumes reaches it only through the
     * coordinator, so it is never here. Split counts are per scan, so for a scan with several
     * filters this shows only that one arrived.
     */
    private Set<DynamicFilterId> appliedInJoinStage(Outcome outcome)
    {
        Map<DynamicFilterId, Integer> buildStages = new HashMap<>();
        Map<DynamicFilterId, List<ConsumingScan>> consumers = new HashMap<>();
        for (StageInfo stage : stages(outcome)) {
            int stageId = stage.stageId().id();
            for (PlanNode node : searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class, SemiJoinNode.class, FilterNode.class).findAll()) {
                switch (node) {
                    case JoinNode join -> join.getDynamicFilters().keySet().forEach(filter -> buildStages.put(filter, stageId));
                    case SemiJoinNode semiJoin -> semiJoin.getDynamicFilterId().ifPresent(filter -> buildStages.put(filter, stageId));
                    case FilterNode filter when filter.getSource() instanceof TableScanNode scan -> {
                        ConsumingScan consumer = new ConsumingScan(stageId, dynamicFilterSplits(stage, scan.getId()) > 0);
                        DynamicFilters.extractDynamicFilters(filter.getPredicate()).dynamicConjuncts().forEach(descriptor ->
                                consumers.computeIfAbsent(descriptor.getId(), _ -> new ArrayList<>()).add(consumer));
                    }
                    default -> {}
                }
            }
        }
        return consumers.entrySet().stream()
                .filter(filter -> buildStages.containsKey(filter.getKey()))
                .filter(filter -> filter.getValue().stream().allMatch(scan -> scan.stage() == buildStages.get(filter.getKey()) && scan.openedFilteredSplits()))
                .map(Map.Entry::getKey)
                .collect(toImmutableSet());
    }

    // A scan that consumes a dynamic filter, the stage it runs in, and whether its tasks opened splits under a dynamic filter that was not ALL
    private record ConsumingScan(int stage, boolean openedFilteredSplits) {}

    // The splits the stage's tasks opened for the scan under a dynamic filter that was not ALL
    private static long dynamicFilterSplits(StageInfo stage, PlanNodeId scan)
    {
        return stage.tasks().stream()
                .flatMap(task -> task.stats().pipelines().stream())
                .flatMap(pipeline -> pipeline.getOperatorSummaries().stream())
                .filter(operator -> operator.getPlanNodeId().equals(scan))
                .mapToLong(OperatorStats::getDynamicFilterSplitsProcessed)
                .sum();
    }

    /**
     * The join's filters are all collected. Their domains are logged, not compared: they depend on
     * each engine's collection limits and on which task builds which keys.
     */
    private void assertCollectedFilters(String name, String where, Outcome outcome, JoinNode join)
    {
        Map<DynamicFilterId, String> domains = filterDomains(outcome, join);
        log.info("Replay %s: join %s of %s collected filter domains %s", name, join.getId(), outcome.queryId(), domains);
        assertThat(domains.keySet()).describedAs(where).isEqualTo(join.getDynamicFilters().keySet());
    }

    // The domain of each of the join's filters that the coordinator collected, as the final query stats summarize it
    private Map<DynamicFilterId, String> filterDomains(Outcome outcome, JoinNode join)
    {
        return dynamicFilters(outcome).getDynamicFilterDomainStats().stream()
                .filter(domain -> join.getDynamicFilters().containsKey(domain.getDynamicFilterId()))
                .collect(toImmutableMap(DynamicFilterDomainStats::getDynamicFilterId, DynamicFilterDomainStats::getSimplifiedDomain));
    }

    private DynamicFiltersStats dynamicFilters(Outcome outcome)
    {
        return parity.queryInfo(outcome).getQueryStats().getDynamicFiltersStats();
    }

    private static List<List<String>> pipelines(TaskRoute task)
    {
        return task.pipelineTypes();
    }

    private Outcome run(String name, String arm, QualificationCase testCase, Engine engine)
    {
        Outcome outcome = parity.run(testCase, engine);
        log(name, arm, outcome);
        log.info("Replay evidence %s %s: %s", name, arm, evidence(outcome));
        return outcome;
    }

    /**
     * Whether upstream tasks may be canceled once the output no longer needs them: after a LIMIT,
     * or wherever stock itself stops early, as when an empty join build ends the probe before its
     * input. Whether such a task finishes before it is canceled is a race, so a stock repeat settles
     * a V2 cancellation that the first stock run did not show.
     */
    private static boolean mayStopEarly(String sql, Outcome stock, Outcome v2, Supplier<Outcome> stockRepeat)
    {
        return LIMIT.matcher(sql).find() || canceledEarly(stock, v2, stockRepeat);
    }

    // Whether stock canceled a task, or V2 did and a stock repeat confirms that stock can too
    private static boolean canceledEarly(Outcome stock, Outcome v2, Supplier<Outcome> stockRepeat)
    {
        return canceledTasks(stock) || (canceledTasks(v2) && canceledTasks(stockRepeat.get()));
    }

    private static boolean canceledTasks(Outcome outcome)
    {
        return outcome.errorCode().isEmpty() && outcome.route().tasks().stream().anyMatch(task -> task.state() == CANCELED);
    }

    /**
     * V2's rows are a legal answer to a LIMIT that cuts through tied rows: drawn from the
     * statement without its LIMIT, with the same number of rows and the same sort keys as stock.
     */
    private static void assertLegalTies(String name, List<Integer> sortKeyFields, List<MaterializedRow> unlimited, Outcome stock, Outcome v2)
    {
        for (Outcome outcome : ImmutableList.of(stock, v2)) {
            assertThat(ResultRows.unmatched(outcome.result().orElseThrow().getMaterializedRows(), unlimited))
                    .describedAs("%s: rows of %s outside the result without LIMIT", name, outcome.queryId())
                    .isEmpty();
        }
        assertThat(v2.result().orElseThrow().getRowCount())
                .describedAs("%s: row count of %s, expected that of %s", name, v2.queryId(), stock.queryId())
                .isEqualTo(stock.result().orElseThrow().getRowCount());
        assertEqualsIgnoreOrder(sortKeys(v2, sortKeyFields), sortKeys(stock, sortKeyFields), "%s: sort keys of %s and %s".formatted(name, v2.queryId(), stock.queryId()));
    }

    // The rows of the statement without its trailing LIMIT, from stock
    private List<MaterializedRow> withoutLimit(String name, String sql)
    {
        Matcher limit = TRAILING_LIMIT.matcher(sql);
        assertThat(limit.find()).describedAs("%s: trailing LIMIT", name).isTrue();
        return getQueryRunner().execute(getSession(), limit.replaceFirst("")).getMaterializedRows();
    }

    private static List<List<Object>> sortKeys(Outcome outcome, List<Integer> fields)
    {
        return outcome.result().orElseThrow().getMaterializedRows().stream()
                .map(row -> fields.stream().map(row::getField).toList())
                .collect(toImmutableList());
    }

    /**
     * Tasks and drivers by pipeline match, except in a stage where stock's own counts vary between runs.
     */
    private static void assertSameParallelism(String name, Outcome stock, Outcome v2, Supplier<Outcome> stockRepeat)
    {
        if (v2.driverCounts().equals(stock.driverCounts())) {
            return;
        }
        Outcome again = stockRepeat.get();
        MapDifference<String, String> difference = Maps.difference(stock.driverCounts(), again.driverCounts());
        Set<String> varying = Stream.of(difference.entriesDiffering(), difference.entriesOnlyOnLeft(), difference.entriesOnlyOnRight())
                .flatMap(entries -> entries.keySet().stream())
                .map(TestEngineCorpusReplay::stageOf)
                .collect(toImmutableSet());
        if (!varying.isEmpty()) {
            log.info("Replay %s: tasks and drivers of %s differ between stock %s and %s, so the V2 run's are not compared there\n%s\n%s", name, varying, stock.queryId(), again.queryId(), stock.driverCounts(), again.driverCounts());
        }
        assertThat(Maps.filterKeys(v2.driverCounts(), pipeline -> !varying.contains(stageOf(pipeline))))
                .describedAs("%s: tasks and drivers by pipeline of %s, expected those of %s", name, v2.queryId(), stock.queryId())
                .isEqualTo(Maps.filterKeys(stock.driverCounts(), pipeline -> !varying.contains(stageOf(pipeline))));
    }

    // The stage in "stage 1 pipeline 2"
    private static String stageOf(String pipeline)
    {
        return pipeline.substring(0, pipeline.indexOf(" pipeline"));
    }

    /**
     * For a statement that may stop early, the tasks of each stage whose tasks all finished on both
     * engines match, and so do their drivers by pipeline, except in a stage where stock's own vary between runs. A
     * canceled task stopped wherever its cancellation found it, so its stage does not compare. As
     * for a failed statement, only a task that received every split of its stage compares its
     * drivers, and only where both engines have such a task.
     */
    private static void assertSameFinishedWidths(String name, Outcome stock, Outcome v2, Supplier<Outcome> stockRepeat)
    {
        Map<Integer, StageWidths> expected = finishedWidths(stock, v2);
        Map<Integer, StageWidths> actual = finishedWidths(v2, stock);
        if (comparable(actual, expected).equals(comparable(expected, actual))) {
            return;
        }
        Outcome again = stockRepeat.get();
        Map<Integer, StageWidths> repeat = finishedWidths(again, stock);
        Map<Integer, StageWidths> finished = Maps.filterKeys(expected, actual::containsKey);
        Set<Integer> varying = Maps.difference(comparable(finished, repeat), comparable(repeat, finished)).entriesDiffering().keySet();
        if (!varying.isEmpty()) {
            log.info("Replay %s: finished stages %s of stock %s and %s differ, so the V2 run's are not compared there\n%s\n%s", name, varying, stock.queryId(), again.queryId(), expected, repeat);
        }
        assertThat(Maps.filterKeys(comparable(actual, expected), stage -> !varying.contains(stage)))
                .describedAs("%s: tasks and drivers by pipeline of each stage of %s that finished on both engines, expected those of %s", name, v2.queryId(), stock.queryId())
                .isEqualTo(Maps.filterKeys(comparable(expected, actual), stage -> !varying.contains(stage)));
    }

    // The widths of the stages both outcomes finished, with the drivers only where both have a task that received every split
    private static Map<Integer, StageWidths> comparable(Map<Integer, StageWidths> widths, Map<Integer, StageWidths> other)
    {
        return widths.entrySet().stream()
                .filter(stage -> other.containsKey(stage.getKey()))
                .collect(toImmutableMap(Map.Entry::getKey, stage -> other.get(stage.getKey()).fedDrivers().isEmpty()
                        ? new StageWidths(stage.getValue().tasks(), ImmutableSet.of())
                        : stage.getValue()));
    }

    private record StageWidths(int tasks, Set<Map<Integer, Integer>> fedDrivers) {}

    // The tasks of each stage whose tasks all finished, and the drivers by pipeline of each task that received every split its stage received on either outcome
    private static Map<Integer, StageWidths> finishedWidths(Outcome outcome, Outcome other)
    {
        Map<Integer, Set<PlanNodeId>> sources = new HashMap<>();
        Stream.concat(outcome.route().tasks().stream(), other.route().tasks().stream())
                .forEach(task -> sources.computeIfAbsent(task.stage(), _ -> new HashSet<>()).addAll(task.end().map(TaskEnd::noMoreSplits).orElse(ImmutableSet.of())));
        return outcome.route().tasks().stream()
                .collect(groupingBy(TaskRoute::stage))
                .entrySet().stream()
                .filter(stage -> stage.getValue().stream().allMatch(task -> task.state() == FINISHED))
                .collect(toImmutableMap(Map.Entry::getKey, stage -> new StageWidths(
                        stage.getValue().size(),
                        stage.getValue().stream()
                                .filter(task -> EngineParity.fed(task, sources))
                                .map(task -> task.pipelines().stream().collect(toImmutableMap(PipelineRoute::pipelineId, PipelineRoute::totalDrivers)))
                                .collect(toImmutableSet()))));
    }

    private static void log(String name, String arm, Outcome outcome)
    {
        // A task canceled before local planning has no route, so it is neither on V2 nor a fallback
        List<String> unfinishedTasks = outcome.route().tasks().stream()
                .filter(task -> task.state() != FINISHED)
                .map(task -> "%s %s%s".formatted(task.taskId(), task.state(), task.neverPlanned() ? " unplanned" : ""))
                .collect(toImmutableList());
        log.info("Replay %s %s: query %s %s, %s, unfinished tasks %s%s%s",
                name,
                arm,
                outcome.queryId(),
                outcome.errorCode().orElse("succeeded"),
                routeSummary(outcome),
                unfinishedTasks,
                arm.startsWith("V2") ? stageRoutes(outcome) : "",
                outcome.failure().map(failure -> "\n" + failure).orElse(""));
    }

    /**
     * What one arm ran, in a line the run's records are checked from: tasks by route, driver entries,
     * the batch operators V2 binds with their tasks, drivers and rows in and out,
     * the reservations its tasks last reported, and digests of its plan and of its tasks and drivers
     * by pipeline.
     */
    private String evidence(Outcome outcome)
    {
        List<TaskRoute> tasks = outcome.route().tasks();
        Map<String, List<TaskRoute>> v2Tasks = new TreeMap<>();
        for (TaskRoute task : tasks) {
            task.pipelines().stream()
                    .flatMap(pipeline -> pipeline.operators().stream())
                    .map(OperatorStep::operatorType)
                    .filter(V2_BINDINGS::containsKey)
                    .distinct()
                    .forEach(type -> v2Tasks.computeIfAbsent(type, _ -> new ArrayList<>()).add(task));
        }
        String v2Operators = v2Tasks.entrySet().stream()
                .map(entry -> {
                    List<OperatorStep> steps = entry.getValue().stream()
                            .flatMap(task -> task.pipelines().stream())
                            .flatMap(pipeline -> pipeline.operators().stream())
                            .filter(operator -> operator.operatorType().equals(entry.getKey()))
                            .collect(toImmutableList());
                    return "%s:%s/%s/%s/%s".formatted(
                            entry.getKey(),
                            entry.getValue().size(),
                            steps.stream().mapToLong(OperatorStep::drivers).sum(),
                            steps.stream().mapToLong(OperatorStep::inputPositions).sum(),
                            steps.stream().mapToLong(OperatorStep::outputPositions).sum());
                })
                .collect(joining(",", "[", "]"));
        return "query=%s error=%s rows=%s tasks=%s v2=%s fallback=%s unplanned=%s unfinished=%s entries=%s v2Operators=%s taskMemory=%s/%s plan=%s driverCounts=%s/%s".formatted(
                outcome.queryId(),
                outcome.errorCode().orElse("-"),
                outcome.result().map(result -> String.valueOf(result.getRowCount())).orElse("-"),
                tasks.size(),
                tasks.stream().filter(task -> task.engine().equals(Optional.of("v2"))).count(),
                tasks.stream().filter(task -> task.fallback().isPresent()).count(),
                tasks.stream().filter(TaskRoute::neverPlanned).count(),
                tasks.stream().filter(task -> task.state() != FINISHED).count(),
                tasks.stream().flatMap(task -> task.pipelines().stream()).mapToLong(PipelineRoute::driverStartedEvents).sum(),
                v2Operators,
                tasks.stream().flatMap(task -> task.end().stream()).mapToLong(TaskEnd::userMemoryBytes).sum(),
                tasks.stream().flatMap(task -> task.end().stream()).mapToLong(TaskEnd::revocableMemoryBytes).sum(),
                digest(plan(outcome)),
                outcome.driverCounts().size(),
                digest(outcome.driverCounts().toString()));
    }

    // Each stage's partitioning, output partitioning and plan nodes, which the V2 properties must leave unchanged
    private String plan(Outcome outcome)
    {
        return stages(outcome).stream()
                .sorted(Comparator.comparingInt(stage -> stage.stageId().id()))
                .map(stage -> Optional.ofNullable(stage.plan())
                        .map(fragment -> "stage %s %s %s %s".formatted(
                                stage.stageId().id(),
                                fragment.getPartitioning(),
                                fragment.getOutputPartitioningScheme().getPartitioning().getHandle(),
                                planNodes(fragment.getRoot())))
                        .orElse("stage %s without a plan".formatted(stage.stageId().id())))
                .collect(joining("\n"));
    }

    // The type and identifier of each plan node, with its sources in parentheses
    private static String planNodes(PlanNode node)
    {
        return node.getSources().stream()
                .map(TestEngineCorpusReplay::planNodes)
                .collect(joining(" ", "%s %s(".formatted(node.getClass().getSimpleName(), node.getId()), ")"));
    }

    private static String digest(String text)
    {
        return Hashing.sha256().hashString(text, UTF_8).toString().substring(0, 16);
    }

    // Which engine ran each stage, why V2 declined it, and the operators of each pipeline
    private static String stageRoutes(Outcome outcome)
    {
        return outcome.route().tasks().stream()
                .sorted(Comparator.comparingInt(TaskRoute::stage))
                .collect(groupingBy(
                        task -> "stage %s output=%s engine=%s fallback=%s pipelines=%s".formatted(
                                task.stage(),
                                task.output().map(Object::toString).orElse("-"),
                                task.engine().orElse("-"),
                                task.fallback().orElse("-"),
                                task.pipelines().stream()
                                        .map(pipeline -> pipeline.operators().stream().map(OperatorStep::operatorType).toList())
                                        .toList()),
                        LinkedHashMap::new,
                        counting()))
                .entrySet().stream()
                .map(stage -> "\n  %s tasks in %s".formatted(stage.getValue(), stage.getKey()))
                .collect(joining());
    }

    private static String sql(String name)
    {
        List<String> parts = Splitter.on('/').splitToList(name);
        return switch (parts.get(0)) {
            case "clickbench" -> read("/v2/clickbench/hits.sql", ImmutableMap.of()) + "\n" + CLICKBENCH.get(Integer.parseInt(parts.get(1).substring(1)) - 1);
            case "tpcds" -> read("/sql/trino/tpcds/%s.sql".formatted(parts.get(1)), ImmutableMap.of(
                    "database", "memory",
                    "schema", "tpcds_tiny",
                    "prefix", "",
                    "scale", "0.01"));
            default -> read("/sql/trino/%s/%s.sql".formatted(parts.get(0), parts.get(1)), ImmutableMap.of(
                    "database", parts.get(0),
                    "schema", "tiny",
                    "prefix", "",
                    "scale", "0.01"));
        };
    }

    public static List<String> statements()
    {
        Stream<String> tpch = IntStream.rangeClosed(1, 22)
                // Whether q17 cancels a stage is a race on every engine, see testBatchReplayWithoutJoinShortCircuit
                .filter(query -> query != 17)
                .mapToObj(query -> "tpch/q%02d".formatted(query));
        Stream<String> tpcds = IntStream.range(1, 100)
                .boxed()
                .flatMap(query -> switch (query) {
                    case 14, 23, 39 -> Stream.of("tpcds/q%02da".formatted(query), "tpcds/q%02db".formatted(query));
                    // Whether q24a and q24b cancel a stage is a race on every engine, see testBatchReplayWithoutJoinShortCircuit
                    case 24 -> Stream.of();
                    default -> Stream.of("tpcds/q%02d".formatted(query));
                });
        Stream<String> clickbench = IntStream.rangeClosed(1, CLICKBENCH.size())
                .mapToObj(query -> "clickbench/c%02d".formatted(query));
        return Stream.of(tpch, tpcds, clickbench)
                .flatMap(identity())
                .collect(toImmutableList());
    }

    public static List<String> statementsWithoutJoinShortCircuit()
    {
        return ImmutableList.of("tpch/q17", "tpcds/q24a", "tpcds/q24b", "tpcds/q95");
    }

    public static List<Arguments> multiKeyIntegerJoins()
    {
        String q93 = sql("tpcds/q93");
        String matchingQ93 = q93.replace("'reason 28'", "'Package was damaged'");
        checkState(!matchingQ93.equals(q93), "tpcds/q93 no longer names reason 28");
        return ImmutableList.of(
                Arguments.of("tpcds/q50", sql("tpcds/q50"), ImmutableMap.of(), 3, true),
                // No join ends early on an empty build, so every stage runs to the end. Nothing matches the reason.
                Arguments.of("tpcds/q93 demand control", q93, ImmutableMap.of(JOIN_SHORT_CIRCUIT_ENABLED, "false"), 2, false),
                // The one reason of the tiny schema
                Arguments.of("tpcds/q93 match control", matchingQ93, ImmutableMap.of(), 2, true));
    }

    private static String read(String resource, Map<String, String> variables)
    {
        try {
            String sql = Resources.toString(Resources.getResource(TestEngineCorpusReplay.class, resource), UTF_8);
            for (Map.Entry<String, String> variable : variables.entrySet()) {
                sql = sql.replace("${%s}".formatted(variable.getKey()), variable.getValue());
            }
            return sql.strip().replaceAll(";$", "");
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
