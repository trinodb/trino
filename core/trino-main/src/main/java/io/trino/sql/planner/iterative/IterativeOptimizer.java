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
package io.trino.sql.planner.iterative;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.MustBeClosed;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.SystemSessionProperties;
import io.trino.cost.CachingCostProvider;
import io.trino.cost.CachingStatsProvider;
import io.trino.cost.CostCalculator;
import io.trino.cost.CostProvider;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.cost.StatsAndCosts;
import io.trino.cost.StatsCalculator;
import io.trino.cost.StatsProvider;
import io.trino.cost.TableStatsProvider;
import io.trino.execution.querystats.PlanOptimizersStatsCollector;
import io.trino.execution.warnings.WarningCollector;
import io.trino.matching.Captures;
import io.trino.matching.MatchCursor;
import io.trino.spi.TrinoException;
import io.trino.spi.eventlistener.QueryPlanOptimizerStatistics;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.RuleStatsRecorder;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.optimizations.AdaptivePlanOptimizer;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.planprinter.PlanPrinter;
import io.trino.tracing.ScopedSpan;
import io.trino.tracing.TrinoAttributes;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.spi.StandardErrorCode.OPTIMIZER_TIMEOUT;
import static io.trino.tracing.ScopedSpan.scopedSpan;
import static java.lang.String.format;
import static java.lang.System.nanoTime;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

public class IterativeOptimizer
        implements AdaptivePlanOptimizer
{
    private static final Logger LOG = Logger.get(IterativeOptimizer.class);

    private final String name;
    private final RuleStatsRecorder stats;
    private final StatsCalculator statsCalculator;
    private final CostCalculator costCalculator;
    private final List<PlanOptimizer> legacyRules;
    private final List<IndexedRuleGroup> ruleGroups;
    private final Predicate<Session> useLegacyRules;
    private final PlannerContext plannerContext;

    public IterativeOptimizer(String name, PlannerContext plannerContext, RuleStatsRecorder stats, StatsCalculator statsCalculator, CostCalculator costCalculator, Set<Rule<?>> rules)
    {
        this(name, plannerContext, stats, statsCalculator, costCalculator, ImmutableList.of(new RuleGroup(name, rules)));
    }

    public IterativeOptimizer(String name, PlannerContext plannerContext, RuleStatsRecorder stats, StatsCalculator statsCalculator, CostCalculator costCalculator, List<RuleGroup> ruleGroups)
    {
        this(name, plannerContext, stats, statsCalculator, costCalculator, _ -> false, ImmutableList.of(), ruleGroups);
    }

    public IterativeOptimizer(String name, PlannerContext plannerContext, RuleStatsRecorder stats, StatsCalculator statsCalculator, CostCalculator costCalculator, Predicate<Session> useLegacyRules, List<PlanOptimizer> legacyRules, Set<Rule<?>> newRules)
    {
        this(name, plannerContext, stats, statsCalculator, costCalculator, useLegacyRules, legacyRules, ImmutableList.of(new RuleGroup(name, newRules)));
    }

    private IterativeOptimizer(String name, PlannerContext plannerContext, RuleStatsRecorder stats, StatsCalculator statsCalculator, CostCalculator costCalculator, Predicate<Session> useLegacyRules, List<PlanOptimizer> legacyRules, List<RuleGroup> ruleGroups)
    {
        this.name = requireNonNull(name, "name is null");
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.stats = requireNonNull(stats, "stats is null");
        this.statsCalculator = requireNonNull(statsCalculator, "statsCalculator is null");
        this.costCalculator = requireNonNull(costCalculator, "costCalculator is null");
        this.useLegacyRules = requireNonNull(useLegacyRules, "useLegacyRules is null");
        checkArgument(!ruleGroups.isEmpty(), "ruleGroups is empty");
        this.ruleGroups = ruleGroups.stream()
                .map(IndexedRuleGroup::new)
                .collect(toImmutableList());
        this.legacyRules = ImmutableList.copyOf(legacyRules);

        for (RuleGroup ruleGroup : ruleGroups) {
            stats.registerAll(ruleGroup.rules());
        }
    }

    @Override
    public Result optimizeAndMarkPlanChanges(PlanNode plan, PlanOptimizer.Context context)
    {
        // only disable new rules if we have legacy rules to fall back to
        if (useLegacyRules.test(context.session()) && !legacyRules.isEmpty()) {
            for (PlanOptimizer optimizer : legacyRules) {
                plan = optimizer.optimize(plan, context);
            }
            return new Result(plan, ImmutableSet.of());
        }

        Set<PlanNodeId> changedPlanNodeIds = new HashSet<>();
        Memo memo = new Memo(context.idAllocator(), plan);
        Lookup lookup = Lookup.from(planNode -> Stream.of(memo.resolve(planNode)));

        Duration timeout = SystemSessionProperties.getOptimizerTimeout(context.session());
        for (IndexedRuleGroup ruleGroup : ruleGroups) {
            // per rule group, so each rule group gets the full optimizer time budget
            Context optimizerContext = new Context(
                    memo,
                    lookup,
                    ruleGroup.ruleIndex(),
                    context.idAllocator(),
                    context.symbolAllocator(),
                    nanoTime(),
                    timeout.toMillis(),
                    context.session(),
                    context.warningCollector(),
                    context.tableStatsProvider(),
                    context.runtimeInfoProvider());
            try (var _ = ruleGroupSpan(ruleGroup.ruleGroup())) {
                exploreGroup(memo.getRootGroup(), optimizerContext, changedPlanNodeIds);
            }
            context.planOptimizersStatsCollector().add(optimizerContext.getIterativeOptimizerStatsCollector());
        }
        return new Result(memo.extract(), ImmutableSet.copyOf(changedPlanNodeIds));
    }

    @MustBeClosed
    private ScopedSpan ruleGroupSpan(RuleGroup ruleGroup)
    {
        // the optimizer span covers a single rule group
        if (ruleGroups.size() == 1 || !Span.current().isRecording()) {
            return null;
        }
        return scopedSpan(plannerContext.getTracer().spanBuilder("optimize-rule-group")
                .setAttribute(TrinoAttributes.OPTIMIZER_NAME, "Iterative:" + ruleGroup.name())
                .startSpan());
    }

    public IterativeOptimizer withName(String name)
    {
        List<RuleGroup> ruleGroups = this.ruleGroups.stream()
                .map(IndexedRuleGroup::ruleGroup)
                .collect(toImmutableList());
        return new IterativeOptimizer(name, plannerContext, stats, statsCalculator, costCalculator, useLegacyRules, legacyRules, ruleGroups);
    }

    public String getName()
    {
        return name;
    }

    private boolean exploreGroup(int group, Context context, Set<PlanNodeId> changedPlanNodeIds)
    {
        // tracks whether this group or any children groups change as
        // this method executes
        boolean progress = exploreNode(group, context, changedPlanNodeIds);

        while (exploreChildren(group, context, changedPlanNodeIds)) {
            progress = true;

            // if children changed, try current group again
            // in case we can match additional rules
            if (!exploreNode(group, context, changedPlanNodeIds)) {
                // no additional matches, so bail out
                break;
            }
        }

        return progress;
    }

    private boolean exploreNode(int group, Context context, Set<PlanNodeId> changedPlanNodeIds)
    {
        PlanNode node = context.memo.getNode(group);

        boolean done = false;
        boolean progress = false;

        while (!done) {
            context.checkTimeoutNotExhausted();

            done = true;
            for (Rule<?> rule : context.ruleIndex.getCandidates(node)) {
                long timeStart = nanoTime();
                long timeEnd;
                boolean invoked = false;
                boolean applied = false;

                if (rule.isEnabled(context.session)) {
                    invoked = true;
                    Rule.Result result = transform(node, rule, context);
                    timeEnd = nanoTime();
                    if (result.isPresent()) {
                        changedPlanNodeIds.add(result.transformedPlan().get().getId());
                        node = context.memo.replace(group, result.transformedPlan().get(), rule.getClass().getName());

                        applied = true;
                        done = false;
                        progress = true;
                    }
                }
                else {
                    timeEnd = nanoTime();
                }

                context.recordRuleInvocation(rule, invoked, applied, timeEnd - timeStart);
            }
        }

        return progress;
    }

    @SuppressWarnings("unchecked")
    private <T> Rule.Result transform(PlanNode node, Rule<T> rule, Context context)
    {
        Rule.Context ruleContext = ruleContext(context);
        MatchCursor cursor = rule.getPattern().matchCursor(node, context.lookup);
        while (cursor.matches()) {
            Captures captures = cursor.current();
            long duration;
            Rule.Result result;
            try {
                long start = nanoTime();
                result = rule.apply((T) node, captures, ruleContext);

                if (LOG.isDebugEnabled() && !result.isEmpty()) {
                    LOG.debug(
                            "Rule: %s\nBefore:\n%s\nAfter:\n%s",
                            rule.getClass().getName(),
                            PlanPrinter.textLogicalPlan(
                                    node,
                                    plannerContext.getMetadata(),
                                    plannerContext.getFunctionManager(),
                                    StatsAndCosts.empty(),
                                    context.session,
                                    0,
                                    false),
                            PlanPrinter.textLogicalPlan(
                                    result.transformedPlan().get(),
                                    plannerContext.getMetadata(),
                                    plannerContext.getFunctionManager(),
                                    StatsAndCosts.empty(),
                                    context.session,
                                    0,
                                    false));
                }
                duration = nanoTime() - start;
            }
            catch (RuntimeException e) {
                stats.recordFailure(rule);
                context.iterativeOptimizerStatsCollector.recordFailure(rule);
                throw e;
            }
            stats.record(rule, duration, !result.isEmpty());

            if (result.isPresent()) {
                return result;
            }
        }

        return Rule.Result.empty();
    }

    private boolean exploreChildren(int group, Context context, Set<PlanNodeId> changedPlanNodeIds)
    {
        boolean progress = false;

        PlanNode expression = context.memo.getNode(group);
        for (PlanNode child : expression.getSources()) {
            checkState(child instanceof GroupReference, "Expected child to be a group reference. Found: %s", child.getClass().getName());

            if (exploreGroup(((GroupReference) child).getGroupId(), context, changedPlanNodeIds)) {
                progress = true;
            }
        }

        return progress;
    }

    private Rule.Context ruleContext(Context context)
    {
        StatsProvider statsProvider = new CachingStatsProvider(statsCalculator, Optional.of(context.memo), context.lookup, context.session, context.tableStatsProvider, context.runtimeStatsProvider);
        CostProvider costProvider = new CachingCostProvider(costCalculator, statsProvider, Optional.of(context.memo), context.session);

        return new Rule.Context()
        {
            @Override
            public Lookup getLookup()
            {
                return context.lookup;
            }

            @Override
            public PlanNodeIdAllocator getIdAllocator()
            {
                return context.idAllocator;
            }

            @Override
            public SymbolAllocator getSymbolAllocator()
            {
                return context.symbolAllocator;
            }

            @Override
            public Session getSession()
            {
                return context.session;
            }

            @Override
            public StatsProvider getStatsProvider()
            {
                return statsProvider;
            }

            @Override
            public CostProvider getCostProvider()
            {
                return costProvider;
            }

            @Override
            public void checkTimeoutNotExhausted()
            {
                context.checkTimeoutNotExhausted();
            }

            @Override
            public WarningCollector getWarningCollector()
            {
                return context.warningCollector;
            }
        };
    }

    private static class Context
    {
        private final Memo memo;
        private final Lookup lookup;
        private final RuleIndex ruleIndex;
        private final PlanNodeIdAllocator idAllocator;
        private final SymbolAllocator symbolAllocator;
        private final long startTimeInNanos;
        private final long timeoutInMilliseconds;
        private final Session session;
        private final WarningCollector warningCollector;
        private final TableStatsProvider tableStatsProvider;
        private final RuntimeInfoProvider runtimeStatsProvider;

        private final PlanOptimizersStatsCollector iterativeOptimizerStatsCollector;

        public Context(
                Memo memo,
                Lookup lookup,
                RuleIndex ruleIndex,
                PlanNodeIdAllocator idAllocator,
                SymbolAllocator symbolAllocator,
                long startTimeInNanos,
                long timeoutInMilliseconds,
                Session session,
                WarningCollector warningCollector,
                TableStatsProvider tableStatsProvider,
                RuntimeInfoProvider runtimeStatsProvider)
        {
            checkArgument(timeoutInMilliseconds >= 0, "Timeout has to be a non-negative number [milliseconds]");

            this.memo = memo;
            this.lookup = lookup;
            this.ruleIndex = ruleIndex;
            this.idAllocator = idAllocator;
            this.symbolAllocator = symbolAllocator;
            this.startTimeInNanos = startTimeInNanos;
            this.timeoutInMilliseconds = timeoutInMilliseconds;
            this.session = session;
            this.warningCollector = warningCollector;
            this.iterativeOptimizerStatsCollector = createPlanOptimizersStatsCollector();
            this.tableStatsProvider = tableStatsProvider;
            this.runtimeStatsProvider = runtimeStatsProvider;
        }

        public void checkTimeoutNotExhausted()
        {
            if (NANOSECONDS.toMillis(nanoTime() - startTimeInNanos) >= timeoutInMilliseconds) {
                StringBuilder message = new StringBuilder(format("The optimizer exhausted the time limit of %d ms", timeoutInMilliseconds));
                List<QueryPlanOptimizerStatistics> topRulesByTime = iterativeOptimizerStatsCollector.getTopRuleStats(5);
                if (topRulesByTime.isEmpty()) {
                    message.append(": no rules invoked");
                }
                else {
                    message.append(": Top rules: {");
                    long timeThreshold = topRulesByTime.getFirst().totalTime() / 1000;
                    for (QueryPlanOptimizerStatistics ruleStats : topRulesByTime) {
                        if (timeThreshold > ruleStats.totalTime()) {
                            // The next rule considered is less than 0.1% of the top rule, skip the rest
                            break;
                        }
                        message.append(format(
                                "\n\t\t%s: %s ms, %s invocations, %s applications",
                                ruleStats.rule(),
                                NANOSECONDS.toMillis(ruleStats.totalTime()),
                                ruleStats.invocations(),
                                ruleStats.applied()));
                    }
                    message.append("}");
                }
                throw new TrinoException(OPTIMIZER_TIMEOUT, message.toString());
            }
        }

        public PlanOptimizersStatsCollector getIterativeOptimizerStatsCollector()
        {
            return iterativeOptimizerStatsCollector;
        }

        void recordRuleInvocation(Rule<?> rule, boolean invoked, boolean applied, long elapsedNanos)
        {
            iterativeOptimizerStatsCollector.recordRule(rule, invoked, applied, elapsedNanos);
        }
    }

    /// A set of rules that is applied until it reaches a fixpoint before the next rule group is applied.
    public record RuleGroup(String name, Set<Rule<?>> rules)
    {
        public RuleGroup
        {
            requireNonNull(name, "name is null");
            rules = ImmutableSet.copyOf(rules);
        }
    }

    private record IndexedRuleGroup(RuleGroup ruleGroup, RuleIndex ruleIndex)
    {
        public IndexedRuleGroup(RuleGroup ruleGroup)
        {
            this(ruleGroup, RuleIndex.builder()
                    .register(ruleGroup.rules())
                    .build());
        }
    }
}
