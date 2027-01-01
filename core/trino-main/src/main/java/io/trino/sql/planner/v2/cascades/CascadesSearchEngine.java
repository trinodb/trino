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
package io.trino.sql.planner.v2.cascades;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import io.trino.sql.planner.v2.cascades.SearchTask.Alternative;
import io.trino.sql.planner.v2.cascades.SearchTask.OptimizeExpression;
import io.trino.sql.planner.v2.cascades.SearchTask.OptimizeGroup;
import io.trino.sql.planner.v2.cascades.SearchTask.OptimizeInputs;
import io.trino.sql.planner.v2.cascades.Winner.Input;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.cost.CostModel;
import io.trino.sql.planner.v2.cascades.cost.DynamicFilterEstimator;
import io.trino.sql.planner.v2.cascades.cost.OperatorContext;
import io.trino.sql.planner.v2.cascades.operator.EnforcerOperator;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.operator.RemoteExchangeOperator;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Any;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Distributed;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.InputGoals;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import io.trino.sql.planner.v2.cascades.property.PhysicalPropertySet;
import io.trino.sql.planner.v2.cascades.property.PropertyPool;
import it.unimi.dsi.fastutil.ints.Int2ObjectMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.v2.cascades.Enforcers.enforcers;
import static io.trino.sql.planner.v2.cascades.SearchMode.FIRST_PLAN;
import static io.trino.sql.planner.v2.cascades.SearchMode.FULL;
import static io.trino.sql.planner.v2.cascades.SearchMode.KNOWN_PLANS;
import static io.trino.sql.planner.v2.cascades.SearchTask.OptimizeGroup.Phase.FINISH;
import static io.trino.sql.planner.v2.cascades.SearchTask.OptimizeGroup.Phase.OPTIMIZE_EXPRESSIONS;
import static io.trino.sql.planner.v2.cascades.SearchTask.OptimizeGroup.Phase.SIMPLIFY;
import static io.trino.sql.planner.v2.cascades.cost.DeliveredPropertyDeriver.deliveredProperties;
import static io.trino.sql.planner.v2.cascades.cost.InputGoalDeriver.inputGoals;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.util.Comparator.comparingDouble;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.partitioningBy;

/**
 * Finds the cheapest plan for a group of a {@link CascadesMemo}.
 * <p>
 * A {@link MemoExplorer} must have filled the groups with all alternatives. The search then works top down. To
 * optimize a group for a goal, it looks at every way to run every physical operator of the group, optimizes the
 * input groups for the goals of that alternative, and keeps the cheapest result in the {@link WinnerTable} of the
 * group. A group is therefore optimized only once for each goal, no matter how many plans it is a part of.
 * <p>
 * The work is done by a stack of small {@link SearchTask}s instead of a recursion, so that a deep plan
 * cannot overflow the thread stack, and the search can change course between any two steps.
 * <p>
 * <b>Pruning.</b> A plan is only of interest if it costs less than the best one known. The search
 * passes this limit down: what is left for an input is the limit, minus the local cost of the
 * operator, minus the least that the other inputs can cost. When nothing is left, the rest of the
 * alternative is never looked at. An operator that saves work below it has a negative local cost, which
 * leaves its inputs more than the limit. What it saves is an estimate and could exceed the cost of that work,
 * so a plan always counts as at least as expensive as the cheapest leaves that its group can have. With this
 * lower bound, pruning does not change the result.
 * <p>
 * <b>Timeout.</b> When time runs out, the search changes its {@link SearchMode}, and only completes the one plan it
 * needs. It therefore always finds a plan if there is one. A search that starts with a plan ends at once.
 */
public final class CascadesSearchEngine
{
    private final CascadesMemo memo;
    private final PropertyPool properties;
    private final CascadesSettings settings;
    private final CostModel costModel;
    private final GroupCosts costs;
    private final SearchClock clock;

    private final Deque<SearchTask> tasks = new ArrayDeque<>();
    private final Int2ObjectMap<GroupExpressions> expressions = new Int2ObjectOpenHashMap<>();
    private final Int2ObjectMap<List<OptimizationGoal>> simplerGoals = new Int2ObjectOpenHashMap<>();
    private SearchMode mode = FULL;
    private long prunedBranches;
    // Only present when the search starts with a plan
    private Optional<PlanCostBounds> planCostBounds = Optional.empty();

    /**
     * The operators that a group is optimized with.
     *
     * @param exchanges those that are only used for a goal that allows an exchange
     * @param others those that are only used for a goal without an exchange on top
     * @param enforcers the operators that change the rows of the group itself, by the id of the goal
     */
    private record GroupExpressions(List<PhysicalExpression> exchanges, List<PhysicalExpression> others, Int2ObjectMap<List<PhysicalExpression>> enforcers)
    {
        private GroupExpressions
        {
            exchanges = ImmutableList.copyOf(exchanges);
            others = ImmutableList.copyOf(others);
            requireNonNull(enforcers, "enforcers is null");
        }
    }

    /**
     * @param tablePartitionings the partitionings of tables that an operator may use for its inputs
     */
    public CascadesSearchEngine(
            CascadesMemo memo,
            PropertyPool properties,
            CascadesSettings settings,
            CostModel costModel,
            DynamicFilterEstimator dynamicFilterEstimator,
            List<Hash> tablePartitionings,
            SearchClock clock)
    {
        this.memo = requireNonNull(memo, "memo is null");
        this.properties = requireNonNull(properties, "properties is null");
        this.settings = requireNonNull(settings, "settings is null");
        this.costModel = requireNonNull(costModel, "costModel is null");
        this.costs = new GroupCosts(memo, properties, settings, costModel, dynamicFilterEstimator, tablePartitionings);
        this.clock = requireNonNull(clock, "clock is null");
    }

    /**
     * Returns the cheapest plan for a goal, or empty if no plan can reach it. The group must have been
     * explored.
     */
    public Optional<Winner> optimize(int group, OptimizationGoal goal)
    {
        checkState(memo.group(group).isExplored(), "group has not been explored");
        expressions.clear();
        search(group, goal, FULL, FIRST_PLAN);
        return memo.group(group).winners().winner(goal);
    }

    /**
     * Gives a goal a plan before {@link #improve}, from a step of a plan that was chosen earlier. The steps that it reads
     * must have been offered before. If the step is no longer allowed, the goal gets any other plan, if there is one.
     */
    public void offer(int groupId, OptimizationGoal goal, PhysicalOperator operator, List<Input> inputs)
    {
        Group group = memo.group(groupId);
        if (group.winners().isOptimal(goal)) {
            return;
        }
        offer(group, goal, operator, inputs);
        if (group.winners().winner(goal).isEmpty()) {
            search(groupId, goal, FIRST_PLAN, FIRST_PLAN);
        }
    }

    private void offer(Group group, OptimizationGoal goal, PhysicalOperator operator, List<Input> inputs)
    {
        WinnerTable winners = group.winners();
        for (OptimizationGoal simplerGoal : simplerGoals(goal)) {
            offer(group, simplerGoal, operator, inputs);
            winners.winner(simplerGoal).ifPresent(winner -> winners.offer(goal, winner));
        }
        if (canReach(group, goal, operator, inputs)) {
            winners.offer(goal, winner(group, alternative(group, operator, inputs)));
        }
    }

    private boolean canReach(Group group, OptimizationGoal goal, PhysicalOperator operator, List<Input> inputs)
    {
        PhysicalPropertySet required = goal.properties();
        if (required.distribution() instanceof Any || operator instanceof RemoteExchangeOperator != goal.exchangeAllowed() || !haveWinners(inputs)) {
            return false;
        }
        OperatorContext context = costs.operatorContext(group, inputGroups(inputs));
        InputGoals inputGoals = inputGoalsOf(inputs);
        return inputGoals(operator, required, context).contains(inputGoals) &&
                deliveredProperties(operator, inputGoals.properties(), context).satisfies(required, context.output().constraints());
    }

    /**
     * Returns the cheapest plan for a goal, which must have got one from {@link #offer}. When time runs out, this is the
     * cheapest one so far.
     * <p>
     * The result is the same as that of {@link #optimize}. With a plan to start with, it pays to compute better lower
     * bounds first, as few of the alternatives are below the cost of that plan.
     */
    public Winner improve(int groupId, OptimizationGoal goal)
    {
        checkState(memo.group(groupId).winners().winner(goal).isPresent(), "goal has no plan");
        planCostBounds = Optional.of(new PlanCostBounds(memo, properties, (group, expression, inputGoals) ->
                costModel.localCost((PhysicalOperator) expression.operator(), inputGoals, costs.operatorContext(group, expression.inputGroups()))));
        search(groupId, goal, FULL, KNOWN_PLANS);
        if (mode == KNOWN_PLANS) {
            updateCost(groupId, goal);
        }
        return memo.group(groupId).winners().winner(goal).orElseThrow();
    }

    /**
     * Adds up the cost of a plan again, because its inputs may have got cheaper plans.
     */
    private void updateCost(int groupId, OptimizationGoal goal)
    {
        Group group = memo.group(groupId);
        if (group.winners().isOptimal(goal)) {
            return;
        }
        Winner winner = group.winners().winner(goal).orElseThrow();
        winner.inputs().forEach(input -> updateCost(input.group(), input.goal()));
        group.winners().offer(goal, winner(group, alternative(group, winner.operator(), winner.inputs())));
    }

    /**
     * Forgets the plans of an explored group, because its rows, or a group or expression below it, have changed. The
     * groups that it reads must be up to date.
     */
    public void reset(int groupId)
    {
        Group group = memo.group(groupId);
        checkState(group.isExplored(), "group has not been explored");
        group.winners().clear();
        expressions.remove(group.id());
        costs.deriveBounds(group);
    }

    /**
     * Returns the cost of a plan that was chosen earlier, with the current estimates.
     *
     * @param inputCost the cost of the plans for the inputs
     */
    public double cost(int groupId, PhysicalOperator operator, List<Input> inputs, double inputCost)
    {
        Group group = memo.group(groupId);
        return cost(group, alternative(group, operator, inputs).localCost(), inputCost);
    }

    public SearchStatistics statistics()
    {
        return new SearchStatistics(memo.groupCount(), memo.expressionCount(), clock.steps(), prunedBranches, clock.timedOut());
    }

    private void search(int group, OptimizationGoal goal, SearchMode initialMode, SearchMode modeAfterTimeout)
    {
        mode = initialMode;
        tasks.push(new OptimizeGroup(group, goal, POSITIVE_INFINITY, SIMPLIFY));
        while (!tasks.isEmpty()) {
            clock.countStep();
            if (clock.timedOut()) {
                mode = modeAfterTimeout;
            }
            SearchTask next = tasks.pop();
            if (mode == KNOWN_PLANS) {
                useKnownPlans(next);
                continue;
            }
            switch (next) {
                case OptimizeGroup task -> optimizeGroup(task);
                case OptimizeExpression task -> optimizeExpression(task);
                case OptimizeInputs task -> optimizeInputs(task);
            }
        }
    }

    /**
     * Ends a task without looking for more plans, as there is one already.
     */
    private void useKnownPlans(SearchTask task)
    {
        if (task instanceof OptimizeInputs(int groupId, OptimizationGoal goal, _, Alternative alternative, _) && haveWinners(alternative.inputs())) {
            Group group = memo.group(groupId);
            group.winners().offer(goal, winner(group, alternative));
        }
    }

    private void optimizeGroup(OptimizeGroup task)
    {
        Group group = memo.group(task.group());
        OptimizationGoal goal = task.goal();
        WinnerTable winners = group.winners();
        switch (task.phase()) {
            case SIMPLIFY -> {
                if (isSolved(group, goal) || winners.lowerBound(goal) >= task.limit()) {
                    return;
                }
                double limit = task.limit();
                if (planCostBounds.isPresent()) {
                    if (planCostBounds.get().lowerBound(group, goal) >= limit) {
                        winners.raiseLowerBound(goal, limit);
                        return;
                    }
                    limit = Math.min(limit, winners.cost(goal));
                }
                tasks.push(new OptimizeGroup(group.id(), goal, limit, OPTIMIZE_EXPRESSIONS));
                for (OptimizationGoal simplerGoal : simplerGoals(goal)) {
                    tasks.push(new OptimizeGroup(group.id(), simplerGoal, limit, SIMPLIFY));
                }
            }
            case OPTIMIZE_EXPRESSIONS -> {
                for (OptimizationGoal simplerGoal : simplerGoals(goal)) {
                    winners.winner(simplerGoal).ifPresent(winner -> winners.offer(goal, winner));
                }
                tasks.push(new OptimizeGroup(group.id(), goal, task.limit(), FINISH));
                pushExpressions(group, goal, task.limit());
            }
            case FINISH -> {
                if (mode == FULL) {
                    // Every plan has either been compared to the winner, or was found to cost at least the limit
                    winners.raiseLowerBound(goal, Math.min(task.limit(), winners.cost(goal)));
                }
                else if (winners.winner(goal).isEmpty()) {
                    if (task.limit() == POSITIVE_INFINITY) {
                        winners.raiseLowerBound(goal, POSITIVE_INFINITY);
                    }
                    else {
                        // There is a plan above the limit, and now any plan will do
                        tasks.push(new OptimizeGroup(group.id(), goal, POSITIVE_INFINITY, SIMPLIFY));
                    }
                }
            }
        }
    }

    /**
     * Returns goals of the same group whose plans also reach the given one, and that are easier to
     * optimize for:
     * <ul>
     *     <li>With any distribution, the best plan is the cheaper one of the best single-task and the
     *     best distributed plan.</li>
     *     <li>A plan that may have a remote exchange on top is either one without, or an exchange
     *     that uses the best plan without.</li>
     * </ul>
     */
    private List<OptimizationGoal> simplerGoals(OptimizationGoal goal)
    {
        return simplerGoals.computeIfAbsent(goal.id(), _ -> findSimplerGoals(goal));
    }

    private List<OptimizationGoal> findSimplerGoals(OptimizationGoal goal)
    {
        PhysicalPropertySet required = goal.properties();
        if (required.distribution() instanceof Any) {
            return ImmutableList.of(
                    withDistribution(new Single(), goal),
                    withDistribution(new Distributed(), goal));
        }
        if (goal.exchangeAllowed()) {
            return ImmutableList.of(properties.goalWithoutExchange(required));
        }
        return ImmutableList.of();
    }

    private OptimizationGoal withDistribution(DistributionSpec distribution, OptimizationGoal goal)
    {
        PhysicalPropertySet required = new PhysicalPropertySet(distribution, goal.properties().ordering(), goal.properties().grouping());
        return goal.exchangeAllowed() ? properties.goal(required) : properties.goalWithoutExchange(required);
    }

    private void pushExpressions(Group group, OptimizationGoal goal, double limit)
    {
        if (goal.properties().distribution() instanceof Any) {
            return;
        }
        GroupExpressions groupExpressions = expressions.computeIfAbsent(group.id(), _ -> groupExpressions(group));
        for (PhysicalExpression expression : goal.exchangeAllowed() ? groupExpressions.exchanges() : groupExpressions.others()) {
            pushExpression(group, goal, limit, expression);
        }
        for (PhysicalExpression enforcer : groupExpressions.enforcers().computeIfAbsent(goal.id(), _ -> enforcerExpressions(group, goal))) {
            pushExpression(group, goal, limit, enforcer);
        }
    }

    private void pushExpression(Group group, OptimizationGoal goal, double limit, PhysicalExpression expression)
    {
        // Most of the expressions of a goal that is optimized again have become too expensive to look at
        if (mode == FULL && expression.alternatives(goal).map(alternatives -> isRuledOut(alternatives, limit)).orElse(false)) {
            prunedBranches++;
            return;
        }
        tasks.push(new OptimizeExpression(group.id(), goal, limit, expression));
    }

    private boolean isRuledOut(List<Alternative> alternatives, double limit)
    {
        for (Alternative alternative : alternatives) {
            if (costLowerBound(alternative) < limit) {
                return false;
            }
        }
        return true;
    }

    private GroupExpressions groupExpressions(Group group)
    {
        // Expressions with small inputs run first. They are likely to be cheap, which rules out many of the others.
        // For the same inputs in another order, this is the join that builds the smaller hash table.
        Map<Boolean, List<PhysicalExpression>> isExchange = group.physicalExpressions().intStream()
                .mapToObj(memo::expression)
                .sorted(comparingDouble(this::inputRowCount).thenComparingDouble(this::lastInputRowCount).reversed())
                .map(expression -> new PhysicalExpression((PhysicalOperator) expression.operator(), expression.inputGroups(), costs.operatorContext(group, expression.inputGroups())))
                .collect(partitioningBy(expression -> expression.operator() instanceof RemoteExchangeOperator));
        return new GroupExpressions(isExchange.get(true), isExchange.get(false), new Int2ObjectOpenHashMap<>());
    }

    private List<PhysicalExpression> enforcerExpressions(Group group, OptimizationGoal goal)
    {
        List<EnforcerOperator> enforcers = enforcers(goal, group.properties(), settings);
        if (enforcers.isEmpty()) {
            return ImmutableList.of();
        }
        IntImmutableList inputGroups = IntImmutableList.of(group.id());
        OperatorContext context = costs.operatorContext(group, inputGroups);
        return enforcers.stream()
                .map(enforcer -> new PhysicalExpression(enforcer, inputGroups, context))
                .collect(toImmutableList());
    }

    private double inputRowCount(GroupExpression expression)
    {
        double rowCount = 0;
        for (int i = 0; i < expression.inputGroups().size(); i++) {
            rowCount += memo.group(expression.inputGroups().getInt(i)).properties().outputRowCount();
        }
        return rowCount;
    }

    private double lastInputRowCount(GroupExpression expression)
    {
        return expression.inputGroups().isEmpty() ? 0 : memo.group(expression.inputGroups().getLast()).properties().outputRowCount();
    }

    private void optimizeExpression(OptimizeExpression task)
    {
        PhysicalExpression expression = task.expression();
        List<Alternative> alternatives = expression.alternatives(task.goal())
                .orElseGet(() -> deriveAlternatives(expression, task.goal()));

        double limit = mode == FIRST_PLAN ? POSITIVE_INFINITY : Math.min(task.limit(), memo.group(task.group()).winners().cost(task.goal()));
        // From the most expensive to the cheapest, as the last task on the stack runs first
        Alternative[] sorted = new Alternative[alternatives.size()];
        double[] lowerBounds = new double[alternatives.size()];
        int size = 0;
        for (Alternative alternative : alternatives) {
            double lowerBound = costLowerBound(alternative);
            if (lowerBound >= limit) {
                prunedBranches++;
                continue;
            }
            int position = size;
            while (position > 0 && lowerBounds[position - 1] < lowerBound) {
                sorted[position] = sorted[position - 1];
                lowerBounds[position] = lowerBounds[position - 1];
                position--;
            }
            sorted[position] = alternative;
            lowerBounds[position] = lowerBound;
            size++;
        }
        for (int i = 0; i < size; i++) {
            tasks.push(new OptimizeInputs(task.group(), task.goal(), task.limit(), sorted[i], OptionalInt.empty()));
        }
    }

    private List<Alternative> deriveAlternatives(PhysicalExpression expression, OptimizationGoal goal)
    {
        PhysicalOperator operator = expression.operator();
        OperatorContext context = expression.context();
        ImmutableList.Builder<Alternative> result = ImmutableList.builder();
        for (InputGoals inputGoals : inputGoals(operator, goal.properties(), context)) {
            PhysicalPropertySet delivered = deliveredProperties(operator, inputGoals.properties(), context);
            if (delivered.satisfies(goal.properties(), context.output().constraints())) {
                result.add(new Alternative(operator, inputs(expression.inputGroups(), inputGoals), costModel.localCost(operator, inputGoals, context)));
            }
        }
        List<Alternative> alternatives = result.build();
        expression.setAlternatives(goal, alternatives);
        return alternatives;
    }

    private static List<Input> inputs(IntImmutableList inputGroups, InputGoals inputGoals)
    {
        ImmutableList.Builder<Input> inputs = ImmutableList.builderWithExpectedSize(inputGroups.size());
        for (int i = 0; i < inputGroups.size(); i++) {
            inputs.add(new Input(inputGroups.getInt(i), inputGoals.goal(i)));
        }
        return inputs.build();
    }

    private void optimizeInputs(OptimizeInputs task)
    {
        Group group = memo.group(task.group());
        Alternative alternative = task.alternative();
        WinnerTable winners = group.winners();
        if (mode == FIRST_PLAN && isSolved(group, task.goal())) {
            return;
        }

        double limit = mode == FIRST_PLAN ? POSITIVE_INFINITY : Math.min(task.limit(), winners.cost(task.goal()));
        double lowerBound = costLowerBound(alternative);
        if (lowerBound >= limit) {
            prunedBranches++;
            return;
        }

        OptionalInt unsolvedInput = unsolvedInput(alternative);
        if (unsolvedInput.isEmpty()) {
            winners.offer(task.goal(), winner(group, alternative));
            return;
        }
        if (unsolvedInput.equals(task.pendingInput()) && mode == FULL) {
            // The input got all that is left of the limit, and has no plan that costs less
            prunedBranches++;
            return;
        }

        Input input = alternative.inputs().get(unsolvedInput.orElseThrow());
        double costOfOthers = lowerBound - costLowerBound(input);
        tasks.push(new OptimizeInputs(task.group(), task.goal(), task.limit(), alternative, unsolvedInput));
        tasks.push(new OptimizeGroup(input.group(), input.goal(), limit - costOfOthers, SIMPLIFY));
    }

    /**
     * Returns the most expensive input that has no final plan yet. It is the most likely one to exceed
     * the limit, and then the others do not have to be optimized.
     */
    private OptionalInt unsolvedInput(Alternative alternative)
    {
        OptionalInt unsolved = OptionalInt.empty();
        double highestLowerBound = -1;
        for (int i = 0; i < alternative.inputs().size(); i++) {
            Input input = alternative.inputs().get(i);
            double lowerBound = costLowerBound(input);
            if (lowerBound > highestLowerBound && !isSolved(memo.group(input.group()), input.goal())) {
                unsolved = OptionalInt.of(i);
                highestLowerBound = lowerBound;
            }
        }
        return unsolved;
    }

    /**
     * Returns whether the winner of a goal is final.
     */
    private boolean isSolved(Group group, OptimizationGoal goal)
    {
        return switch (mode) {
            case FULL -> group.winners().isOptimal(goal);
            case FIRST_PLAN, KNOWN_PLANS -> group.winners().winner(goal).isPresent();
        };
    }

    private double costLowerBound(Alternative alternative)
    {
        double cost = alternative.localCost();
        for (Input input : alternative.inputs()) {
            cost += costLowerBound(input);
        }
        return cost;
    }

    private double costLowerBound(Input input)
    {
        Group group = memo.group(input.group());
        double lowerBound = planCostBounds.isPresent() ? planCostBounds.get().lowerBound(group, input.goal()) : group.costLowerBound();
        return Math.max(lowerBound, group.winners().lowerBound(input.goal()));
    }

    private boolean haveWinners(List<Input> inputs)
    {
        return inputs.stream().allMatch(input -> memo.group(input.group()).winners().winner(input.goal()).isPresent());
    }

    private Alternative alternative(Group group, PhysicalOperator operator, List<Input> inputs)
    {
        return new Alternative(operator, inputs, costModel.localCost(operator, inputGoalsOf(inputs), costs.operatorContext(group, inputGroups(inputs))));
    }

    private static InputGoals inputGoalsOf(List<Input> inputs)
    {
        return new InputGoals(Lists.transform(inputs, Input::goal));
    }

    private static IntImmutableList inputGroups(List<Input> inputs)
    {
        return new IntImmutableList(inputs.stream().mapToInt(Input::group).toArray());
    }

    private Winner winner(Group group, Alternative alternative)
    {
        ImmutableList.Builder<Winner> inputWinners = ImmutableList.builderWithExpectedSize(alternative.inputs().size());
        for (Input input : alternative.inputs()) {
            inputWinners.add(memo.group(input.group()).winners().winner(input.goal()).orElseThrow());
        }
        List<Winner> inputs = inputWinners.build();
        PhysicalPropertySet delivered = deliveredProperties(
                alternative.operator(),
                Lists.transform(inputs, Winner::delivered),
                costs.operatorContext(group, inputGroups(alternative.inputs())));
        double inputCost = inputs.stream()
                .mapToDouble(Winner::cost)
                .sum();
        return new Winner(alternative.operator(), alternative.inputs(), delivered, cost(group, alternative.localCost(), inputCost));
    }

    private static double cost(Group group, double localCost, double inputCost)
    {
        // Pruning relies on the lower bound, so it must hold no matter how much an operator is estimated to save
        return Math.max(localCost + inputCost, group.costLowerBound());
    }
}
