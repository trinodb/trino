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

import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import io.trino.sql.planner.v2.cascades.property.PropertyPool;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.BiConsumer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * The search results of one group, by goal.
 * <p>
 * Besides the cheapest plan, the table remembers for each goal a <i>lower bound</i>: no plan costs
 * less than this. A search that was cut off by a cost limit leaves such a bound, so that asking again
 * with the same or a lower limit takes no work. When the lower bound reaches the cost of the winner,
 * the winner is optimal.
 * <p>
 * A group rarely has more than a handful of goals, so entries are found by scanning an array. All
 * goals must come from the same {@link PropertyPool}.
 */
public final class WinnerTable
{
    private static final int INITIAL_CAPACITY = 4;

    // The ids of the goals, apart from the entries, because the search looks for them all the time
    private int[] goals = new int[INITIAL_CAPACITY];
    private Entry[] entries = new Entry[INITIAL_CAPACITY];
    private int size;

    public Optional<Winner> winner(OptimizationGoal goal)
    {
        Entry entry = find(goal);
        return entry == null ? Optional.empty() : Optional.ofNullable(entry.winner);
    }

    /**
     * Returns the cost of the cheapest known plan, or infinity when there is none.
     */
    public double cost(OptimizationGoal goal)
    {
        Entry entry = find(goal);
        return entry == null ? Double.POSITIVE_INFINITY : entry.cost();
    }

    /**
     * Returns a cost that no plan for this goal can be below. This is infinity when the goal is
     * known to be impossible.
     */
    double lowerBound(OptimizationGoal goal)
    {
        Entry entry = find(goal);
        return entry == null ? 0 : entry.lowerBound;
    }

    /**
     * Returns whether the current winner is proven to be the cheapest plan.
     */
    boolean isOptimal(OptimizationGoal goal)
    {
        Entry entry = find(goal);
        return entry != null && entry.winner != null && entry.lowerBound >= entry.winner.cost();
    }

    /**
     * Records a plan if it is cheaper than the current winner. Between plans of equal cost the
     * first one stays, which keeps the result deterministic.
     *
     * @return whether the plan is the new winner
     */
    boolean offer(OptimizationGoal goal, Winner candidate)
    {
        requireNonNull(candidate, "candidate is null");
        Entry entry = findOrCreate(goal);
        if (candidate.cost() >= entry.cost()) {
            return false;
        }
        entry.winner = candidate;
        return true;
    }

    /**
     * Records that every plan for the goal costs at least {@code lowerBound}.
     */
    void raiseLowerBound(OptimizationGoal goal, double lowerBound)
    {
        checkArgument(lowerBound >= 0, "lowerBound is negative or NaN");
        Entry entry = findOrCreate(goal);
        entry.lowerBound = Math.max(entry.lowerBound, lowerBound);
    }

    /**
     * Returns all goals that were searched for, even if no plan was found.
     */
    public List<OptimizationGoal> goals()
    {
        return Arrays.stream(entries, 0, size)
                .map(entry -> entry.goal)
                .collect(toImmutableList());
    }

    /**
     * Forgets everything, because the costs have changed.
     */
    void clear()
    {
        Arrays.fill(entries, null);
        size = 0;
    }

    /**
     * Returns the number of goals this table has an entry for.
     */
    public int size()
    {
        return size;
    }

    void forEach(BiConsumer<OptimizationGoal, Winner> consumer)
    {
        for (int i = 0; i < size; i++) {
            if (entries[i].winner != null) {
                consumer.accept(entries[i].goal, entries[i].winner);
            }
        }
    }

    /**
     * Adds the winners of a group that was merged into this one, keeping the cheaper plan for each
     * goal.
     */
    void addWinners(WinnerTable other)
    {
        for (int i = 0; i < other.size; i++) {
            if (other.entries[i].winner != null) {
                offer(other.entries[i].goal, other.entries[i].winner);
            }
        }
    }

    /**
     * Forgets all lower bounds. The winners remain valid plans, but are no longer known to be optimal.
     */
    void resetLowerBounds()
    {
        for (int i = 0; i < size; i++) {
            entries[i].lowerBound = 0;
        }
    }

    private Entry find(OptimizationGoal goal)
    {
        int id = goal.id();
        for (int i = 0; i < size; i++) {
            if (goals[i] == id) {
                return entries[i];
            }
        }
        return null;
    }

    private Entry findOrCreate(OptimizationGoal goal)
    {
        Entry entry = find(goal);
        if (entry == null) {
            if (size == entries.length) {
                goals = Arrays.copyOf(goals, size * 2);
                entries = Arrays.copyOf(entries, size * 2);
            }
            entry = new Entry(goal);
            goals[size] = goal.id();
            entries[size] = entry;
            size++;
        }
        return entry;
    }

    private static final class Entry
    {
        private final OptimizationGoal goal;
        private Winner winner;
        private double lowerBound;

        private Entry(OptimizationGoal goal)
        {
            this.goal = requireNonNull(goal, "goal is null");
        }

        double cost()
        {
            return winner == null ? Double.POSITIVE_INFINITY : winner.cost();
        }
    }
}
