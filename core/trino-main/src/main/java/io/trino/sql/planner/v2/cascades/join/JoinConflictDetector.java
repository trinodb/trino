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
package io.trino.sql.planner.v2.cascades.join;

import io.trino.sql.planner.v2.cascades.join.JoinRequirements.ConflictRule;

import java.util.ArrayList;
import java.util.List;
import java.util.function.LongPredicate;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.v2.cascades.join.RelationSets.intersects;
import static io.trino.sql.planner.v2.cascades.join.RelationSets.isSubset;
import static java.util.Objects.requireNonNull;

/**
 * Finds out which reorderings of joins would change the result of a query.
 * <p>
 * Inner joins can run in any order, but {@code a LEFT JOIN (b JOIN c)} is not the same as
 * {@code (a LEFT JOIN b) JOIN c}. This is the conflict detector CD-C from <i>On the correct and complete
 * enumeration of the core search space</i> by Guido Moerkotte, Pit Fender, and Marius Eich (SIGMOD 2013).
 * It compares each join to all joins below it. If the two cannot trade places, it adds a rule that
 * keeps the relations of the lower join together when the upper join runs.
 * <p>
 * The joins of a query have to be added from the bottom to the top. A right join has to be added as a left
 * join with swapped sides.
 */
final class JoinConflictDetector
{
    enum Kind
    {
        INNER,
        LEFT,
        FULL,
        /**
         * Keeps the left rows, or some of them, and adds at most a column with whether there is a match.
         */
        SEMI,
    }

    /**
     * @param left all relations below the left side
     * @param right all relations below the right side
     * @param predicate the relations that the join predicate needs, or none if it is not known
     * @param rejectsNulls returns whether the join predicate is never true when all columns of the given relations are null
     */
    private record Join(Kind kind, long left, long right, long predicate, LongPredicate rejectsNulls)
    {
        private Join
        {
            requireNonNull(kind, "kind is null");
            requireNonNull(rejectsNulls, "rejectsNulls is null");
        }

        boolean rejectsNulls(long relations)
        {
            return rejectsNulls.test(relations);
        }

        /**
         * If the left side is needed, only the part the predicate refers to is.
         */
        long neededLeft()
        {
            return intersects(left, predicate) ? left & predicate : left;
        }

        long neededRight()
        {
            return intersects(right, predicate) ? right & predicate : right;
        }

        ConflictRule leftNeedsRight()
        {
            return new ConflictRule(left, neededRight());
        }

        ConflictRule rightNeedsLeft()
        {
            return new ConflictRule(right, neededLeft());
        }
    }

    private final List<Join> joins = new ArrayList<>();

    /**
     * Adds an inner join. Its predicates have to be added as filters.
     */
    void addInnerJoin(long left, long right)
    {
        joins.add(new Join(Kind.INNER, left, right, 0, _ -> false));
    }

    /**
     * Adds a filter that needs the given relations, see {@link #requiredByFilter}.
     */
    void addFilter(long relations)
    {
        // A filter keeps its relations together, like an inner join with all of them on both sides
        joins.add(new Join(Kind.INNER, relations, relations, relations, _ -> false));
    }

    /**
     * Adds a join, and returns the relations it needs on each side.
     */
    JoinRequirements addJoin(Kind kind, long left, long right, long predicate, LongPredicate rejectsNulls)
    {
        Join join = new Join(kind, left, right, predicate, rejectsNulls);
        List<ConflictRule> rules = conflictRules(join);
        joins.add(join);

        long required = addRequired(join.neededLeft() | join.neededRight(), rules);
        return new JoinRequirements(
                required & left,
                required & right,
                rules.stream()
                        .filter(rule -> !isSubset(rule.required(), required))
                        .distinct()
                        .collect(toImmutableList()));
    }

    /**
     * Returns the relations that a filter or the predicate of an inner join needs, if it refers to the
     * given ones. An outer join adds rows of nulls to the relations on one of its sides, so the
     * filter has to wait for it.
     */
    long requiredByFilter(long relations)
    {
        List<ConflictRule> rules = new ArrayList<>();
        for (Join join : joins) {
            switch (join.kind()) {
                case INNER -> {}
                case LEFT, SEMI -> rules.add(join.rightNeedsLeft());
                case FULL -> {
                    rules.add(join.leftNeedsRight());
                    rules.add(join.rightNeedsLeft());
                }
            }
        }
        return addRequired(relations, rules);
    }

    private static long addRequired(long relations, List<ConflictRule> rules)
    {
        long previous = 0;
        long required = relations;
        while (previous != required) {
            previous = required;
            for (ConflictRule rule : rules) {
                if (!rule.allows(required)) {
                    required |= rule.required();
                }
            }
        }
        return required;
    }

    private List<ConflictRule> conflictRules(Join join)
    {
        List<ConflictRule> rules = new ArrayList<>();
        for (Join lower : joins) {
            if (isSubset(lower.left() | lower.right(), join.left())) {
                if (!isAssociative(lower, join, lower.right())) {
                    rules.add(lower.rightNeedsLeft());
                }
                if (!isLeftAssociativeCommutative(lower, join)) {
                    rules.add(lower.leftNeedsRight());
                }
            }
            else if (isSubset(lower.left() | lower.right(), join.right())) {
                if (!isAssociative(join, lower, lower.left())) {
                    rules.add(lower.leftNeedsRight());
                }
                if (!isRightAssociativeCommutative(join, lower)) {
                    rules.add(lower.rightNeedsLeft());
                }
            }
        }
        return rules;
    }

    /**
     * Returns whether {@code (a first b) second c} has the same rows as {@code a first (b second c)}.
     *
     * @param b the relations that both joins use
     */
    private static boolean isAssociative(Join first, Join second, long b)
    {
        return switch (first.kind()) {
            case INNER -> second.kind() != Kind.FULL;
            case SEMI -> false;
            case LEFT -> second.kind() == Kind.LEFT && second.rejectsNulls(b);
            case FULL -> switch (second.kind()) {
                case LEFT -> second.rejectsNulls(b);
                case FULL -> first.rejectsNulls(b) && second.rejectsNulls(b);
                case INNER, SEMI -> false;
            };
        };
    }

    /**
     * Returns whether {@code (a lower b) upper c} has the same rows as {@code (a upper c) lower b}.
     */
    private static boolean isLeftAssociativeCommutative(Join lower, Join upper)
    {
        long a = lower.left();
        return switch (lower.kind()) {
            case INNER, SEMI -> upper.kind() != Kind.FULL;
            case LEFT -> upper.kind() != Kind.FULL || lower.rejectsNulls(a);
            case FULL -> switch (upper.kind()) {
                case LEFT -> upper.rejectsNulls(a);
                case FULL -> lower.rejectsNulls(a) && upper.rejectsNulls(a);
                case INNER, SEMI -> false;
            };
        };
    }

    /**
     * Returns whether {@code a upper (b lower c)} has the same rows as {@code b lower (a upper c)}.
     */
    private static boolean isRightAssociativeCommutative(Join upper, Join lower)
    {
        long c = lower.right();
        return upper.kind() == Kind.FULL && lower.kind() == Kind.FULL && upper.rejectsNulls(c) && lower.rejectsNulls(c);
    }
}
