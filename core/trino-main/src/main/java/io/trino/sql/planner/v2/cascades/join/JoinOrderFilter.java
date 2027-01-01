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

import com.google.common.collect.ImmutableList;
import it.unimi.dsi.fastutil.longs.Long2DoubleMap;
import it.unimi.dsi.fastutil.longs.Long2DoubleOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;

import java.util.Arrays;
import java.util.List;
import java.util.function.ToDoubleFunction;

import static java.lang.Double.POSITIVE_INFINITY;

/**
 * Finds the joins that are worth a closer look, from an estimate of what each one costs by itself.
 * <p>
 * For the search, a join is expensive. It compares all ways to distribute and to sort the inputs, to reuse an
 * exchange, and to filter the tables below, and each of these can change which join order is the best one. But this only
 * goes so far, and most join orders are much worse than that.
 * <p>
 * The number of join orders is exponential, but the cheapest one that contains a given join is easy to find. It consists
 * of the cheapest orders for both inputs, and the cheapest way to go on from the result. Going over all joins once
 * from the bottom to the top gives the former, and going back gives the latter.
 * <p>
 * If no join connects two parts of a query, each of them has its own join orders.
 */
final class JoinOrderFilter
{
    private final List<JoinPair> pairs;
    private final double[] joinCosts;
    // The cost of the cheapest way to join a set of relations. A single relation needs no join.
    private final Long2DoubleMap costsBelow = new Long2DoubleOpenHashMap();
    // The largest sets of relations that can be joined
    private final LongSet complete = new LongOpenHashSet();

    /**
     * @param pairs all joins, where the joins that produce the two sides of a pair come before the pair
     */
    JoinOrderFilter(List<JoinPair> pairs, ToDoubleFunction<JoinPair> cost)
    {
        this.pairs = ImmutableList.copyOf(pairs);
        this.joinCosts = new double[pairs.size()];
        for (int i = 0; i < joinCosts.length; i++) {
            JoinPair pair = pairs.get(i);
            joinCosts[i] = cost.applyAsDouble(pair);
            double orderCost = costsBelow.get(pair.left()) + costsBelow.get(pair.right()) + joinCosts[i];
            costsBelow.mergeDouble(pair.relations(), orderCost, Math::min);
            complete.add(pair.relations());
            complete.remove(pair.left());
            complete.remove(pair.right());
        }
    }

    /**
     * Returns the cost of the cheapest join order.
     */
    double cheapestOrderCost()
    {
        return complete.longStream().mapToDouble(costsBelow::get).sum();
    }

    /**
     * Returns the joins that are part of a join order that costs up to {@code maxCostRatio} times as much as the cheapest
     * one for the same relations. If a part of the query has more than {@code maxPairs} of them, only those with the cheapest
     * join orders are returned. This includes all that cost the same as the last one, because leaving out some of them could
     * leave no complete order.
     */
    List<JoinPair> promisingJoins(double maxCostRatio, int maxPairs)
    {
        boolean[] promising = new boolean[joinCosts.length];
        for (long relations : complete) {
            double[] orderCosts = orderCosts(relations);
            double maxCost = costsBelow.get(relations) * maxCostRatio;
            if (orderCosts.length > maxPairs) {
                double[] sorted = orderCosts.clone();
                Arrays.sort(sorted);
                maxCost = Math.min(maxCost, sorted[maxPairs - 1]);
            }
            for (int i = 0; i < orderCosts.length; i++) {
                promising[i] |= orderCosts[i] <= maxCost;
            }
        }
        ImmutableList.Builder<JoinPair> result = ImmutableList.builder();
        for (int i = 0; i < promising.length; i++) {
            if (promising[i]) {
                result.add(pairs.get(i));
            }
        }
        return result.build();
    }

    /**
     * Returns the cost of the cheapest join order for the given relations that contains each of the joins, which is infinite
     * if there is none.
     */
    private double[] orderCosts(long relations)
    {
        // The cost of the cheapest way to join a set of relations with all others
        Long2DoubleMap costsAbove = new Long2DoubleOpenHashMap();
        costsAbove.defaultReturnValue(POSITIVE_INFINITY);
        costsAbove.put(relations, 0);
        double[] orderCosts = new double[joinCosts.length];
        for (int i = joinCosts.length - 1; i >= 0; i--) {
            JoinPair pair = pairs.get(i);
            double costAbove = costsAbove.get(pair.relations()) + joinCosts[i];
            double leftCost = costsBelow.get(pair.left());
            double rightCost = costsBelow.get(pair.right());
            costsAbove.mergeDouble(pair.left(), costAbove + rightCost, Math::min);
            costsAbove.mergeDouble(pair.right(), costAbove + leftCost, Math::min);
            orderCosts[i] = costAbove + leftCost + rightCost;
        }
        return orderCosts;
    }
}
