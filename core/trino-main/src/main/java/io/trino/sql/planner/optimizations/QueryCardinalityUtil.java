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

import com.google.common.collect.Range;
import io.trino.sql.planner.iterative.GroupReference;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.ExplainAnalyzeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.OffsetNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanVisitor;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.sql.planner.iterative.Lookup.noLookup;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

public final class QueryCardinalityUtil
{
    private QueryCardinalityUtil() {}

    public static boolean isScalar(PlanNode node, Lookup lookup)
    {
        return extractCardinality(node, lookup).isScalar();
    }

    public static boolean isAtMostScalar(PlanNode node)
    {
        return isAtMostScalar(node, noLookup());
    }

    public static boolean isAtMostScalar(PlanNode node, Lookup lookup)
    {
        return isAtMost(node, lookup, 1L);
    }

    public static boolean isAtMost(PlanNode node, Lookup lookup, long maxCardinality)
    {
        return extractCardinality(node, lookup).isAtMost(maxCardinality);
    }

    public static boolean isAtLeastScalar(PlanNode node, Lookup lookup)
    {
        return isAtLeast(node, lookup, 1L);
    }

    public static boolean isAtLeast(PlanNode node, Lookup lookup, long minCardinality)
    {
        return extractCardinality(node, lookup).isAtLeast(minCardinality);
    }

    public static boolean isEmpty(PlanNode node, Lookup lookup)
    {
        return isAtMost(node, lookup, 0);
    }

    public static Cardinality extractCardinality(PlanNode node)
    {
        return extractCardinality(node, noLookup());
    }

    /**
     * Returns the bounds of the number of rows. A partial limit counts like any other limit here, although it only bounds
     * the rows of each driver, and all drivers together can return more. Use this to find out whether the rows are limited
     * already, and {@link #extractTotalCardinality} to rely on how many rows there are.
     */
    public static Cardinality extractCardinality(PlanNode node, Lookup lookup)
    {
        return new Cardinality(node.accept(new CardinalityExtractorPlanVisitor(lookup, false), null));
    }

    /**
     * Returns the bounds of the number of rows that all drivers return together. A partial limit has no upper bound
     * of its own here.
     */
    public static Cardinality extractTotalCardinality(PlanNode node)
    {
        return new Cardinality(node.accept(new CardinalityExtractorPlanVisitor(noLookup(), true), null));
    }

    private static final class CardinalityExtractorPlanVisitor
            extends PlanVisitor<Range<Long>, Void>
    {
        private final Lookup lookup;
        private final boolean ofAllDrivers;

        public CardinalityExtractorPlanVisitor(Lookup lookup, boolean ofAllDrivers)
        {
            this.lookup = requireNonNull(lookup, "lookup is null");
            this.ofAllDrivers = ofAllDrivers;
        }

        @Override
        protected Range<Long> visitPlan(PlanNode node, Void context)
        {
            return Range.atLeast(0L);
        }

        @Override
        public Range<Long> visitGroupReference(GroupReference node, Void context)
        {
            return lookup.resolve(node).accept(this, context);
        }

        @Override
        public Range<Long> visitEnforceSingleRow(EnforceSingleRowNode node, Void context)
        {
            return Range.singleton(1L);
        }

        @Override
        public Range<Long> visitAggregation(AggregationNode node, Void context)
        {
            if (node.hasSingleGlobalAggregation()) {
                // only single default aggregation which will produce exactly single row
                return Range.singleton(1L);
            }

            Range<Long> sourceCardinalityRange = node.getSource().accept(this, null);

            long lower;
            if (node.hasDefaultOutput() || sourceCardinalityRange.lowerEndpoint() > 0) {
                lower = 1;
            }
            else {
                lower = 0;
            }

            if (sourceCardinalityRange.hasUpperBound()) {
                long upper = Math.max(lower, sourceCardinalityRange.upperEndpoint());
                return Range.closed(lower, upper);
            }

            return Range.atLeast(lower);
        }

        @Override
        public Range<Long> visitExchange(ExchangeNode node, Void context)
        {
            if (node.getSources().size() == 1) {
                return getOnlyElement(node.getSources()).accept(this, null);
            }
            return Range.atLeast(0L);
        }

        @Override
        public Range<Long> visitProject(ProjectNode node, Void context)
        {
            return node.getSource().accept(this, null);
        }

        @Override
        public Range<Long> visitFilter(FilterNode node, Void context)
        {
            Range<Long> sourceCardinalityRange = node.getSource().accept(this, null);
            if (sourceCardinalityRange.hasUpperBound()) {
                return Range.closed(0L, sourceCardinalityRange.upperEndpoint());
            }
            return Range.atLeast(0L);
        }

        @Override
        public Range<Long> visitValues(ValuesNode node, Void context)
        {
            return Range.singleton((long) node.getRowCount());
        }

        @Override
        public Range<Long> visitOffset(OffsetNode node, Void context)
        {
            Range<Long> sourceCardinalityRange = node.getSource().accept(this, null);

            long lower = max(sourceCardinalityRange.lowerEndpoint() - node.getCount(), 0L);

            if (sourceCardinalityRange.hasUpperBound()) {
                return Range.closed(lower, max(sourceCardinalityRange.upperEndpoint() - node.getCount(), 0L));
            }
            return Range.atLeast(lower);
        }

        @Override
        public Range<Long> visitLimit(LimitNode node, Void context)
        {
            if (node.isWithTies() || (ofAllDrivers && node.isPartial())) {
                return applyLowerBoundOfLimit(node.getSource(), node.getCount());
            }

            return applyLimit(node.getSource(), node.getCount());
        }

        @Override
        public Range<Long> visitDistinctLimit(DistinctLimitNode node, Void context)
        {
            Range<Long> sourceCardinalityRange = node.getSource().accept(this, null);
            long lower = min(1L, min(node.getLimit(), sourceCardinalityRange.lowerEndpoint()));
            if (node.isPartial()) {
                if (node.getLimit() == 0) {
                    return Range.singleton(0L);
                }
                if (sourceCardinalityRange.hasUpperBound()) {
                    return Range.closed(lower, sourceCardinalityRange.upperEndpoint());
                }
                return Range.atLeast(lower);
            }

            long upper = node.getLimit();
            if (sourceCardinalityRange.hasUpperBound()) {
                upper = min(upper, sourceCardinalityRange.upperEndpoint());
            }
            return Range.closed(lower, upper);
        }

        @Override
        public Range<Long> visitExplainAnalyze(ExplainAnalyzeNode node, Void context)
        {
            return Range.singleton(1L);
        }

        @Override
        public Range<Long> visitRowNumber(RowNumberNode node, Void context)
        {
            if (node.getMaxRowCountPerPartition().isEmpty()) {
                return node.getSource().accept(this, null);
            }

            int maxRowCountPerPartition = node.getMaxRowCountPerPartition().get();
            if (node.getPartitionBy().isEmpty()) {
                return applyLimit(node.getSource(), maxRowCountPerPartition);
            }

            Range<Long> sourceCardinalityRange = node.getSource().accept(this, null);
            long lower = min(sourceCardinalityRange.lowerEndpoint(), maxRowCountPerPartition);
            if (sourceCardinalityRange.hasUpperBound()) {
                return Range.closed(lower, sourceCardinalityRange.upperEndpoint());
            }
            return Range.atLeast(lower);
        }

        @Override
        public Range<Long> visitTopN(TopNNode node, Void context)
        {
            if (ofAllDrivers && node.getStep() == TopNNode.Step.PARTIAL) {
                return applyLowerBoundOfLimit(node.getSource(), node.getCount());
            }

            return applyLimit(node.getSource(), node.getCount());
        }

        @Override
        public Range<Long> visitWindow(WindowNode node, Void context)
        {
            return node.getSource().accept(this, null);
        }

        /**
         * Returns the bounds of a limit that keeps at least the given number of rows if there are that many, but can keep more.
         */
        private Range<Long> applyLowerBoundOfLimit(PlanNode source, long limit)
        {
            Range<Long> sourceCardinalityRange = source.accept(this, null);
            long lower = min(limit, sourceCardinalityRange.lowerEndpoint());
            if (sourceCardinalityRange.hasUpperBound()) {
                return Range.closed(lower, sourceCardinalityRange.upperEndpoint());
            }
            return Range.atLeast(lower);
        }

        private Range<Long> applyLimit(PlanNode source, long limit)
        {
            Range<Long> sourceCardinalityRange = source.accept(this, null);
            if (sourceCardinalityRange.hasUpperBound()) {
                limit = min(sourceCardinalityRange.upperEndpoint(), limit);
            }
            long lower = min(limit, sourceCardinalityRange.lowerEndpoint());
            return Range.closed(lower, limit);
        }
    }
}
