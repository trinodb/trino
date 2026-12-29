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
package io.trino.sql.planner.plan;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import com.google.errorprone.annotations.Immutable;
import io.trino.cost.PlanNodeStatsAndCostSummary;
import io.trino.metadata.Metadata;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.type.CharVarcharCoercion;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

@Immutable
public class JoinNode
        extends PlanNode
{
    public enum DistributionType
    {
        PARTITIONED,
        REPLICATED,
    }

    private final JoinType type;
    private final PlanNode left;
    private final PlanNode right;
    private final List<EquiJoinClause> criteria;
    private final List<Symbol> leftOutputSymbols;
    private final List<Symbol> rightOutputSymbols;
    private final boolean maySkipOutputDuplicates;
    private final Optional<Expression> filter;
    private final Optional<DistributionType> distributionType;
    private final Optional<Boolean> spillable;
    private final Map<DynamicFilterId, Symbol> dynamicFilters;

    // stats and cost used for join reordering
    private final Optional<PlanNodeStatsAndCostSummary> reorderJoinStatsAndCost;

    // the concatenation of the two output symbol lists, which is asked for often enough that
    // rebuilding it every time shows up in planning profiles
    private final List<Symbol> outputSymbols;

    @JsonCreator
    public JoinNode(
            @JsonProperty("id") PlanNodeId id,
            @JsonProperty("type") JoinType type,
            @JsonProperty("left") PlanNode left,
            @JsonProperty("right") PlanNode right,
            @JsonProperty("criteria") List<EquiJoinClause> criteria,
            @JsonProperty("leftOutputSymbols") List<Symbol> leftOutputSymbols,
            @JsonProperty("rightOutputSymbols") List<Symbol> rightOutputSymbols,
            @JsonProperty("maySkipOutputDuplicates") boolean maySkipOutputDuplicates,
            @JsonProperty("filter") Optional<Expression> filter,
            @JsonProperty("distributionType") Optional<DistributionType> distributionType,
            @JsonProperty("spillable") Optional<Boolean> spillable,
            @JsonProperty("dynamicFilters") Map<DynamicFilterId, Symbol> dynamicFilters,
            @JsonProperty("reorderJoinStatsAndCost") Optional<PlanNodeStatsAndCostSummary> reorderJoinStatsAndCost)
    {
        this(id, type, left, right, criteria, leftOutputSymbols, rightOutputSymbols, maySkipOutputDuplicates, filter, distributionType, spillable, dynamicFilters, reorderJoinStatsAndCost, true);
    }

    /**
     * Builds a join without checking that its output symbols line up with its sources. Nothing
     * compares a join's output symbols against its sources except this constructor, so building a
     * bad join otherwise fails only when the plan runs. The check therefore runs for every join a
     * rule newly builds, but is skipped by the copy methods below, which only vary a node that has
     * already passed it: during join enumeration those copies make up all but one of the join
     * nodes each candidate builds, and ValidateDependenciesChecker re-checks the plan that is
     * finally produced.
     */
    private JoinNode(
            PlanNodeId id,
            JoinType type,
            PlanNode left,
            PlanNode right,
            List<EquiJoinClause> criteria,
            List<Symbol> leftOutputSymbols,
            List<Symbol> rightOutputSymbols,
            boolean maySkipOutputDuplicates,
            Optional<Expression> filter,
            Optional<DistributionType> distributionType,
            Optional<Boolean> spillable,
            Map<DynamicFilterId, Symbol> dynamicFilters,
            Optional<PlanNodeStatsAndCostSummary> reorderJoinStatsAndCost,
            boolean validateSymbols)
    {
        this(id,
                type,
                left,
                right,
                criteria,
                leftOutputSymbols,
                rightOutputSymbols,
                combineOutputSymbols(leftOutputSymbols, rightOutputSymbols),
                maySkipOutputDuplicates,
                filter,
                distributionType,
                spillable,
                dynamicFilters,
                reorderJoinStatsAndCost,
                validateSymbols);
    }

    private JoinNode(
            PlanNodeId id,
            JoinType type,
            PlanNode left,
            PlanNode right,
            List<EquiJoinClause> criteria,
            List<Symbol> leftOutputSymbols,
            List<Symbol> rightOutputSymbols,
            List<Symbol> outputSymbols,
            boolean maySkipOutputDuplicates,
            Optional<Expression> filter,
            Optional<DistributionType> distributionType,
            Optional<Boolean> spillable,
            Map<DynamicFilterId, Symbol> dynamicFilters,
            Optional<PlanNodeStatsAndCostSummary> reorderJoinStatsAndCost,
            boolean validateSymbols)
    {
        super(id);
        requireNonNull(type, "type is null");
        requireNonNull(left, "left is null");
        requireNonNull(right, "right is null");
        requireNonNull(criteria, "criteria is null");
        requireNonNull(leftOutputSymbols, "leftOutputSymbols is null");
        requireNonNull(rightOutputSymbols, "rightOutputSymbols is null");
        requireNonNull(outputSymbols, "outputSymbols is null");
        requireNonNull(filter, "filter is null");
        requireNonNull(distributionType, "distributionType is null");
        requireNonNull(spillable, "spillable is null");

        this.type = type;
        this.left = left;
        this.right = right;
        this.criteria = ImmutableList.copyOf(criteria);
        this.leftOutputSymbols = ImmutableList.copyOf(leftOutputSymbols);
        this.rightOutputSymbols = ImmutableList.copyOf(rightOutputSymbols);
        this.maySkipOutputDuplicates = maySkipOutputDuplicates;
        this.filter = filter;
        this.distributionType = distributionType;
        this.spillable = spillable;
        this.dynamicFilters = ImmutableMap.copyOf(requireNonNull(dynamicFilters, "dynamicFilters is null"));
        this.reorderJoinStatsAndCost = requireNonNull(reorderJoinStatsAndCost, "reorderJoinStatsAndCost is null");
        this.outputSymbols = ImmutableList.copyOf(outputSymbols);

        if (validateSymbols) {
            validateSymbols(left, right, this.criteria, this.leftOutputSymbols, this.rightOutputSymbols, filter);
        }

        if (distributionType.isPresent()) {
            // The implementation of full outer join only works if the data is hash partitioned.
            checkArgument(
                    !(distributionType.get() == REPLICATED && (type == RIGHT || type == FULL)),
                    "%s join do not work with %s distribution type",
                    type,
                    distributionType.get());
        }

        if (!this.dynamicFilters.isEmpty()) {
            Set<Symbol> rightSymbols = ImmutableSet.copyOf(right.getOutputSymbols());
            for (Symbol symbol : this.dynamicFilters.values()) {
                checkArgument(rightSymbols.contains(symbol), "Right join input doesn't contain symbol for dynamic filter: %s", symbol);
            }
        }
    }

    private static List<Symbol> combineOutputSymbols(List<Symbol> leftOutputSymbols, List<Symbol> rightOutputSymbols)
    {
        requireNonNull(leftOutputSymbols, "leftOutputSymbols is null");
        requireNonNull(rightOutputSymbols, "rightOutputSymbols is null");
        if (leftOutputSymbols.isEmpty()) {
            return ImmutableList.copyOf(rightOutputSymbols);
        }
        if (rightOutputSymbols.isEmpty()) {
            return ImmutableList.copyOf(leftOutputSymbols);
        }
        return ImmutableList.<Symbol>builderWithExpectedSize(leftOutputSymbols.size() + rightOutputSymbols.size())
                .addAll(leftOutputSymbols)
                .addAll(rightOutputSymbols)
                .build();
    }

    public JoinNode flipChildren()
    {
        return new JoinNode(
                getId(),
                flipType(type),
                right,
                left,
                flipJoinCriteria(criteria),
                rightOutputSymbols,
                leftOutputSymbols,
                maySkipOutputDuplicates,
                filter,
                distributionType,
                spillable,
                ImmutableMap.of(), // dynamicFilters are invalid after flipping children
                reorderJoinStatsAndCost,
                false);
    }

    private static void validateSymbols(
            PlanNode left,
            PlanNode right,
            List<EquiJoinClause> criteria,
            List<Symbol> leftOutputSymbols,
            List<Symbol> rightOutputSymbols,
            Optional<Expression> filter)
    {
        List<Symbol> leftSourceSymbols = left.getOutputSymbols();
        List<Symbol> rightSourceSymbols = right.getOutputSymbols();

        Set<Symbol> leftSymbols = null;
        if (!isOrderedSubset(leftSourceSymbols, leftOutputSymbols)) {
            leftSymbols = ImmutableSet.copyOf(leftSourceSymbols);
            checkArgument(leftSymbols.containsAll(leftOutputSymbols), "Left source inputs do not contain all left output symbols");
        }

        Set<Symbol> rightSymbols = null;
        if (!isOrderedSubset(rightSourceSymbols, rightOutputSymbols)) {
            rightSymbols = ImmutableSet.copyOf(rightSourceSymbols);
            checkArgument(rightSymbols.containsAll(rightOutputSymbols), "Right source inputs do not contain all right output symbols");
        }

        if (filter.isPresent()) {
            Expression expression = filter.get();
            List<Symbol> filterSymbols = SymbolsExtractor.extractAll(expression);
            boolean allPresent = true;
            if (leftSymbols == null && rightSymbols == null && filterSymbols.size() <= 8) {
                for (int i = 0; i < filterSymbols.size(); i++) {
                    Symbol symbol = filterSymbols.get(i);
                    if (!leftSourceSymbols.contains(symbol) && !rightSourceSymbols.contains(symbol)) {
                        allPresent = false;
                        break;
                    }
                }
            }
            else {
                if (leftSymbols == null) {
                    leftSymbols = ImmutableSet.copyOf(leftSourceSymbols);
                }
                if (rightSymbols == null) {
                    rightSymbols = ImmutableSet.copyOf(rightSourceSymbols);
                }
                allPresent = Sets.union(leftSymbols, rightSymbols).containsAll(filterSymbols);
            }

            if (!allPresent) {
                if (leftSymbols == null) {
                    leftSymbols = ImmutableSet.copyOf(leftSourceSymbols);
                }
                if (rightSymbols == null) {
                    rightSymbols = ImmutableSet.copyOf(rightSourceSymbols);
                }
                checkArgument(
                        false,
                        "Some filter inputs missing from left/right: %s, left = %s, right = %s",
                        expression,
                        leftSymbols,
                        rightSymbols);
            }
        }

        if (!criteria.isEmpty()) {
            if (leftSymbols == null && rightSymbols == null && criteria.size() <= 8) {
                for (int i = 0; i < criteria.size(); i++) {
                    EquiJoinClause equiJoinClause = criteria.get(i);
                    checkArgument(
                            leftSourceSymbols.contains(equiJoinClause.getLeft()) &&
                                    rightSourceSymbols.contains(equiJoinClause.getRight()),
                            "Equality join criteria should be normalized according to join sides: %s",
                            equiJoinClause);
                }
            }
            else {
                if (leftSymbols == null) {
                    leftSymbols = ImmutableSet.copyOf(leftSourceSymbols);
                }
                if (rightSymbols == null) {
                    rightSymbols = ImmutableSet.copyOf(rightSourceSymbols);
                }
                for (int i = 0; i < criteria.size(); i++) {
                    EquiJoinClause equiJoinClause = criteria.get(i);
                    checkArgument(
                            leftSymbols.contains(equiJoinClause.getLeft()) &&
                                    rightSymbols.contains(equiJoinClause.getRight()),
                            "Equality join criteria should be normalized according to join sides: %s",
                            equiJoinClause);
                }
            }
        }
    }

    private static boolean isOrderedSubset(List<Symbol> superset, List<Symbol> subset)
    {
        if (superset == subset || subset.isEmpty()) {
            return true;
        }
        int subsetSize = subset.size();
        int supersetSize = superset.size();
        if (subsetSize > supersetSize) {
            return false;
        }
        int i = 0;
        for (int j = 0; j < supersetSize && i < subsetSize; j++) {
            if (superset.get(j).equals(subset.get(i))) {
                i++;
            }
        }
        return i == subsetSize;
    }

    private static JoinType flipType(JoinType type)
    {
        return switch (type) {
            case INNER -> INNER;
            case FULL -> FULL;
            case LEFT -> RIGHT;
            case RIGHT -> LEFT;
        };
    }

    private static List<EquiJoinClause> flipJoinCriteria(List<EquiJoinClause> joinCriteria)
    {
        if (joinCriteria.isEmpty()) {
            return ImmutableList.of();
        }
        ImmutableList.Builder<EquiJoinClause> flipped = ImmutableList.builderWithExpectedSize(joinCriteria.size());
        for (int i = 0; i < joinCriteria.size(); i++) {
            flipped.add(joinCriteria.get(i).flip());
        }
        return flipped.build();
    }

    @JsonProperty("type")
    public JoinType getType()
    {
        return type;
    }

    @JsonProperty("left")
    public PlanNode getLeft()
    {
        return left;
    }

    @JsonProperty("right")
    public PlanNode getRight()
    {
        return right;
    }

    @JsonProperty("criteria")
    public List<EquiJoinClause> getCriteria()
    {
        return criteria;
    }

    @JsonProperty("leftOutputSymbols")
    public List<Symbol> getLeftOutputSymbols()
    {
        return leftOutputSymbols;
    }

    @JsonProperty("rightOutputSymbols")
    public List<Symbol> getRightOutputSymbols()
    {
        return rightOutputSymbols;
    }

    @JsonProperty("filter")
    public Optional<Expression> getFilter()
    {
        return filter;
    }

    @Override
    public List<PlanNode> getSources()
    {
        return ImmutableList.of(left, right);
    }

    @Override
    public List<Symbol> getOutputSymbols()
    {
        return outputSymbols;
    }

    @JsonProperty("distributionType")
    public Optional<DistributionType> getDistributionType()
    {
        return distributionType;
    }

    @JsonProperty("spillable")
    public Optional<Boolean> isSpillable()
    {
        return spillable;
    }

    @JsonProperty("maySkipOutputDuplicates")
    public boolean isMaySkipOutputDuplicates()
    {
        return maySkipOutputDuplicates;
    }

    @JsonProperty
    public Map<DynamicFilterId, Symbol> getDynamicFilters()
    {
        return dynamicFilters;
    }

    @JsonProperty
    public Optional<PlanNodeStatsAndCostSummary> getReorderJoinStatsAndCost()
    {
        return reorderJoinStatsAndCost;
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context)
    {
        return visitor.visitJoin(this, context);
    }

    @Override
    public PlanNode replaceChildren(List<PlanNode> newChildren)
    {
        checkArgument(newChildren.size() == 2, "expected newChildren to contain 2 nodes");
        return new JoinNode(getId(), type, newChildren.get(0), newChildren.get(1), criteria, leftOutputSymbols, rightOutputSymbols, maySkipOutputDuplicates, filter, distributionType, spillable, dynamicFilters, reorderJoinStatsAndCost);
    }

    public JoinNode withDistributionType(DistributionType distributionType)
    {
        return new JoinNode(getId(), type, left, right, criteria, leftOutputSymbols, rightOutputSymbols, outputSymbols, maySkipOutputDuplicates, filter, Optional.of(distributionType), spillable, dynamicFilters, reorderJoinStatsAndCost, false);
    }

    public JoinNode withSpillable(boolean spillable)
    {
        return new JoinNode(getId(), type, left, right, criteria, leftOutputSymbols, rightOutputSymbols, outputSymbols, maySkipOutputDuplicates, filter, distributionType, Optional.of(spillable), dynamicFilters, reorderJoinStatsAndCost, false);
    }

    public JoinNode withMaySkipOutputDuplicates()
    {
        return new JoinNode(getId(), type, left, right, criteria, leftOutputSymbols, rightOutputSymbols, outputSymbols, true, filter, distributionType, spillable, dynamicFilters, reorderJoinStatsAndCost, false);
    }

    public JoinNode withReorderJoinStatsAndCost(PlanNodeStatsAndCostSummary statsAndCost)
    {
        return new JoinNode(getId(), type, left, right, criteria, leftOutputSymbols, rightOutputSymbols, outputSymbols, maySkipOutputDuplicates, filter, distributionType, spillable, dynamicFilters, Optional.of(statsAndCost), false);
    }

    public JoinNode withoutDynamicFilters()
    {
        return new JoinNode(getId(), type, left, right, criteria, leftOutputSymbols, rightOutputSymbols, outputSymbols, maySkipOutputDuplicates, filter, distributionType, spillable, ImmutableMap.of(), reorderJoinStatsAndCost, false);
    }

    public boolean isCrossJoin()
    {
        return criteria.isEmpty() && filter.isEmpty() && type == INNER;
    }

    public static class EquiJoinClause
    {
        private final Symbol left;
        private final Symbol right;

        @JsonCreator
        public EquiJoinClause(@JsonProperty("left") Symbol left, @JsonProperty("right") Symbol right)
        {
            this.left = requireNonNull(left, "left is null");
            this.right = requireNonNull(right, "right is null");
        }

        @JsonProperty("left")
        public Symbol getLeft()
        {
            return left;
        }

        @JsonProperty("right")
        public Symbol getRight()
        {
            return right;
        }

        public Expression toExpression(Metadata metadata, CharVarcharCoercion charVarcharCoercion)
        {
            return comparison(metadata, charVarcharCoercion, ComparisonOperator.EQUAL, left.toSymbolReference(), right.toSymbolReference());
        }

        public EquiJoinClause flip()
        {
            return new EquiJoinClause(right, left);
        }

        @Override
        public boolean equals(Object obj)
        {
            if (this == obj) {
                return true;
            }

            if (obj == null || !this.getClass().equals(obj.getClass())) {
                return false;
            }

            EquiJoinClause other = (EquiJoinClause) obj;

            return Objects.equals(this.left, other.left) &&
                    Objects.equals(this.right, other.right);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(left, right);
        }

        @Override
        public String toString()
        {
            return format("%s = %s", left, right);
        }
    }
}
