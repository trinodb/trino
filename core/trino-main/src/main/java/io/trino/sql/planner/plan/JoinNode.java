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
import com.google.errorprone.annotations.Immutable;
import io.trino.cost.PlanNodeStatsAndCostSummary;
import io.trino.metadata.Metadata;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.type.CharVarcharCoercion;
import jakarta.annotation.Nullable;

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
import static io.trino.sql.planner.plan.JoinType.LEFT_ANTI;
import static io.trino.sql.planner.plan.JoinType.LEFT_MARK;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.plan.JoinType.RIGHT_ANTI;
import static io.trino.sql.planner.plan.JoinType.RIGHT_MARK;
import static io.trino.sql.planner.plan.JoinType.RIGHT_SEMI;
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
        this(id, type, left, right, criteria, leftOutputSymbols, rightOutputSymbols, maySkipOutputDuplicates, filter, distributionType, spillable, dynamicFilters, reorderJoinStatsAndCost, null);
    }

    /**
     * Builds a join, as a variation of {@code validated} if that is not null. Nothing compares a
     * join's output symbols against its sources except this constructor, so building a bad join
     * otherwise fails only when the plan runs. The check therefore runs for every join a rule newly
     * builds, but is skipped by the copy methods below, which only vary a node that has already
     * passed it: during join enumeration those copies make up all but one of the join nodes each
     * candidate builds, and ValidateDependenciesChecker re-checks the plan that is finally
     * produced. A copy that keeps both lists of output symbols also shares their concatenation.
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
            @Nullable JoinNode validated)
    {
        super(id);
        requireNonNull(type, "type is null");
        requireNonNull(left, "left is null");
        requireNonNull(right, "right is null");
        requireNonNull(criteria, "criteria is null");
        requireNonNull(leftOutputSymbols, "leftOutputSymbols is null");
        requireNonNull(rightOutputSymbols, "rightOutputSymbols is null");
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
        if (validated != null && validated.leftOutputSymbols == this.leftOutputSymbols && validated.rightOutputSymbols == this.rightOutputSymbols) {
            this.outputSymbols = validated.outputSymbols;
        }
        else {
            this.outputSymbols = ImmutableList.<Symbol>builder()
                    .addAll(this.leftOutputSymbols)
                    .addAll(this.rightOutputSymbols)
                    .build();
        }

        if (validated == null) {
            validateSymbols(left, right, criteria, leftOutputSymbols, rightOutputSymbols, filter);
        }

        if (type.isSemiOrAnti() || type.isMark()) {
            checkArgument(!criteria.isEmpty(), "%s join has no equi criteria", type);
        }
        if (type.isSemiOrAnti()) {
            checkArgument(
                    type.outputsOnlyLeft() ? rightOutputSymbols.isEmpty() : leftOutputSymbols.isEmpty(),
                    "%s join outputs symbols of the side it only matches against",
                    type);
        }

        if (distributionType.isPresent()) {
            // The implementation of joins that track matches on the right side only works if the data is hash partitioned.
            checkArgument(
                    !(distributionType.get() == REPLICATED && type.tracksRightMatches()),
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
                this);
    }

    private static void validateSymbols(
            PlanNode left,
            PlanNode right,
            List<EquiJoinClause> criteria,
            List<Symbol> leftOutputSymbols,
            List<Symbol> rightOutputSymbols,
            Optional<Expression> filter)
    {
        List<Symbol> leftSymbols = left.getOutputSymbols();
        List<Symbol> rightSymbols = right.getOutputSymbols();

        checkArgument(containsAll(leftSymbols, leftOutputSymbols), "Left source inputs do not contain all left output symbols");
        checkArgument(containsAll(rightSymbols, rightOutputSymbols), "Right source inputs do not contain all right output symbols");

        filter.ifPresent(expression -> {
            Set<Symbol> inputs = ImmutableSet.<Symbol>builder().addAll(leftSymbols).addAll(rightSymbols).build();
            checkArgument(
                    inputs.containsAll(SymbolsExtractor.extractAll(expression)),
                    "Some filter inputs missing from left/right: %s, left = %s, right = %s",
                    expression,
                    leftSymbols,
                    rightSymbols);
        });

        criteria.forEach(equiJoinClause ->
                checkArgument(
                        leftSymbols.contains(equiJoinClause.getLeft()) &&
                                rightSymbols.contains(equiJoinClause.getRight()),
                        "Equality join criteria should be normalized according to join sides: %s",
                        equiJoinClause));
    }

    /**
     * Whether {@code symbols} has every one of {@code required}. Output symbols are nearly always
     * picked from the source's in order, which two cursors confirm without hashing either list.
     */
    private static boolean containsAll(List<Symbol> symbols, List<Symbol> required)
    {
        int position = 0;
        for (Symbol symbol : required) {
            while (position < symbols.size() && !symbols.get(position).equals(symbol)) {
                position++;
            }
            if (position == symbols.size()) {
                // not picked in order, so look each one up
                return ImmutableSet.copyOf(symbols).containsAll(required);
            }
            position++;
        }
        return true;
    }

    private static JoinType flipType(JoinType type)
    {
        return switch (type) {
            case INNER -> INNER;
            case FULL -> FULL;
            case LEFT -> RIGHT;
            case RIGHT -> LEFT;
            case LEFT_SEMI -> RIGHT_SEMI;
            case LEFT_ANTI -> RIGHT_ANTI;
            case RIGHT_SEMI -> LEFT_SEMI;
            case RIGHT_ANTI -> LEFT_ANTI;
            case LEFT_MARK -> RIGHT_MARK;
            case RIGHT_MARK -> LEFT_MARK;
        };
    }

    private static List<EquiJoinClause> flipJoinCriteria(List<EquiJoinClause> joinCriteria)
    {
        // without a stream: the join enumerator flips every candidate join
        ImmutableList.Builder<EquiJoinClause> flipped = ImmutableList.builderWithExpectedSize(joinCriteria.size());
        for (EquiJoinClause clause : joinCriteria) {
            flipped.add(clause.flip());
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
        return new JoinNode(getId(), type, left, right, criteria, leftOutputSymbols, rightOutputSymbols, maySkipOutputDuplicates, filter, Optional.of(distributionType), spillable, dynamicFilters, reorderJoinStatsAndCost, this);
    }

    public JoinNode withSpillable(boolean spillable)
    {
        return new JoinNode(getId(), type, left, right, criteria, leftOutputSymbols, rightOutputSymbols, maySkipOutputDuplicates, filter, distributionType, Optional.of(spillable), dynamicFilters, reorderJoinStatsAndCost);
    }

    public JoinNode withMaySkipOutputDuplicates(boolean maySkipOutputDuplicates)
    {
        return new JoinNode(getId(), type, left, right, criteria, leftOutputSymbols, rightOutputSymbols, maySkipOutputDuplicates, filter, distributionType, spillable, dynamicFilters, reorderJoinStatsAndCost);
    }

    public JoinNode withReorderJoinStatsAndCost(PlanNodeStatsAndCostSummary statsAndCost)
    {
        return new JoinNode(getId(), type, left, right, criteria, leftOutputSymbols, rightOutputSymbols, maySkipOutputDuplicates, filter, distributionType, spillable, dynamicFilters, Optional.of(statsAndCost), this);
    }

    public JoinNode withoutDynamicFilters()
    {
        return new JoinNode(getId(), type, left, right, criteria, leftOutputSymbols, rightOutputSymbols, maySkipOutputDuplicates, filter, distributionType, spillable, ImmutableMap.of(), reorderJoinStatsAndCost);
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
