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

package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.metadata.Metadata;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Match;
import io.trino.sql.planner.NodeAndMappings;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.optimizations.Cardinality;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.optimizations.decorrelation.DependentJoinAlgebra;
import io.trino.sql.planner.optimizations.decorrelation.PlainJoinForms;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.type.CharVarcharCoercion;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.StandardErrorCode.SUBQUERY_MULTIPLE_ROWS;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.equalityClause;
import static io.trino.sql.planner.LogicalPlanner.failFunction;
import static io.trino.sql.planner.optimizations.QueryCardinalityUtil.extractCardinality;
import static io.trino.sql.planner.optimizations.SymbolMapper.symbolMapper;
import static io.trino.sql.planner.optimizations.decorrelation.CorrelatedSubqueryShapes.correlationOnlyInFilters;
import static io.trino.sql.planner.optimizations.decorrelation.DependentJoinAlgebra.correlationMapping;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;

/// A non-aggregate scalar subquery `(SELECT u.b … WHERE correlated)` wraps its body in an
/// `EnforceSingleRowNode` (exactly one row: NULL-filled if empty, error if >1), possibly
/// under projections (e.g. coercions of the scalar value). The projections are stripped and
/// re-applied above the decorrelated result, where the input columns are in scope — sound
/// even when they reference correlation, since the original evaluates them over the
/// enforced (possibly NULL-filled) row for every outer row alike.
public class DecorrelateScalarSubqueryViaDependentJoin
        extends DependentJoinFrameworkRule
{
    public DecorrelateScalarSubqueryViaDependentJoin(PlannerContext plannerContext)
    {
        super(plannerContext);
    }

    @Override
    protected Optional<PlanNode> apply(CorrelatedJoinNode node, DependentJoinAlgebra algebra, Context context)
    {
        return new Rewriter(plannerContext(), context, algebra).decorrelate(node);
    }

    private static final class Rewriter
    {
        private final PlanNodeIdAllocator idAllocator;
        private final SymbolAllocator symbolAllocator;
        private final Lookup lookup;
        private final Metadata metadata;
        private final CharVarcharCoercion charVarcharCoercion;
        private final DependentJoinAlgebra algebra;
        private final PlainJoinForms forms;

        private Rewriter(PlannerContext plannerContext, Context context, DependentJoinAlgebra algebra)
        {
            this.idAllocator = context.getIdAllocator();
            this.symbolAllocator = context.getSymbolAllocator();
            this.lookup = context.getLookup();
            this.metadata = plannerContext.getMetadata();
            this.charVarcharCoercion = getCharVarcharCoercion(context.getSession());
            this.algebra = algebra;
            this.forms = new PlainJoinForms(context.getIdAllocator(), context.getSymbolAllocator(), context.getLookup(), plannerContext, charVarcharCoercion);
        }

        private Optional<PlanNode> decorrelate(CorrelatedJoinNode correlatedJoin)
        {
            Set<Symbol> correlation = ImmutableSet.copyOf(correlatedJoin.getCorrelation());
            PlanNode input = correlatedJoin.getInput();

            List<ProjectNode> scalarProjections = new ArrayList<>();
            PlanNode scalarShape = lookup.resolve(correlatedJoin.getSubquery());
            while (scalarShape instanceof ProjectNode project) {
                scalarProjections.add(project);
                scalarShape = lookup.resolve(project.getSource());
            }
            if (!(scalarShape instanceof EnforceSingleRowNode scalarEnforce) || !correlatedJoin.getFilter().equals(TRUE)) {
                return Optional.empty();
            }
            EnforceSingleRowNode enforce = renameSelectedCorrelation(scalarEnforce, correlation, scalarProjections);
            // Filter-only correlation takes the cardinality-aware legacy forms (a plain join when
            // the body is provably ≤1 row, one LEFT join + a MarkDistinct row-count check
            // otherwise), falling back to the magic-set + per-group row_number for bodies deeper
            // than those forms lift (e.g. a grouped aggregation or bound under the enforce); the
            // projection-correlated case (the scalar value references correlation, which legacy
            // can't decorrelate) goes to the magic-set directly.
            Optional<PlanNode> scalar = correlationOnlyInFilters(enforce, correlation, lookup)
                    ? decorrelateFilterOnlyScalar(enforce, input, correlation)
                      .or(() -> decorrelateScalarViaMagicSet(enforce, input, correlatedJoin.getCorrelation()))
                    : decorrelateScalarViaMagicSet(enforce, input, correlatedJoin.getCorrelation());
            return scalar
                    .map(plan -> algebra.reapplyProjections(plan, scalarProjections, input, TRUE))
                    .map(plan -> algebra.restrictOutputs(plan, correlatedJoin.getOutputSymbols()));
        }

        /// A scalar subquery that selects a correlation symbol directly (e.g. `(SELECT o.col FROM u)`)
        /// outputs it under the outer symbol, so the decorrelated join would output that symbol from
        /// both sides and, for an outer row whose body is empty, NULL-fill the outer column itself
        /// instead of only the scalar. Gives the enforced value its own symbol and rewrites the
        /// projections above the enforce, which read the enforced value, to it.
        private EnforceSingleRowNode renameSelectedCorrelation(EnforceSingleRowNode enforce, Set<Symbol> correlation, List<ProjectNode> scalarProjections)
        {
            Map<Symbol, Symbol> renamed = new LinkedHashMap<>();
            for (Symbol symbol : enforce.getOutputSymbols()) {
                if (correlation.contains(symbol)) {
                    renamed.put(symbol, symbolAllocator.newSymbol(symbol));
                }
            }
            if (renamed.isEmpty()) {
                return enforce;
            }
            Assignments.Builder assignments = Assignments.builder();
            for (Symbol symbol : enforce.getOutputSymbols()) {
                assignments.put(renamed.getOrDefault(symbol, symbol), symbol.toSymbolReference());
            }
            // The projections pass the enforced value through under the renamed symbol as well, so none
            // of them redefines an input symbol. The outermost projection is the scalar's output: a
            // correlation symbol it still selects is the input's value, which the input provides.
            SymbolMapper mapper = symbolMapper(renamed);
            for (int i = 0; i < scalarProjections.size(); i++) {
                Assignments.Builder projected = Assignments.builder();
                boolean outermost = i == 0;
                scalarProjections.get(i).getAssignments().forEach((symbol, expression) -> {
                    if (!(outermost && correlation.contains(symbol))) {
                        projected.put(outermost ? symbol : mapper.map(symbol), mapper.map(expression));
                    }
                });
                ProjectNode project = scalarProjections.get(i);
                scalarProjections.set(i, new ProjectNode(project.getId(), project.getSource(), projected.build()));
            }
            return new EnforceSingleRowNode(
                    idAllocator.getNextId(),
                    new ProjectNode(idAllocator.getNextId(), enforce.getSource(), assignments.build()));
        }

        /// Filter-only-correlated non-aggregate scalar subquery — the cardinality-aware forms of the
        /// legacy `TransformCorrelatedScalarSubquery`. A body provably producing at most one row
        /// needs no runtime check: `EnforceSingleRowNode` degenerates to NULL-extending LEFT-join
        /// semantics, so the bare body goes through the full LEFT decorrelation pipeline (a plain
        /// cross-product first when it produces exactly one row). A general body takes one LEFT join of
        /// the uniquely-tagged input plus a `MarkDistinct`/fail check enforcing the per-outer-row
        /// single-row contract.
        private Optional<PlanNode> decorrelateFilterOnlyScalar(EnforceSingleRowNode enforce, PlanNode input, Set<Symbol> correlation)
        {
            PlanNode body = enforce.getSource();
            Cardinality cardinality = extractCardinality(body, lookup);
            if (cardinality.isAtMostScalar()) {
                if (cardinality.isScalar()) {
                    // Exactly one row per outer row — the enforce is a no-op and the dependent join is
                    // a plain (residual) product.
                    return Optional.of(algebra.dependentJoin(input, body, correlation));
                }
                return leftJoinBody(input, body, correlation);
            }
            PlanNode taggedInput = new AssignUniqueId(idAllocator.getNextId(), input, symbolAllocator.newSymbol("unique", BIGINT));
            Optional<PlanNode> joined = leftJoinBody(taggedInput, body, correlation);
            if (joined.isEmpty()) {
                return Optional.empty();
            }
            Symbol isDistinct = symbolAllocator.newSymbol("is_distinct", BOOLEAN);
            PlanNode marked = new MarkDistinctNode(idAllocator.getNextId(), joined.get(), isDistinct, taggedInput.getOutputSymbols());
            Symbol matchOperand = symbolAllocator.newSymbol("match_operand", BOOLEAN);
            return Optional.of(new FilterNode(
                    idAllocator.getNextId(),
                    marked,
                    new Match(
                            isDistinct.toSymbolReference(),
                            ImmutableList.of(equalityClause(metadata, charVarcharCoercion, matchOperand, TRUE, TRUE)),
                            new Cast(failFunction(metadata, charVarcharCoercion, SUBQUERY_MULTIPLE_ROWS, "Scalar sub-query has returned multiple rows"), BOOLEAN))));
        }

        /// The LEFT decorrelation pipeline over a bare subquery body: the bound-below-join and
        /// plain-join forms first, the magic-set as the general fallback (which bails gracefully when
        /// the input carries a synthetic unique id, since `PlanCopier` cannot clone it).
        private Optional<PlanNode> leftJoinBody(PlanNode input, PlanNode body, Set<Symbol> correlation)
        {
            Optional<PlanNode> result = forms.tryPlainJoinLimit(JoinType.LEFT, input, body, correlation);
            if (result.isEmpty()) {
                result = forms.tryPlainLeftJoinDistinct(input, body, correlation);
            }
            if (result.isEmpty()) {
                result = forms.tryGroupedAggregationLeftJoin(input, body, correlation);
            }
            if (result.isEmpty()) {
                result = forms.tryPlainLeftJoin(input, body, correlation);
            }
            if (result.isEmpty()) {
                result = algebra.magicSetJoin(JoinType.LEFT, input, body, ImmutableList.copyOf(correlation), TRUE, body.getOutputSymbols());
            }
            return result;
        }

        /// Non-aggregate scalar subquery `(SELECT u.b … WHERE correlated)` — `EnforceSingleRowNode`
        /// over the body. Decorrelates the body per distinct correlation value, enforces ≤1 row per
        /// group (failing otherwise, like the original), then LEFT-joins the input back on the
        /// correlation columns so an empty group NULL-fills the scalar — matching
        /// `EnforceSingleRowNode`'s exactly-one-row semantics.
        private Optional<PlanNode> decorrelateScalarViaMagicSet(EnforceSingleRowNode enforce, PlanNode input, List<Symbol> correlation)
        {
            PlanNode source = enforce.getSource();
            if (!algebra.canShareEvaluation(source, correlation)) {
                return Optional.empty();
            }

            Optional<NodeAndMappings> cloneOptional = algebra.copyInput(input, correlation);
            if (cloneOptional.isEmpty()) {
                return Optional.empty();
            }
            NodeAndMappings clone = cloneOptional.get();
            List<Symbol> clonedCorrelation = clone.getFields();
            PlanNode distinctCorrelation = singleAggregation(
                    idAllocator.getNextId(),
                    clone.getNode(),
                    ImmutableMap.of(),
                    singleGroupingSet(clonedCorrelation));
            Optional<PlanNode> reboundSource = algebra.rebindCorrelation(source, correlationMapping(correlation, clonedCorrelation));
            if (reboundSource.isEmpty()) {
                return Optional.empty();
            }
            // The rows are numbered per distinct correlation value, which a unique id identifies. A predicate on
            // the scalar value can reference the correlation columns, as when the subquery selects one, so
            // partitioning by them would let predicate pushdown remove whole groups before they are counted.
            Symbol group = symbolAllocator.newSymbol("group", BIGINT);
            PlanNode distinctCorrelationWithId = new AssignUniqueId(idAllocator.getNextId(), distinctCorrelation, group);
            PlanNode perD = algebra.dependentJoin(distinctCorrelationWithId, reboundSource.get(), ImmutableSet.copyOf(clonedCorrelation));

            // Enforce ≤1 source row per correlation group; fail (at runtime) on the 2nd row.
            Symbol rowNumber = symbolAllocator.newSymbol("row_number", BIGINT);
            PlanNode numbered = new RowNumberNode(idAllocator.getNextId(), perD, ImmutableList.of(group), false, rowNumber, Optional.empty());
            Symbol matchOperand = symbolAllocator.newSymbol("match_operand", BOOLEAN);
            PlanNode checked = new FilterNode(
                    idAllocator.getNextId(),
                    numbered,
                    new Match(
                            comparison(metadata, charVarcharCoercion, LESS_THAN_OR_EQUAL, rowNumber.toSymbolReference(), new Constant(BIGINT, 1L)),
                            ImmutableList.of(equalityClause(metadata, charVarcharCoercion, matchOperand, TRUE, TRUE)),
                            new Cast(failFunction(metadata, charVarcharCoercion, SUBQUERY_MULTIPLE_ROWS, "Scalar sub-query has returned multiple rows"), BOOLEAN)));

            // The filter alone does not order the check before a predicate on the scalar that the
            // optimizer merges into it, which could remove the extra rows first. The scalar values
            // therefore carry the check too, so evaluating such a predicate performs it.
            List<Symbol> subqueryOutputs = enforce.getOutputSymbols();
            Assignments.Builder checkedOutputs = Assignments.builder();
            for (Symbol symbol : checked.getOutputSymbols()) {
                if (subqueryOutputs.contains(symbol)) {
                    checkedOutputs.put(symbol, new Match(
                            comparison(metadata, charVarcharCoercion, LESS_THAN_OR_EQUAL, rowNumber.toSymbolReference(), new Constant(BIGINT, 1L)),
                            ImmutableList.of(equalityClause(metadata, charVarcharCoercion, matchOperand, TRUE, symbol.toSymbolReference())),
                            new Cast(failFunction(metadata, charVarcharCoercion, SUBQUERY_MULTIPLE_ROWS, "Scalar sub-query has returned multiple rows"), symbol.type())));
                }
                else {
                    checkedOutputs.putIdentity(symbol);
                }
            }
            PlanNode joined = new JoinNode(
                    idAllocator.getNextId(),
                    JoinType.LEFT,
                    input,
                    new ProjectNode(idAllocator.getNextId(), checked, checkedOutputs.build()),
                    ImmutableList.of(),
                    input.getOutputSymbols(),
                    subqueryOutputs,
                    false,
                    Optional.of(algebra.correlationIdentical(correlation, clonedCorrelation)),
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of(),
                    Optional.empty());

            return Optional.of(joined);
        }
    }
}
