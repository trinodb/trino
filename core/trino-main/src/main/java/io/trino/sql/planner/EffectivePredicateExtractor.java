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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.spi.block.Block;
import io.trino.spi.block.SqlRow;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.iterative.GroupReference;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanVisitor;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.type.TypeUtils.isFloatingPointNaN;
import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.sql.DynamicFilters.extractDynamicFilters;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.expressionOrNullSymbols;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.IrUtils.filterDeterministicConjuncts;
import static java.util.Objects.requireNonNull;

/// Computes the effective predicate of a resolved plan node from its children's
/// effective predicates. Non-deterministic predicates cannot be pulled up and are ignored.
public class EffectivePredicateExtractor
{
    private static final Predicate<Entry<Symbol, ? extends Expression>> SYMBOL_MATCHES_EXPRESSION =
            entry -> entry.getValue().equals(entry.getKey().toSymbolReference());

    private final PlannerContext plannerContext;
    private final boolean useTableProperties;
    private final boolean substitutions;

    public EffectivePredicateExtractor(PlannerContext plannerContext, boolean useTableProperties)
    {
        this(plannerContext, useTableProperties, false);
    }

    private EffectivePredicateExtractor(PlannerContext plannerContext, boolean useTableProperties, boolean substitutions)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.useTableProperties = useTableProperties;
        this.substitutions = substitutions;
    }

    /// An extractor whose facts state the value of a projection or column mapping `x := f(y)` as
    /// `x IS NOT DISTINCT FROM f(y)`, which holds on every row. The `x = f(y)` that the other
    /// extractor states is null rather than true where `f(y)` is null, so it is not a fact about
    /// those rows, and a filter it appears to imply could not be dropped. These facts carry the
    /// substitution through [EqualityInference#withFacts], and state `=` only where a filter does.
    public static EffectivePredicateExtractor withSubstitutions(PlannerContext plannerContext, boolean useTableProperties)
    {
        return new EffectivePredicateExtractor(plannerContext, useTableProperties, true);
    }

    /// Binds the extractor to a provider's session, symbol allocator and children's facts. The
    /// returned extraction computes facts for one resolved node at a time and serves every node.
    public Extraction bind(Session session, SymbolAllocator symbolAllocator, EffectivePredicateProvider effectivePredicateProvider)
    {
        Visitor visitor = new Visitor(plannerContext, session, symbolAllocator, useTableProperties, substitutions, effectivePredicateProvider);
        return node -> {
            checkArgument(!(node instanceof GroupReference), "node is an unresolved group reference");
            return node.accept(visitor, null);
        };
    }

    public interface Extraction
    {
        /// Computes facts for one resolved node using the provider's facts for its children.
        Expression extract(PlanNode node);
    }

    private static class Visitor
            extends PlanVisitor<Expression, Void>
    {
        private final PlannerContext plannerContext;
        private final Metadata metadata;
        private final Session session;
        private final SymbolAllocator symbolAllocator;
        private final boolean useTableProperties;
        private final boolean substitutions;
        private final DomainTranslator domainTranslator;
        private final EffectivePredicateProvider effectivePredicateProvider;

        public Visitor(PlannerContext plannerContext, Session session, SymbolAllocator symbolAllocator, boolean useTableProperties, boolean substitutions, EffectivePredicateProvider effectivePredicateProvider)
        {
            this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
            this.metadata = plannerContext.getMetadata();
            this.session = requireNonNull(session, "session is null");
            this.symbolAllocator = requireNonNull(symbolAllocator, "symbolAllocator is null");
            this.useTableProperties = useTableProperties;
            this.substitutions = substitutions;
            this.domainTranslator = new DomainTranslator(metadata);
            this.effectivePredicateProvider = requireNonNull(effectivePredicateProvider, "effectivePredicateProvider is null");
        }

        @Override
        protected Expression visitPlan(PlanNode node, Void context)
        {
            return TRUE;
        }

        private Expression entryToEquality(Entry<Symbol, ? extends Expression> entry)
        {
            Reference reference = entry.getKey().toSymbolReference();
            Expression expression = entry.getValue();

            if (expression instanceof Constant constant && constant.value() == null) {
                return new IsNull(reference);
            }

            // A non-null constant makes the comparison true on every row. Otherwise, the expression can be null
            if (substitutions && !(expression instanceof Constant)) {
                return comparison(metadata, getCharVarcharCoercion(session), IDENTICAL, reference, expression);
            }

            // TODO: this is not correct with respect to NULLs ('reference IS NULL' would be correct, rather than 'reference = NULL')
            // TODO: switch this to 'IS NOT DISTINCT FROM' syntax when EqualityInference properly supports it
            return comparison(metadata, getCharVarcharCoercion(session), EQUAL, reference, expression);
        }

        @Override
        public Expression visitAggregation(AggregationNode node, Void context)
        {
            // GROUP BY () always produces a group, regardless of whether there's any
            // input (unlike the case where there are group by keys, which produce
            // no output if there's no input).
            // Therefore, we can't say anything about the effective predicate of the
            // output of such an aggregation.
            if (node.getGroupingKeys().isEmpty()) {
                return TRUE;
            }

            Expression underlyingPredicate = effectivePredicateProvider.getEffectivePredicate(node.getSource());

            return pullExpressionThroughSymbols(underlyingPredicate, node.getGroupingKeys());
        }

        @Override
        public Expression visitFilter(FilterNode node, Void context)
        {
            Expression underlyingPredicate = effectivePredicateProvider.getEffectivePredicate(node.getSource());
            // Runtime filters are not static facts. Pulling them through an outer join can
            // embed them in disjunctions that neither pushdown nor connector translation supports.
            Expression predicate = combineConjuncts(extractDynamicFilters(node.getPredicate()).staticConjuncts());

            DomainTranslator.ExtractionResult underlying = DomainTranslator.getExtractionResult(plannerContext, session, filterDeterministicConjuncts(underlyingPredicate));

            if (underlying.tupleDomain().isNone()) {
                // Effective predicate extraction is incorrect in the presence of nulls, which manifests as a NONE domain
                // In that case, ignore it and combine it into the filter directly
                // See EffectivePredicateExtractor.Visitor#entryToEquality
                // TODO: this should be removed once EffectivePredicate extraction is fixed for null handling
                return combineConjuncts(underlyingPredicate, predicate);
            }

            DomainTranslator.ExtractionResult current = DomainTranslator.getExtractionResult(plannerContext, session, filterDeterministicConjuncts(predicate));
            return combineConjuncts(
                    domainTranslator.toPredicate(getCharVarcharCoercion(session), underlying.tupleDomain().intersect(current.tupleDomain())),
                    underlying.remainingExpression(),
                    current.remainingExpression());
        }

        @Override
        public Expression visitExchange(ExchangeNode node, Void context)
        {
            return deriveCommonPredicates(node, source -> {
                Map<Symbol, Reference> mappings = new HashMap<>();
                for (int i = 0; i < node.getInputs().get(source).size(); i++) {
                    mappings.put(
                            node.getOutputSymbols().get(i),
                            node.getInputs().get(source).get(i).toSymbolReference());
                }
                return mappings.entrySet();
            });
        }

        @Override
        public Expression visitProject(ProjectNode node, Void context)
        {
            // TODO: add simple algebraic solver for projection translation (right now only considers identity projections)

            // Clear predicates involving symbols which are keys to non-identity assignments.
            // Assignment such as `s -> x + 1` establishes new semantics for symbol `s`.
            // If symbol `s` was present is the source plan and was included in underlying predicate, the predicate is no more valid.
            // Also, if symbol `s` is present in a project assignment's value, e.g. `s1 -> s + 1`, this assignment should't be used to derive equality.

            Expression underlyingPredicate = effectivePredicateProvider.getEffectivePredicate(node.getSource());

            List<Entry<Symbol, Expression>> nonIdentityAssignments = node.getAssignments().entrySet().stream()
                    .filter(SYMBOL_MATCHES_EXPRESSION.negate())
                    .collect(toImmutableList());

            Set<Symbol> newlyAssignedSymbols = nonIdentityAssignments.stream()
                    .map(Entry::getKey)
                    .collect(toImmutableSet());

            List<Expression> validUnderlyingEqualities = extractConjuncts(underlyingPredicate).stream()
                    .filter(expression -> Sets.intersection(SymbolsExtractor.extractUnique(expression), newlyAssignedSymbols).isEmpty())
                    .collect(toImmutableList());

            List<Expression> projectionEqualities = nonIdentityAssignments.stream()
                    .filter(assignment -> assignment.getKey().type().isComparable())
                    .filter(assignment -> Sets.intersection(SymbolsExtractor.extractUnique(assignment.getValue()), newlyAssignedSymbols).isEmpty())
                    .map(this::entryToEquality)
                    .collect(toImmutableList());

            return pullExpressionThroughSymbols(combineConjuncts(
                            ImmutableList.<Expression>builder()
                                    .addAll(projectionEqualities)
                                    .addAll(validUnderlyingEqualities)
                                    .build()),
                    node.getOutputSymbols());
        }

        @Override
        public Expression visitTopN(TopNNode node, Void context)
        {
            return effectivePredicateProvider.getEffectivePredicate(node.getSource());
        }

        @Override
        public Expression visitLimit(LimitNode node, Void context)
        {
            return effectivePredicateProvider.getEffectivePredicate(node.getSource());
        }

        @Override
        public Expression visitAssignUniqueId(AssignUniqueId node, Void context)
        {
            return effectivePredicateProvider.getEffectivePredicate(node.getSource());
        }

        @Override
        public Expression visitDistinctLimit(DistinctLimitNode node, Void context)
        {
            return effectivePredicateProvider.getEffectivePredicate(node.getSource());
        }

        @Override
        public Expression visitTableScan(TableScanNode node, Void context)
        {
            Map<ColumnHandle, Symbol> assignments = ImmutableBiMap.copyOf(node.getAssignments()).inverse();

            TupleDomain<ColumnHandle> predicate = node.getEnforcedConstraint();
            if (useTableProperties) {
                // Connector table properties may omit constraints already enforced by the scan.
                predicate = predicate.intersect(metadata.getTableProperties(session, node.getTable()).getPredicate());
            }

            return domainTranslator.toPredicate(getCharVarcharCoercion(session), predicate.simplify()
                    .filter((columnHandle, _) -> assignments.containsKey(columnHandle))
                    .transformKeys(assignments::get));
        }

        @Override
        public Expression visitSort(SortNode node, Void context)
        {
            return effectivePredicateProvider.getEffectivePredicate(node.getSource());
        }

        @Override
        public Expression visitWindow(WindowNode node, Void context)
        {
            return effectivePredicateProvider.getEffectivePredicate(node.getSource());
        }

        @Override
        public Expression visitPatternRecognition(PatternRecognitionNode node, Void context)
        {
            Expression sourcePredicate = effectivePredicateProvider.getEffectivePredicate(node.getSource());
            return pullExpressionThroughSymbols(sourcePredicate, node.getOutputSymbols());
        }

        @Override
        public Expression visitUnion(UnionNode node, Void context)
        {
            return deriveCommonPredicates(node, source -> node.outputSymbolMap(source).entries());
        }

        @Override
        public Expression visitUnnest(UnnestNode node, Void context)
        {
            return switch (node.getJoinType()) {
                case INNER, LEFT -> pullExpressionThroughSymbols(effectivePredicateProvider.getEffectivePredicate(node.getSource()), node.getOutputSymbols());
                case RIGHT, FULL -> TRUE;
            };
        }

        @Override
        public Expression visitJoin(JoinNode node, Void context)
        {
            Expression leftPredicate = effectivePredicateProvider.getEffectivePredicate(node.getLeft());
            Expression rightPredicate = effectivePredicateProvider.getEffectivePredicate(node.getRight());

            List<Expression> joinConjuncts = node.getCriteria().stream()
                    .map(clause -> clause.toExpression(metadata, getCharVarcharCoercion(session)))
                    .collect(toImmutableList());

            return switch (node.getType()) {
                case INNER -> pullExpressionThroughSymbols(combineConjuncts(ImmutableList.<Expression>builder()
                        .add(leftPredicate)
                        .add(rightPredicate)
                        .add(combineConjuncts(joinConjuncts))
                        .add(node.getFilter().orElse(TRUE))
                        .build()), node.getOutputSymbols());
                case LEFT -> combineConjuncts(ImmutableList.<Expression>builder()
                        .add(pullExpressionThroughSymbols(leftPredicate, node.getOutputSymbols()))
                        .addAll(pullNullableConjunctsThroughOuterJoin(extractConjuncts(rightPredicate), node.getOutputSymbols(), node.getRight().getOutputSymbols()::contains))
                        .addAll(pullNullableConjunctsThroughOuterJoin(joinConjuncts, node.getOutputSymbols(), node.getRight().getOutputSymbols()::contains))
                        .build());
                case RIGHT -> combineConjuncts(ImmutableList.<Expression>builder()
                        .add(pullExpressionThroughSymbols(rightPredicate, node.getOutputSymbols()))
                        .addAll(pullNullableConjunctsThroughOuterJoin(extractConjuncts(leftPredicate), node.getOutputSymbols(), node.getLeft().getOutputSymbols()::contains))
                        .addAll(pullNullableConjunctsThroughOuterJoin(joinConjuncts, node.getOutputSymbols(), node.getLeft().getOutputSymbols()::contains))
                        .build());
                case FULL -> combineConjuncts(ImmutableList.<Expression>builder()
                        .addAll(pullNullableConjunctsThroughOuterJoin(extractConjuncts(leftPredicate), node.getOutputSymbols(), node.getLeft().getOutputSymbols()::contains))
                        .addAll(pullNullableConjunctsThroughOuterJoin(extractConjuncts(rightPredicate), node.getOutputSymbols(), node.getRight().getOutputSymbols()::contains))
                        .addAll(pullNullableConjunctsThroughOuterJoin(joinConjuncts, node.getOutputSymbols(), node.getLeft().getOutputSymbols()::contains, node.getRight().getOutputSymbols()::contains))
                        .build());
            };
        }

        @Override
        public Expression visitValues(ValuesNode node, Void context)
        {
            if (node.getRowCount() == 0) {
                return FALSE;
            }
            if (node.getOutputSymbols().isEmpty()) {
                return TRUE;
            }

            // for each row of Values, get all expressions that will be evaluated:
            // - if the row is of type Row, evaluate fields of the row
            // - otherwise evaluate the whole expression and then analyze fields of the resulting row
            checkState(node.getRows().isPresent(), "rows is empty");

            boolean[] hasNull = new boolean[node.getOutputSymbols().size()];
            boolean[] hasNaN = new boolean[node.getOutputSymbols().size()];
            boolean[] nonDeterministic = new boolean[node.getOutputSymbols().size()];
            ImmutableList.Builder<ImmutableList.Builder<Object>> builders = ImmutableList.builder();
            for (int i = 0; i < node.getOutputSymbols().size(); i++) {
                builders.add(ImmutableList.builder());
            }
            List<ImmutableList.Builder<Object>> valuesBuilders = builders.build();
            List<Predicate<Object>> equalToItself = node.getOutputSymbols().stream()
                    .map(Symbol::type)
                    .<Predicate<Object>>map(type -> isStructural(type) && type.isComparable() ? DomainTranslator.equalToItself(plannerContext.getTypeOperators(), type) : _ -> true)
                    .collect(toImmutableList());

            for (Expression expression : node.getRows().get()) {
                if (expression instanceof Row row) {
                    for (int i = 0; i < node.getOutputSymbols().size(); i++) {
                        Expression value = row.items().get(i);
                        if (!DeterminismEvaluator.isDeterministic(value)) {
                            nonDeterministic[i] = true;
                        }
                        else {
                            Expression item = plannerContext.getExpressionOptimizer().process(value, session, symbolAllocator, ImmutableMap.of()).orElse(value);
                            if (!(item instanceof Constant constant)) {
                                return TRUE;
                            }
                            if (constant.value() == null) {
                                hasNull[i] = true;
                            }
                            else {
                                Type type = node.getOutputSymbols().get(i).type();
                                if (!type.isComparable() && !type.isOrderable()) {
                                    return TRUE;
                                }
                                if (!equalToItself.get(i).test(constant.value())) {
                                    // A structural value containing a null or NaN element is not even equal to itself,
                                    // so it cannot be represented as an exact value in a Domain. Skip predicate
                                    // extraction for it rather than producing an unsound predicate.
                                    return TRUE;
                                }
                                if (isFloatingPointNaN(type, constant.value())) {
                                    hasNaN[i] = true;
                                }
                                valuesBuilders.get(i).add(constant.value());
                            }
                        }
                    }
                }
                else {
                    if (!DeterminismEvaluator.isDeterministic(expression)) {
                        return TRUE;
                    }
                    Expression evaluated = plannerContext.getExpressionOptimizer().process(expression, session, symbolAllocator, ImmutableMap.of()).orElse(expression);
                    if (!(evaluated instanceof Constant constant)) {
                        return TRUE;
                    }
                    SqlRow sqlRow = (SqlRow) constant.value();
                    int rawIndex = sqlRow.getRawIndex();
                    for (int i = 0; i < node.getOutputSymbols().size(); i++) {
                        Type type = node.getOutputSymbols().get(i).type();
                        Block fieldBlock = sqlRow.getRawFieldBlock(i);
                        Object item = readNativeValue(type, fieldBlock, rawIndex);
                        if (item == null) {
                            hasNull[i] = true;
                        }
                        else {
                            if (!type.isComparable() && !type.isOrderable()) {
                                return TRUE;
                            }
                            if (!equalToItself.get(i).test(item)) {
                                // A structural value containing a null or NaN element is not even equal to itself,
                                // so it cannot be represented as an exact value in a Domain. Skip predicate
                                // extraction for it rather than producing an unsound predicate.
                                return TRUE;
                            }
                            if (isFloatingPointNaN(type, item)) {
                                hasNaN[i] = true;
                            }
                            valuesBuilders.get(i).add(item);
                        }
                    }
                }
            }

            // use aggregated information about columns to build domains
            ImmutableMap.Builder<Symbol, Domain> domains = ImmutableMap.builder();
            for (int i = 0; i < node.getOutputSymbols().size(); i++) {
                Symbol symbol = node.getOutputSymbols().get(i);
                Type type = symbol.type();
                if (nonDeterministic[i]) {
                    // We can't describe a predicate for this column because at least
                    // one cell is non-deterministic, so skip it.
                    continue;
                }

                List<Object> values = valuesBuilders.get(i).build();

                Domain domain;
                if (values.isEmpty()) {
                    domain = Domain.none(type);
                }
                else if (hasNaN[i]) {
                    domain = Domain.notNull(type);
                }
                else {
                    domain = Domain.multipleValues(type, values);
                }

                if (hasNull[i]) {
                    domain = domain.union(Domain.onlyNull(type));
                }

                domains.put(symbol, domain);
            }

            // simplify to avoid a large expression if there are many rows in ValuesNode
            return domainTranslator.toPredicate(getCharVarcharCoercion(session), TupleDomain.withColumnDomains(domains.buildOrThrow()).simplify());
        }

        @SafeVarargs
        private Iterable<Expression> pullNullableConjunctsThroughOuterJoin(List<Expression> conjuncts, Collection<Symbol> outputSymbols, Predicate<Symbol>... nullSymbolScopes)
        {
            // Conjuncts without any symbol dependencies cannot be applied to the effective predicate (e.g. FALSE literal)
            return conjuncts.stream()
                    .map(expression -> pullExpressionThroughSymbols(expression, outputSymbols))
                    .map(expression -> SymbolsExtractor.extractAll(expression).isEmpty() ? TRUE : expression)
                    .map(expressionOrNullSymbols(nullSymbolScopes))
                    .collect(toImmutableList());
        }

        @Override
        public Expression visitSemiJoin(SemiJoinNode node, Void context)
        {
            // Filtering source does not change the effective predicate over the output symbols
            return effectivePredicateProvider.getEffectivePredicate(node.getSource());
        }

        @Override
        public Expression visitSpatialJoin(SpatialJoinNode node, Void context)
        {
            Expression leftPredicate = effectivePredicateProvider.getEffectivePredicate(node.getLeft());
            Expression rightPredicate = effectivePredicateProvider.getEffectivePredicate(node.getRight());

            return switch (node.getType()) {
                case INNER -> combineConjuncts(ImmutableList.<Expression>builder()
                        .add(pullExpressionThroughSymbols(leftPredicate, node.getOutputSymbols()))
                        .add(pullExpressionThroughSymbols(rightPredicate, node.getOutputSymbols()))
                        .build());
                case LEFT -> combineConjuncts(ImmutableList.<Expression>builder()
                        .add(pullExpressionThroughSymbols(leftPredicate, node.getOutputSymbols()))
                        .addAll(pullNullableConjunctsThroughOuterJoin(extractConjuncts(rightPredicate), node.getOutputSymbols(), node.getRight().getOutputSymbols()::contains))
                        .build());
            };
        }

        private Expression deriveCommonPredicates(PlanNode node, Function<Integer, Collection<Entry<Symbol, Reference>>> mapping)
        {
            // Find the predicates that can be pulled up from each source
            List<Set<Expression>> sourceOutputConjuncts = new ArrayList<>();
            for (int i = 0; i < node.getSources().size(); i++) {
                Expression underlyingPredicate = effectivePredicateProvider.getEffectivePredicate(node.getSources().get(i));

                List<Expression> equalities = mapping.apply(i).stream()
                        .filter(SYMBOL_MATCHES_EXPRESSION.negate())
                        .filter(entry -> entry.getKey().type().isComparable())
                        .map(this::entryToEquality)
                        .collect(toImmutableList());

                sourceOutputConjuncts.add(ImmutableSet.copyOf(extractConjuncts(pullExpressionThroughSymbols(combineConjuncts(
                                ImmutableList.<Expression>builder()
                                        .addAll(equalities)
                                        .add(underlyingPredicate)
                                        .build()),
                        node.getOutputSymbols()))));
            }

            // Find the intersection of predicates across all sources
            // TODO: use a more precise way to determine overlapping conjuncts (e.g. commutative predicates)
            Iterator<Set<Expression>> iterator = sourceOutputConjuncts.iterator();
            Set<Expression> potentialOutputConjuncts = iterator.next();
            while (iterator.hasNext()) {
                potentialOutputConjuncts = Sets.intersection(potentialOutputConjuncts, iterator.next());
            }

            return combineConjuncts(potentialOutputConjuncts);
        }

        private Expression pullExpressionThroughSymbols(Expression expression, Collection<Symbol> symbols)
        {
            EqualityInference equalityInference = substitutions
                    ? EqualityInference.ofFacts(plannerContext, getCharVarcharCoercion(session), expression)
                    : new EqualityInference(plannerContext, getCharVarcharCoercion(session), expression);
            Stream<Expression> otherConjuncts = substitutions
                    ? EqualityInference.nonSubstitutableConjuncts(plannerContext, getCharVarcharCoercion(session), expression)
                    : EqualityInference.nonInferrableConjuncts(plannerContext, getCharVarcharCoercion(session), expression);

            ImmutableList.Builder<Expression> effectiveConjuncts = ImmutableList.builder();
            Set<Symbol> scope = ImmutableSet.copyOf(symbols);
            otherConjuncts.forEach(conjunct -> {
                if (DeterminismEvaluator.isDeterministic(conjunct)) {
                    Expression rewritten = equalityInference.rewrite(conjunct, scope);
                    if (rewritten != null) {
                        effectiveConjuncts.add(rewritten);
                    }
                }
            });

            effectiveConjuncts.addAll(equalityInference.generateScopeEqualities(scope));

            return combineConjuncts(effectiveConjuncts.build());
        }
    }
}
