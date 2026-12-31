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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.metadata.Metadata;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.type.CharVarcharCoercion;
import io.trino.util.DisjointSet;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.sql.DynamicFilters.isDynamicFilter;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.isAtTimeZone;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrExpressions.mayReturnNullOnNonNullInput;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.type.TypeUtils.equalValuesAreIndistinguishable;
import static java.util.Objects.requireNonNull;

/**
 * Makes equality based inferences to rewrite Expressions and generate equality sets in terms of specified symbol scopes
 */
public class EqualityInference
{
    private static final int MAX_CACHED_SCOPES = 4;

    private final CharVarcharCoercion charVarcharCoercion;
    private final Metadata metadata;
    // Whether classes linked only by IS NOT DISTINCT FROM generate equalities
    private final boolean generateSubstitutions;
    // Comparator used to determine Expression preference when determining canonicals
    private final Comparator<Expression> canonicalComparator;
    // Every equality class, and the class each known expression belongs to
    private final List<EqualityClass> equalityClasses;
    private final Map<Expression, EqualityClass> classByExpression;
    // Cached per-expression facts, computed once and shared by the comparator and the scope checks
    private final Map<Expression, ExpressionInfo> expressionInfo = new HashMap<>();
    // Per-scope cached scoped canonicals for the first MAX_CACHED_SCOPES immutable scopes,
    // retained for the life of this inference (keyed by identity to avoid hashing and comparing set contents)
    private Map<Set<Symbol>, Map<EqualityClass, ScopedCanonical>> scopedCanonicalCaches;

    /**
     * One set of mutually equal expressions. {@code members} holds them all, {@code primary} holds
     * only the ones the inference was given, keeping the expressions derived by substitution apart.
     * {@code references} holds all {@link Reference} members sorted in canonical preference order,
     * {@code symbolFreeCanonical} holds the best zero-symbol member if any exists, and
     * {@code nonReferenceMembers} holds non-reference members with precomputed scope/cost metadata
     * when {@code symbolFreeCanonical} is absent. {@code constrained} tells whether an {@code =}
     * links the class: its members are then equal and not null on every row. A class linked only by
     * {@code IS NOT DISTINCT FROM} can be null on a row, so it supports substitution but states no
     * equality.
     */
    private record EqualityClass(
            List<Expression> members,
            List<Expression> primary,
            Expression symbolFreeCanonical,
            List<ReferenceMember> references,
            List<ExpressionMember> nonReferenceMembers,
            boolean constrained) {}

    private record ReferenceMember(Reference reference, Symbol symbol) {}

    private record ExpressionMember(Expression expression, int symbolCount, int subExpressionCount, Set<Symbol> uniqueSymbols) {}

    private record ExpressionInfo(List<Expression> subExpressions, int symbolCount, Set<Symbol> uniqueSymbols) {}

    private static final class ScopedCanonical
    {
        private final Reference bestReference;
        private boolean nonReferenceResolved;
        private Expression bestNonReference;

        private ScopedCanonical(Reference bestReference)
        {
            this.bestReference = bestReference;
        }
    }

    public EqualityInference(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Expression... expressions)
    {
        this(plannerContext, charVarcharCoercion, Arrays.asList(expressions));
    }

    public EqualityInference(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Collection<Expression> expressions)
    {
        this(plannerContext, charVarcharCoercion, expressions, ImmutableList.of(), false);
    }

    /// An inference over predicates and the facts of the inputs they apply to. Besides their
    /// {@code =} conjuncts, it substitutes the expressions of each {@code IS NOT DISTINCT FROM} fact
    /// (see {@link #isSubstitution}) for each other. It generates equalities only for classes an
    /// {@code =} links, as a class linked only by facts holds no condition the inputs do not already
    /// enforce.
    public static EqualityInference withFacts(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Collection<Expression> predicates, Collection<Expression> facts)
    {
        return new EqualityInference(plannerContext, charVarcharCoercion, predicates, facts, false);
    }

    /// An inference over facts, as {@link #withFacts}, that also generates the equalities of classes
    /// linked only by {@code IS NOT DISTINCT FROM}, using {@code IS NOT DISTINCT FROM}.
    public static EqualityInference ofFacts(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Expression facts)
    {
        return new EqualityInference(plannerContext, charVarcharCoercion, ImmutableList.of(), ImmutableList.of(facts), true);
    }

    private EqualityInference(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Collection<Expression> predicates, Collection<Expression> facts, boolean generateSubstitutions)
    {
        requireNonNull(plannerContext, "plannerContext is null");

        this.charVarcharCoercion = requireNonNull(charVarcharCoercion, "charVarcharCoercion is null");
        this.metadata = plannerContext.getMetadata();
        this.generateSubstitutions = generateSubstitutions;

        DisjointSet<Expression> equalities = new DisjointSet<>();
        // An expression of each = conjunct; its class is constrained
        List<Expression> constrainedExpressions = new ArrayList<>();
        Stream.concat(
                        predicates.stream()
                                .flatMap(expression -> extractConjuncts(expression).stream())
                                .filter(expression -> isInferenceCandidate(plannerContext, charVarcharCoercion, expression)),
                        facts.stream()
                                .flatMap(expression -> extractConjuncts(expression).stream())
                                .filter(expression -> isInferenceCandidate(plannerContext, charVarcharCoercion, expression) || isSubstitution(expression)))
                .forEach(expression -> {
                    Comparison comparison = requireNonNull(matchComparison(expression), "expression is not a comparison");
                    Expression expression1 = comparison.left();
                    Expression expression2 = comparison.right();

                    equalities.findAndUnion(expression1, expression2);
                    if (comparison.operator() == ComparisonOperator.EQUAL) {
                        constrainedExpressions.add(expression1);
                    }
                });

        Collection<Set<Expression>> equivalentClasses = equalities.getEquivalentClasses();

        // Map every expression to the set of equivalent expressions
        Map<Expression, Set<Expression>> byExpression = new LinkedHashMap<>();
        for (Set<Expression> equivalence : equivalentClasses) {
            equivalence.forEach(expression -> byExpression.put(expression, equivalence));
        }

        // For every non-derived expression, extract the sub-expressions and see if they can be rewritten as other expressions. If so,
        // use this new information to update the known equalities.
        Set<Expression> derivedExpressions = new LinkedHashSet<>();
        for (Expression expression : byExpression.keySet()) {
            if (derivedExpressions.contains(expression)) {
                continue;
            }

            extractSubExpressions(expression)
                    .stream()
                    .filter(e -> !e.equals(expression))
                    .forEach(subExpression -> byExpression.getOrDefault(subExpression, ImmutableSet.of())
                            .stream()
                            .filter(e -> !e.equals(subExpression))
                            .forEach(equivalentSubExpression -> {
                                Expression rewritten = substitute(expression, ImmutableMap.of(subExpression, equivalentSubExpression));
                                if (!rewritten.equals(expression)) {
                                    equalities.findAndUnion(expression, rewritten);
                                    derivedExpressions.add(rewritten);
                                }
                            }));
        }

        // Current cost heuristic:
        // 1) Prefer fewer input symbols
        // 2) Prefer smaller expression trees
        // 3) Sort the expressions alphabetically - creates a stable consistent ordering (extremely useful for unit testing)
        // Note: getScopedCanonical and findBestScopedNonReference rely on this order — a zero-symbol member
        // beats any expression with symbols, and a Reference (1 symbol, size 1) beats every other expression
        // with symbols (with ties among References broken alphabetically).
        // TODO: be more precise in determining the cost of an expression
        Comparator<Expression> canonicalComparator = (left, right) -> {
            ExpressionInfo leftInfo = expressionInfo(left);
            ExpressionInfo rightInfo = expressionInfo(right);
            return compareCanonicalCost(
                    left,
                    leftInfo.symbolCount(),
                    leftInfo.subExpressions().size(),
                    right,
                    rightInfo.symbolCount(),
                    rightInfo.subExpressions().size());
        };

        Set<Expression> constrainedRoots = new HashSet<>();
        for (Expression expression : constrainedExpressions) {
            constrainedRoots.add(equalities.find(expression));
        }

        ImmutableList.Builder<EqualityClass> equalityClasses = ImmutableList.builder();
        ImmutableMap.Builder<Expression, EqualityClass> classByExpression = ImmutableMap.builder();
        for (Set<Expression> equalityGroup : equalities.getEquivalentClasses()) {
            if (equalityGroup.isEmpty()) {
                continue;
            }
            List<Expression> members = ImmutableList.copyOf(equalityGroup);
            ImmutableList.Builder<Expression> primary = ImmutableList.builder();
            List<ReferenceMember> references = new ArrayList<>();
            ImmutableList.Builder<ExpressionMember> nonReferenceMembers = ImmutableList.builder();
            ExpressionMember symbolFreeCanonical = null;

            for (Expression member : members) {
                boolean isDerived = derivedExpressions.contains(member);
                if (!isDerived) {
                    primary.add(member);
                }

                if (member instanceof Reference reference) {
                    references.add(new ReferenceMember(reference, Symbol.from(reference)));
                }
                else {
                    ExpressionMember expressionMember = createExpressionMember(member, !isDerived);
                    if (expressionMember.symbolCount() == 0) {
                        if (symbolFreeCanonical == null || compare(expressionMember, symbolFreeCanonical) < 0) {
                            symbolFreeCanonical = expressionMember;
                        }
                    }
                    else {
                        nonReferenceMembers.add(expressionMember);
                    }
                }
            }

            references.sort(Comparator.comparing(member -> member.reference().toString()));
            EqualityClass equalityClass = new EqualityClass(
                    members,
                    primary.build(),
                    symbolFreeCanonical == null ? null : symbolFreeCanonical.expression(),
                    ImmutableList.copyOf(references),
                    symbolFreeCanonical == null ? nonReferenceMembers.build() : ImmutableList.of(),
                    constrainedRoots.contains(equalities.find(members.getFirst())));
            equalityClasses.add(equalityClass);
            for (Expression member : members) {
                classByExpression.put(member, equalityClass);
            }
        }

        this.equalityClasses = equalityClasses.build();
        this.classByExpression = classByExpression.buildOrThrow();
        this.canonicalComparator = canonicalComparator;
    }

    /**
     * Returns the classes of expressions known to be equal to each other, including expressions
     * derived by substituting equal sub-expressions.
     */
    public Collection<Collection<Expression>> getEqualitySets()
    {
        return equalityClasses.stream()
                .map(equalityClass -> (Collection<Expression>) equalityClass.members())
                .collect(toImmutableList());
    }

    /**
     * Attempts to rewrite an Expression in terms of the symbols allowed by the symbol scope
     * given the known equalities. Returns null if unsuccessful.
     */
    public Expression rewrite(Expression expression, Set<Symbol> scope)
    {
        return rewrite(expression, scope::contains, true, scopedCanonicalCache(scope, false));
    }

    /**
     * Dumps the inference equalities as equality expressions that are partitioned by the symbolScope.
     * All stored equalities are returned in a compact set and will be classified into three groups as determined by the symbol scope:
     * <ol>
     * <li>equalities that fit entirely within the symbol scope</li>
     * <li>equalities that fit entirely outside of the symbol scope</li>
     * <li>equalities that straddle the symbol scope</li>
     * </ol>
     * <pre>
     * Example:
     *   Stored Equalities:
     *     a = b = c
     *     d = e = f = g
     *
     *   Symbol Scope:
     *     a, b, d, e
     *
     *   Output EqualityPartition:
     *     Scope Equalities:
     *       a = b
     *       d = e
     *     Complement Scope Equalities
     *       f = g
     *     Scope Straddling Equalities
     *       a = c
     *       d = f
     * </pre>
     */
    public EqualityPartition generateEqualitiesPartitionedBy(Set<Symbol> scope)
    {
        Predicate<Symbol> symbolScope = scope::contains;
        Predicate<Symbol> complementScope = symbol -> !scope.contains(symbol);
        Map<EqualityClass, ScopedCanonical> scopeCache = scopedCanonicalCache(scope, true);
        Map<EqualityClass, ScopedCanonical> complementCache = equalityClasses.isEmpty() ? null : new IdentityHashMap<>(equalityClasses.size());

        ImmutableSet.Builder<Expression> scopeEqualities = ImmutableSet.builder();
        ImmutableSet.Builder<Expression> scopeComplementEqualities = ImmutableSet.builder();
        ImmutableSet.Builder<Expression> scopeStraddlingEqualities = ImmutableSet.builder();

        for (EqualityClass equalityClass : equalityClasses) {
            if (!generatesEqualities(equalityClass)) {
                continue;
            }
            Set<Expression> scopeExpressions = new LinkedHashSet<>();
            Set<Expression> scopeComplementExpressions = new LinkedHashSet<>();
            Set<Expression> scopeStraddlingExpressions = new LinkedHashSet<>();

            // Try to push each non-derived expression into one side of the scope
            for (Expression candidate : equalityClass.primary()) {
                Expression scopeRewritten = rewrite(candidate, symbolScope, false, scopeCache);
                if (scopeRewritten != null) {
                    scopeExpressions.add(scopeRewritten);
                }
                Expression scopeComplementRewritten = rewrite(candidate, complementScope, false, complementCache);
                if (scopeComplementRewritten != null) {
                    scopeComplementExpressions.add(scopeComplementRewritten);
                }
                if (scopeRewritten == null && scopeComplementRewritten == null) {
                    scopeStraddlingExpressions.add(candidate);
                }
            }
            // Compile the equality expressions on each side of the scope
            Expression matchingCanonical = getCanonical(scopeExpressions);
            if (scopeExpressions.size() >= 2) {
                scopeExpressions.stream()
                        .filter(expression -> !expression.equals(matchingCanonical))
                        .map(expression -> equality(equalityClass, matchingCanonical, expression))
                        .forEach(scopeEqualities::add);
            }
            Expression complementCanonical = getCanonical(scopeComplementExpressions);
            if (scopeComplementExpressions.size() >= 2) {
                scopeComplementExpressions.stream()
                        .filter(expression -> !expression.equals(complementCanonical))
                        .map(expression -> equality(equalityClass, complementCanonical, expression))
                        .forEach(scopeComplementEqualities::add);
            }

            // Compile single equality between matching and complement scope.
            // Only consider expressions that don't have derived expression in other scope.
            // Otherwise, redundant equality would be generated.
            Expression matchingConnecting = getConnecting(scopeExpressions, complementScope, complementCache);
            Expression complementConnecting = getConnecting(scopeComplementExpressions, symbolScope, scopeCache);
            if (matchingConnecting != null && complementConnecting != null && !matchingConnecting.equals(complementConnecting)) {
                scopeStraddlingEqualities.add(equality(equalityClass, matchingConnecting, complementConnecting));
            }

            // Compile the scope straddling equality expressions.
            // scopeStraddlingExpressions couldn't be pushed to either side,
            // therefore there needs to be an equality generated with
            // one of the scopes (either matching or complement).
            List<Expression> straddlingExpressions = new ArrayList<>();
            if (matchingCanonical != null) {
                straddlingExpressions.add(matchingCanonical);
            }
            else if (complementCanonical != null) {
                straddlingExpressions.add(complementCanonical);
            }
            straddlingExpressions.addAll(scopeStraddlingExpressions);
            Expression connectingCanonical = getCanonical(straddlingExpressions);
            if (connectingCanonical != null) {
                straddlingExpressions.stream()
                        .filter(expression -> !expression.equals(connectingCanonical))
                        .map(expression -> equality(equalityClass, connectingCanonical, expression))
                        .forEach(scopeStraddlingEqualities::add);
            }
        }

        return new EqualityPartition(scopeEqualities.build().asList(), scopeComplementEqualities.build().asList(), scopeStraddlingEqualities.build().asList());
    }

    /**
     * The equalities that fit entirely within the symbol scope.
     */
    public List<Expression> generateScopeEqualities(Set<Symbol> scope)
    {
        Predicate<Symbol> symbolScope = scope::contains;
        Map<EqualityClass, ScopedCanonical> scopeCache = scopedCanonicalCache(scope, true);
        ImmutableSet.Builder<Expression> equalities = ImmutableSet.builder();
        for (EqualityClass equalityClass : equalityClasses) {
            if (!generatesEqualities(equalityClass)) {
                continue;
            }
            Set<Expression> scopeExpressions = new LinkedHashSet<>();
            for (Expression candidate : equalityClass.primary()) {
                Expression rewritten = rewrite(candidate, symbolScope, false, scopeCache);
                if (rewritten != null) {
                    scopeExpressions.add(rewritten);
                }
            }
            if (scopeExpressions.size() < 2) {
                continue;
            }
            Expression canonical = getCanonical(scopeExpressions);
            for (Expression expression : scopeExpressions) {
                if (!expression.equals(canonical)) {
                    equalities.add(equality(equalityClass, canonical, expression));
                }
            }
        }
        return equalities.build().asList();
    }

    /// An equality of two members of the class: {@code =} when the class is constrained, and
    /// {@code IS NOT DISTINCT FROM} otherwise, as the members can be null on a row.
    private Expression equality(EqualityClass equalityClass, Expression left, Expression right)
    {
        ComparisonOperator operator = equalityClass.constrained() ? ComparisonOperator.EQUAL : ComparisonOperator.IDENTICAL;
        return comparison(metadata, charVarcharCoercion, operator, left, right);
    }

    private boolean generatesEqualities(EqualityClass equalityClass)
    {
        return equalityClass.constrained() || generateSubstitutions;
    }

    /**
     * Determines whether an Expression may be successfully applied to the equality inference
     */
    public static boolean isInferenceCandidate(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Expression expression)
    {
        return matchComparison(expression) instanceof Comparison comparison
                && comparison.operator() == ComparisonOperator.EQUAL
                && isDeterministic(expression)
                && !mayReturnNullOnNonNullInput(plannerContext, charVarcharCoercion, expression)
                // We should only consider equalities that have distinct left and right components
                && !comparison.left().equals(comparison.right());
    }

    /// Whether the expression is an {@code IS NOT DISTINCT FROM} of two different non-constant
    /// expressions. Such a conjunct makes them interchangeable on every row it holds for, including
    /// rows where they are null, so one can be substituted for the other. It does not make them
    /// equal: {@code =} of the two is null on those rows.
    public static boolean isSubstitution(Expression expression)
    {
        return matchComparison(expression) instanceof Comparison.Identical(Expression left, Expression right)
                && isDeterministic(expression)
                && !left.equals(right)
                && !(left instanceof Constant)
                && !(right instanceof Constant);
    }

    /**
     * Provides a convenience Stream of Expression conjuncts which have not been added to the inference
     */
    public static Stream<Expression> nonInferrableConjuncts(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Expression expression)
    {
        return extractConjuncts(expression).stream()
                .filter(e -> !isInferenceCandidate(plannerContext, charVarcharCoercion, e));
    }

    /// The facts that an inference {@linkplain #withFacts with facts} does not use.
    public static Stream<Expression> nonSubstitutableConjuncts(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Expression expression)
    {
        return extractConjuncts(expression).stream()
                .filter(e -> !isInferenceCandidate(plannerContext, charVarcharCoercion, e) && !isSubstitution(e));
    }

    private Expression rewrite(Expression expression, Predicate<Symbol> symbolScope, boolean allowFullReplacement, Map<EqualityClass, ScopedCanonical> cache)
    {
        Map<Expression, Expression> expressionRemap = null;
        for (Expression subExpression : extractSubExpressions(expression)) {
            if (!allowFullReplacement && subExpression.equals(expression)) {
                continue;
            }
            Expression canonical = getScopedCanonical(subExpression, symbolScope, cache);
            if (canonical != null) {
                if (expressionRemap == null) {
                    expressionRemap = new HashMap<>();
                }
                expressionRemap.putIfAbsent(subExpression, canonical);
            }
        }

        // Perform a naive single-pass traversal to try to rewrite non-compliant portions of the tree. Prefers to replace
        // larger subtrees over smaller subtrees
        // TODO: this rewrite can probably be made more sophisticated
        // no substitution leaves the expression as it is
        Expression rewritten = expressionRemap == null ? expression : substitute(expression, expressionRemap);
        if (!isScoped(expressionInfo(rewritten).uniqueSymbols(), symbolScope)) {
            // If the rewritten is still not compliant with the symbol scope, just give up
            return null;
        }
        return rewritten;
    }

    /**
     * Replaces sub-expressions with the equal expressions in {@code mappings}. Equal values of some
     * types can still be told apart, as {@code 0.0} and {@code -0.0} by {@code 1 / x}, so a
     * sub-expression of such a type is replaced only where its parent gives the same result for
     * equal values.
     */
    private static Expression substitute(Expression expression, Map<Expression, Expression> mappings)
    {
        return ExpressionTreeRewriter.rewriteWith(new ExpressionRewriter<>()
        {
            @Override
            protected Expression rewriteExpression(Expression node, Boolean compared, ExpressionTreeRewriter<Boolean> treeRewriter)
            {
                Expression replacement = mappings.get(node);
                if (replacement != null && (compared || equalValuesAreIndistinguishable(node.type()))) {
                    return replacement;
                }
                return treeRewriter.defaultRewrite(node, operandsCompared(node, compared));
            }
        }, expression, false);
    }

    /**
     * Returns the symbols the expression reads in a way that can tell equal values apart, as
     * {@code 1 / x} tells {@code 0.0} and {@code -0.0} apart. Symbols read only by a comparison or
     * another expression that depends only on the compared value, such as {@code IN} or
     * {@code IS NULL}, are not included.
     */
    public static Set<Symbol> extractDistinguishingSymbols(Expression expression)
    {
        ImmutableSet.Builder<Symbol> symbols = ImmutableSet.builder();
        addDistinguishingSymbols(expression, false, symbols);
        return symbols.build();
    }

    private static void addDistinguishingSymbols(Expression expression, boolean compared, ImmutableSet.Builder<Symbol> symbols)
    {
        if (expression instanceof Reference reference) {
            if (!compared && !equalValuesAreIndistinguishable(reference.type())) {
                symbols.add(Symbol.from(reference));
            }
            return;
        }
        boolean operandsCompared = operandsCompared(expression, compared);
        for (Expression child : expression.children()) {
            addDistinguishingSymbols(child, operandsCompared, symbols);
        }
    }

    /**
     * Whether the operands of the expression are only compared, given whether the expression itself is.
     */
    private static boolean operandsCompared(Expression expression, boolean compared)
    {
        // a coalesce returns one of its operands, so they are compared when it is
        return dependsOnlyOnComparedValue(expression) || (compared && expression instanceof Coalesce);
    }

    /**
     * Whether the expression gives the same result for operands that compare equal.
     */
    private static boolean dependsOnlyOnComparedValue(Expression expression)
    {
        return switch (expression) {
            case In _, IsNull _ -> true;
            case Call call -> matchComparison(call) != null ||
                    // a dynamic filter compares the value with the values of the other side
                    isDynamicFilter(call) ||
                    // at_timezone and to_unixtime depend only on the instant of a timestamp with time zone
                    isAtTimeZone(call) ||
                    (call.function().name().equals(builtinFunctionName("to_unixtime")) && call.arguments().size() == 1 && call.arguments().getFirst().type() instanceof TimestampWithTimeZoneType);
            default -> false;
        };
    }

    /**
     * Returns the most preferrable expression to be used as the canonical expression
     */
    private Expression getCanonical(Collection<Expression> expressions)
    {
        Expression canonical = null;
        for (Expression expression : expressions) {
            if (canonical == null || canonicalComparator.compare(expression, canonical) < 0) {
                canonical = expression;
            }
        }
        return canonical;
    }

    /**
     * The canonical expression of one side of a scope that can connect to the other side, which is
     * one that is either constant or cannot itself be rewritten into {@code otherScope}.
     */
    private Expression getConnecting(Collection<Expression> expressions, Predicate<Symbol> otherScope, Map<EqualityClass, ScopedCanonical> otherScopeCache)
    {
        Expression connecting = null;
        for (Expression expression : expressions) {
            if (connecting != null && canonicalComparator.compare(expression, connecting) >= 0) {
                continue;
            }
            if (expressionInfo(expression).symbolCount() == 0 || rewrite(expression, otherScope, false, otherScopeCache) == null) {
                connecting = expression;
            }
        }
        return connecting;
    }

    /**
     * Returns a canonical expression that is fully contained by the symbolScope and that is equivalent
     * to the specified expression. Returns null if unable to find a canonical. For a {@link Reference}
     * input, returns null unless at least one {@link Reference} in its equality class is in scope,
     * even when a symbol-free canonical is available.
     */
    @VisibleForTesting
    Expression getScopedCanonical(Expression expression, Predicate<Symbol> symbolScope)
    {
        return getScopedCanonical(expression, symbolScope, null);
    }

    private Expression getScopedCanonical(Expression expression, Predicate<Symbol> symbolScope, Map<EqualityClass, ScopedCanonical> cache)
    {
        EqualityClass equalityClass = classByExpression.get(expression);
        if (equalityClass == null) {
            return null;
        }

        if (expression instanceof Reference) {
            Reference bestReference = cache == null
                    ? findBestScopedReference(equalityClass, symbolScope)
                    : cachedScopedCanonical(cache, equalityClass, symbolScope).bestReference;
            if (bestReference == null) {
                return null;
            }
            if (equalityClass.symbolFreeCanonical() != null) {
                return equalityClass.symbolFreeCanonical();
            }
            return bestReference;
        }

        if (equalityClass.symbolFreeCanonical() != null) {
            return equalityClass.symbolFreeCanonical();
        }
        if (cache == null) {
            Reference bestReference = findBestScopedReference(equalityClass, symbolScope);
            if (bestReference != null) {
                return bestReference;
            }
            return findBestScopedNonReference(equalityClass, symbolScope);
        }
        ScopedCanonical cached = cachedScopedCanonical(cache, equalityClass, symbolScope);
        if (cached.bestReference != null) {
            return cached.bestReference;
        }
        if (!cached.nonReferenceResolved) {
            cached.bestNonReference = findBestScopedNonReference(equalityClass, symbolScope);
            cached.nonReferenceResolved = true;
        }
        return cached.bestNonReference;
    }

    private static ScopedCanonical cachedScopedCanonical(Map<EqualityClass, ScopedCanonical> cache, EqualityClass equalityClass, Predicate<Symbol> symbolScope)
    {
        ScopedCanonical cached = cache.get(equalityClass);
        if (cached == null) {
            cached = new ScopedCanonical(findBestScopedReference(equalityClass, symbolScope));
            cache.put(equalityClass, cached);
        }
        return cached;
    }

    private Map<EqualityClass, ScopedCanonical> scopedCanonicalCache(Set<Symbol> scope, boolean createTransientCache)
    {
        if (equalityClasses.isEmpty()) {
            return null;
        }
        if (scope instanceof ImmutableSet<Symbol>) {
            if (scopedCanonicalCaches == null) {
                scopedCanonicalCaches = new IdentityHashMap<>(MAX_CACHED_SCOPES);
            }
            Map<EqualityClass, ScopedCanonical> cache = scopedCanonicalCaches.get(scope);
            if (cache != null) {
                return cache;
            }
            if (scopedCanonicalCaches.size() < MAX_CACHED_SCOPES) {
                cache = new IdentityHashMap<>(equalityClasses.size());
                scopedCanonicalCaches.put(scope, cache);
                return cache;
            }
        }
        return createTransientCache ? new IdentityHashMap<>(equalityClasses.size()) : null;
    }

    private static Reference findBestScopedReference(EqualityClass equalityClass, Predicate<Symbol> symbolScope)
    {
        for (ReferenceMember member : equalityClass.references()) {
            if (symbolScope.test(member.symbol())) {
                return member.reference();
            }
        }
        return null;
    }

    private static Expression findBestScopedNonReference(EqualityClass equalityClass, Predicate<Symbol> symbolScope)
    {
        ExpressionMember best = null;
        for (ExpressionMember member : equalityClass.nonReferenceMembers()) {
            if (best != null && compareSymbolAndSize(member.symbolCount(), member.subExpressionCount(), best.symbolCount(), best.subExpressionCount()) > 0) {
                continue;
            }
            if (!isScoped(member.uniqueSymbols(), symbolScope)) {
                continue;
            }
            if (best == null || compare(member, best) < 0) {
                best = member;
            }
        }
        return best == null ? null : best.expression();
    }

    private ExpressionMember createExpressionMember(Expression expression, boolean cacheInfo)
    {
        if (cacheInfo) {
            ExpressionInfo info = expressionInfo(expression);
            return new ExpressionMember(expression, info.symbolCount(), info.subExpressions().size(), info.uniqueSymbols());
        }
        // Derived members are not traversed by equality generation, so bypass the expressionInfo
        // cache to avoid retaining a preorder sub-expression list for every derived expression.
        List<Symbol> symbols = SymbolsExtractor.extractAll(expression);
        return new ExpressionMember(expression, symbols.size(), countSubExpressions(expression), ImmutableSet.copyOf(symbols));
    }

    // Counts expression nodes without allocating a preorder list as IrUtils.preOrder would.
    private static int countSubExpressions(Expression expression)
    {
        int count = 1;
        for (Expression child : expression.children()) {
            count += countSubExpressions(child);
        }
        return count;
    }

    private static int compare(ExpressionMember left, ExpressionMember right)
    {
        return compareCanonicalCost(
                left.expression(),
                left.symbolCount(),
                left.subExpressionCount(),
                right.expression(),
                right.symbolCount(),
                right.subExpressionCount());
    }

    private static int compareCanonicalCost(
            Expression left,
            int leftSymbolCount,
            int leftSubExpressionCount,
            Expression right,
            int rightSymbolCount,
            int rightSubExpressionCount)
    {
        int bySymbolAndSize = compareSymbolAndSize(leftSymbolCount, leftSubExpressionCount, rightSymbolCount, rightSubExpressionCount);
        if (bySymbolAndSize != 0) {
            return bySymbolAndSize;
        }
        return left.toString().compareTo(right.toString());
    }

    private static int compareSymbolAndSize(int leftSymbolCount, int leftSubExpressionCount, int rightSymbolCount, int rightSubExpressionCount)
    {
        int bySymbols = Integer.compare(leftSymbolCount, rightSymbolCount);
        if (bySymbols != 0) {
            return bySymbols;
        }
        return Integer.compare(leftSubExpressionCount, rightSubExpressionCount);
    }

    private static boolean isScoped(Set<Symbol> uniqueSymbols, Predicate<Symbol> symbolScope)
    {
        for (Symbol symbol : uniqueSymbols) {
            if (!symbolScope.test(symbol)) {
                return false;
            }
        }
        return true;
    }

    private List<Expression> extractSubExpressions(Expression expression)
    {
        return expressionInfo(expression).subExpressions();
    }

    private ExpressionInfo expressionInfo(Expression expression)
    {
        return expressionInfo.computeIfAbsent(expression, e -> {
            List<Expression> subExpressions = IrUtils.preOrder(e).collect(toImmutableList());
            List<Symbol> symbols = SymbolsExtractor.extractAll(e);
            return new ExpressionInfo(subExpressions, symbols.size(), ImmutableSet.copyOf(symbols));
        });
    }

    public record EqualityPartition(List<Expression> scopeEqualities, List<Expression> scopeComplementEqualities, List<Expression> scopeStraddlingEqualities)
    {
        public EqualityPartition
        {
            scopeEqualities = ImmutableList.copyOf(requireNonNull(scopeEqualities, "scopeEqualities is null"));
            scopeComplementEqualities = ImmutableList.copyOf(requireNonNull(scopeComplementEqualities, "scopeComplementEqualities is null"));
            scopeStraddlingEqualities = ImmutableList.copyOf(requireNonNull(scopeStraddlingEqualities, "scopeStraddlingEqualities is null"));
        }
    }
}
