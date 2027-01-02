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
package io.trino.sql.ir.optimizer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Array;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.ir.optimizer.rule.DistributeComparisonOverCase;
import io.trino.sql.ir.optimizer.rule.DistributeComparisonOverMatch;
import io.trino.sql.ir.optimizer.rule.EvaluateArray;
import io.trino.sql.ir.optimizer.rule.EvaluateBind;
import io.trino.sql.ir.optimizer.rule.EvaluateCall;
import io.trino.sql.ir.optimizer.rule.EvaluateCallWithNullInput;
import io.trino.sql.ir.optimizer.rule.EvaluateCase;
import io.trino.sql.ir.optimizer.rule.EvaluateCast;
import io.trino.sql.ir.optimizer.rule.EvaluateComparison;
import io.trino.sql.ir.optimizer.rule.EvaluateFieldReference;
import io.trino.sql.ir.optimizer.rule.EvaluateIn;
import io.trino.sql.ir.optimizer.rule.EvaluateIsNull;
import io.trino.sql.ir.optimizer.rule.EvaluateLogical;
import io.trino.sql.ir.optimizer.rule.EvaluateMatch;
import io.trino.sql.ir.optimizer.rule.EvaluateReference;
import io.trino.sql.ir.optimizer.rule.EvaluateRow;
import io.trino.sql.ir.optimizer.rule.ExtractCommonConjunctFromCase;
import io.trino.sql.ir.optimizer.rule.FlattenCase;
import io.trino.sql.ir.optimizer.rule.FlattenCoalesce;
import io.trino.sql.ir.optimizer.rule.FlattenConcat;
import io.trino.sql.ir.optimizer.rule.FlattenLogical;
import io.trino.sql.ir.optimizer.rule.FlattenMatch;
import io.trino.sql.ir.optimizer.rule.InlineTrivialLet;
import io.trino.sql.ir.optimizer.rule.PropagateConstantEqualityInConjuncts;
import io.trino.sql.ir.optimizer.rule.RemoveRedundantArithmetic;
import io.trino.sql.ir.optimizer.rule.RemoveRedundantCaseClauses;
import io.trino.sql.ir.optimizer.rule.RemoveRedundantCoalesceArguments;
import io.trino.sql.ir.optimizer.rule.RemoveRedundantDateAdd;
import io.trino.sql.ir.optimizer.rule.RemoveRedundantInItems;
import io.trino.sql.ir.optimizer.rule.RemoveRedundantLogicalTerms;
import io.trino.sql.ir.optimizer.rule.RemoveRedundantMatchClauses;
import io.trino.sql.ir.optimizer.rule.RemoveRedundantTry;
import io.trino.sql.ir.optimizer.rule.SimplifyCharLength;
import io.trino.sql.ir.optimizer.rule.SimplifyComplementaryLogicalTerms;
import io.trino.sql.ir.optimizer.rule.SimplifyConstantArrayContains;
import io.trino.sql.ir.optimizer.rule.SimplifyContinuousInValues;
import io.trino.sql.ir.optimizer.rule.SimplifyRedundantCase;
import io.trino.sql.ir.optimizer.rule.SimplifyRedundantCast;
import io.trino.sql.ir.optimizer.rule.SimplifyRedundantTryCast;
import io.trino.sql.ir.optimizer.rule.SimplifyStackedArithmeticNegation;
import io.trino.sql.ir.optimizer.rule.SimplifyStackedNot;
import io.trino.sql.ir.optimizer.rule.SpecializeCastWithJsonParse;
import io.trino.sql.ir.optimizer.rule.SpecializeTransformWithJsonParse;
import io.trino.sql.ir.optimizer.rule.UnwrapMatchingCastsInComparison;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;

public class IrExpressionOptimizer
{
    private static final IrOptimizerRule[] EMPTY_RULES = new IrOptimizerRule[0];
    private static final Set<Class<? extends Expression>> SUPPORTED_RULE_TYPES = ImmutableSet.of(
            Array.class,
            Bind.class,
            Call.class,
            Case.class,
            Cast.class,
            Coalesce.class,
            FieldReference.class,
            In.class,
            IsNull.class,
            Let.class,
            Logical.class,
            Match.class,
            Reference.class,
            Row.class);

    private final IrOptimizerRule[] arrayRules;
    private final IrOptimizerRule[] bindRules;
    private final IrOptimizerRule[] callRules;
    private final IrOptimizerRule[] caseRules;
    private final IrOptimizerRule[] castRules;
    private final IrOptimizerRule[] coalesceRules;
    private final IrOptimizerRule[] fieldReferenceRules;
    private final IrOptimizerRule[] inRules;
    private final IrOptimizerRule[] isNullRules;
    private final IrOptimizerRule[] letRules;
    private final IrOptimizerRule[] logicalRules;
    private final IrOptimizerRule[] matchRules;
    private final IrOptimizerRule[] referenceRules;
    private final IrOptimizerRule[] rowRules;

    @Nullable
    private final FlattenLogical flattenLogical;
    @Nullable
    private final FlattenCase flattenCase;
    @Nullable
    private final FlattenCoalesce flattenCoalesce;
    @Nullable
    private final FlattenMatch flattenMatch;

    private IrExpressionOptimizer(List<IrOptimizerRule> rules)
    {
        Map<Class<? extends Expression>, List<IrOptimizerRule>> rulesByType = new HashMap<>();
        FlattenLogical flattenLogical = null;
        FlattenCase flattenCase = null;
        FlattenCoalesce flattenCoalesce = null;
        FlattenMatch flattenMatch = null;

        for (IrOptimizerRule rule : rules) {
            Set<Class<? extends Expression>> types = rule.expressionTypes();
            checkArgument(!types.isEmpty(), "Rule %s must declare at least one expression type", rule.getClass().getSimpleName());
            for (Class<? extends Expression> type : types) {
                checkArgument(SUPPORTED_RULE_TYPES.contains(type), "Rule %s declared unsupported expression type %s", rule.getClass().getSimpleName(), type.getSimpleName());
                rulesByType.computeIfAbsent(type, _ -> new ArrayList<>()).add(rule);
            }
            switch (rule) {
                case FlattenLogical flatten -> flattenLogical = flatten;
                case FlattenCase flatten -> flattenCase = flatten;
                case FlattenCoalesce flatten -> flattenCoalesce = flatten;
                case FlattenMatch flatten -> flattenMatch = flatten;
                default -> {}
            }
        }

        this.arrayRules = toRuleArray(rulesByType, Array.class);
        this.bindRules = toRuleArray(rulesByType, Bind.class);
        this.callRules = toRuleArray(rulesByType, Call.class);
        this.caseRules = toRuleArray(rulesByType, Case.class);
        this.castRules = toRuleArray(rulesByType, Cast.class);
        this.coalesceRules = toRuleArray(rulesByType, Coalesce.class);
        this.fieldReferenceRules = toRuleArray(rulesByType, FieldReference.class);
        this.inRules = toRuleArray(rulesByType, In.class);
        this.isNullRules = toRuleArray(rulesByType, IsNull.class);
        this.letRules = toRuleArray(rulesByType, Let.class);
        this.logicalRules = toRuleArray(rulesByType, Logical.class);
        this.matchRules = toRuleArray(rulesByType, Match.class);
        this.referenceRules = toRuleArray(rulesByType, Reference.class);
        this.rowRules = toRuleArray(rulesByType, Row.class);
        this.flattenLogical = flattenLogical;
        this.flattenCase = flattenCase;
        this.flattenCoalesce = flattenCoalesce;
        this.flattenMatch = flattenMatch;
    }

    private static IrOptimizerRule[] toRuleArray(Map<Class<? extends Expression>, List<IrOptimizerRule>> rulesByType, Class<? extends Expression> type)
    {
        List<IrOptimizerRule> rules = rulesByType.get(type);
        return rules == null ? EMPTY_RULES : rules.toArray(EMPTY_RULES);
    }

    /**
     * Get a full expression optimizer. Performs partial evaluation and other semantic rewrites
     */
    public static IrExpressionOptimizer newOptimizer(PlannerContext context)
    {
        return new IrExpressionOptimizer(ImmutableList.of(
                new EvaluateReference(),
                new EvaluateArray(),
                new EvaluateRow(),
                new EvaluateBind(),
                new EvaluateFieldReference(),
                new InlineTrivialLet(),
                new SimplifyComplementaryLogicalTerms(context),
                new EvaluateIsNull(context),
                new EvaluateComparison(context),
                new EvaluateCast(context),
                new EvaluateMatch(context),
                new EvaluateCase(),
                new EvaluateCall(context),
                new EvaluateIn(context),
                new EvaluateCallWithNullInput(),
                new RemoveRedundantMatchClauses(context),
                new RemoveRedundantCaseClauses(),
                new RemoveRedundantTry(context),
                new SimplifyConstantArrayContains(),
                new RemoveRedundantInItems(context),
                new RemoveRedundantDateAdd(),
                new RemoveRedundantArithmetic(),
                new SimplifyContinuousInValues(context),
                new SimplifyRedundantCast(),
                new UnwrapMatchingCastsInComparison(context),
                new SimplifyRedundantTryCast(context),
                new SimplifyCharLength(context),
                new SimplifyStackedNot(),
                new SimplifyStackedArithmeticNegation(),
                new FlattenCase(),
                new FlattenMatch(),
                new FlattenCoalesce(),
                new FlattenConcat(context),
                new RemoveRedundantCoalesceArguments(context),
                new EvaluateLogical(),
                new FlattenLogical(),
                new RemoveRedundantLogicalTerms(),
                new PropagateConstantEqualityInConjuncts(context),
                new DistributeComparisonOverMatch(context),
                new DistributeComparisonOverCase(context),
                new SimplifyRedundantCase(context),
                new ExtractCommonConjunctFromCase(context),
                new SpecializeCastWithJsonParse(context),
                new SpecializeTransformWithJsonParse(context)));
    }

    /**
     * Get an optimizer that performs partial evaluation only: it reduces an expression from known
     * constant inputs (literal operands or {@link #process} bindings). It excludes the identity- and
     * type-driven rewrites of {@link #newOptimizer}, whose result is independent of the bindings.
     */
    public static IrExpressionOptimizer newPartialEvaluator(PlannerContext context)
    {
        return new IrExpressionOptimizer(ImmutableList.of(
                new EvaluateReference(),
                new EvaluateArray(),
                new EvaluateRow(),
                new EvaluateBind(),
                new EvaluateFieldReference(),
                new InlineTrivialLet(),
                new EvaluateIsNull(context),
                new EvaluateComparison(context),
                new EvaluateCast(context),
                new EvaluateMatch(context),
                new EvaluateCase(),
                new EvaluateCall(context),
                new EvaluateIn(context),
                new EvaluateLogical()));
    }

    public Optional<Expression> process(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (isFixedPointLeaf(expression, bindings)) {
            return Optional.empty();
        }

        // Fast path for flat 1-level expressions whose children are already fixed-point leaves
        // (e.g., a = 1, a IS NULL, CAST(a AS bigint)), avoiding Optimization state allocation.
        if (hasOnlyFixedPointLeafChildren(expression, bindings)) {
            Optional<Expression> optimized = applyRules(expression, session, symbolAllocator, bindings);
            if (optimized.isEmpty()) {
                return Optional.empty();
            }
            Expression result = optimized.get();
            if (isFixedPointLeaf(result, bindings)) {
                return Optional.of(result);
            }
            return Optional.of(new Optimization(session, symbolAllocator, bindings).process(result, false).orElse(result));
        }

        return new Optimization(session, symbolAllocator, bindings).process(expression, false);
    }

    // Pre-flatten Logical, Case, Coalesce, and Match before recursing into children so deep chains
    // flatten in one pass instead of re-optimizing growing lists at every level. FlattenConcat stays
    // bottom-up to preserve its 127-argument chunking. These rules also remain in the per-type rule
    // lists so nested forms exposed by other rules still flatten.
    private Optional<Expression> preFlatten(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        return switch (expression) {
            case Logical _ when flattenLogical != null -> flattenLogical.apply(expression, session, symbolAllocator, bindings);
            case Case _ when flattenCase != null -> flattenCase.apply(expression, session, symbolAllocator, bindings);
            case Coalesce _ when flattenCoalesce != null -> flattenCoalesce.apply(expression, session, symbolAllocator, bindings);
            case Match _ when flattenMatch != null -> flattenMatch.apply(expression, session, symbolAllocator, bindings);
            default -> Optional.empty();
        };
    }

    private Optional<Expression> applyRules(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        IrOptimizerRule[] subtypeRules = rulesFor(expression);
        if (subtypeRules.length == 0) {
            return Optional.empty();
        }

        Class<? extends Expression> originalClass = expression.getClass();
        boolean changed = false;
        for (IrOptimizerRule rule : subtypeRules) {
            Optional<Expression> optimized = rule.apply(expression, session, symbolAllocator, bindings);
            if (optimized.isPresent()) {
                Expression result = optimized.get();
                checkState(
                        expression.type().equals(result.type()),
                        "Rule %s changed expression type from %s to %s",
                        rule.getClass().getSimpleName(),
                        expression.type(),
                        result.type());
                expression = result;
                changed = true;
                if (expression.getClass() != originalClass) {
                    // The remaining rules in subtypeRules only apply to originalClass; the outer loop will dispatch for the new type.
                    break;
                }
            }
        }

        return changed ? Optional.of(expression) : Optional.empty();
    }

    private IrOptimizerRule[] rulesFor(Expression expression)
    {
        return switch (expression) {
            case Array _ -> arrayRules;
            case Bind _ -> bindRules;
            case Call _ -> callRules;
            case Case _ -> caseRules;
            case Cast _ -> castRules;
            case Coalesce _ -> coalesceRules;
            case Constant _, Lambda _ -> EMPTY_RULES;
            case FieldReference _ -> fieldReferenceRules;
            case In _ -> inRules;
            case IsNull _ -> isNullRules;
            case Let _ -> letRules;
            case Logical _ -> logicalRules;
            case Match _ -> matchRules;
            case Reference _ -> referenceRules;
            case Row _ -> rowRules;
        };
    }

    // Constants and unbound references have no children and no applicable rules when bindings are empty.
    private static boolean isFixedPointLeaf(Expression expression, Map<Symbol, Expression> bindings)
    {
        return expression instanceof Constant || (expression instanceof Reference && bindings.isEmpty());
    }

    private static boolean hasOnlyFixedPointLeafChildren(Expression expression, Map<Symbol, Expression> bindings)
    {
        return switch (expression) {
            case Reference _, Constant _ -> true;
            case Cast cast -> isFixedPointLeaf(cast.expression(), bindings);
            case IsNull isNull -> isFixedPointLeaf(isNull.value(), bindings);
            case FieldReference reference -> isFixedPointLeaf(reference.base(), bindings);
            case Call call -> allFixedPointLeaves(call.arguments(), bindings);
            case Logical logical -> allFixedPointLeaves(logical.terms(), bindings);
            case Coalesce coalesce -> allFixedPointLeaves(coalesce.operands(), bindings);
            case Array array -> allFixedPointLeaves(array.elements(), bindings);
            case Row row -> allFixedPointLeaves(row.items(), bindings);
            case In in -> isFixedPointLeaf(in.value(), bindings) && allFixedPointLeaves(in.valueList(), bindings);
            case Lambda lambda -> isFixedPointLeaf(lambda.body(), bindings);
            case Bind _, Let _, Match _, Case _ -> false;
        };
    }

    private static boolean allFixedPointLeaves(List<Expression> expressions, Map<Symbol, Expression> bindings)
    {
        for (int i = 0; i < expressions.size(); i++) {
            if (!isFixedPointLeaf(expressions.get(i), bindings)) {
                return false;
            }
        }
        return true;
    }

    private static <T> Optional<List<T>> mapIfChanged(List<T> items, Function<T, Optional<T>> mapper)
    {
        ImmutableList.Builder<T> result = null;
        for (int i = 0; i < items.size(); i++) {
            T item = items.get(i);
            Optional<T> mapped = mapper.apply(item);
            if (mapped.isPresent()) {
                if (result == null) {
                    result = ImmutableList.builderWithExpectedSize(items.size());
                    for (int j = 0; j < i; j++) {
                        result.add(items.get(j));
                    }
                }
                result.add(mapped.get());
            }
            else if (result != null) {
                result.add(item);
            }
        }

        return result != null ? Optional.of(result.build()) : Optional.empty();
    }

    private final class Optimization
    {
        private final Session session;
        private final SymbolAllocator symbolAllocator;
        private final Map<Symbol, Expression> bindings;
        @Nullable
        private Set<Expression> optimizedNodes;

        private Optimization(Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
        {
            this.session = session;
            this.symbolAllocator = symbolAllocator;
            this.bindings = bindings;
        }

        private Optional<Expression> processChild(Expression expression)
        {
            return process(expression, true);
        }

        private Optional<Expression> process(Expression expression, boolean recordResult)
        {
            if (isFixedPointLeaf(expression, bindings)) {
                return Optional.empty();
            }

            if (optimizedNodes != null && optimizedNodes.contains(expression)) {
                return Optional.empty();
            }

            if (hasOnlyFixedPointLeafChildren(expression, bindings)) {
                Optional<Expression> optimized = applyRules(expression, session, symbolAllocator, bindings);
                if (optimized.isEmpty()) {
                    return Optional.empty();
                }
                Expression result = optimized.get();
                if (isFixedPointLeaf(result, bindings) || (optimizedNodes != null && optimizedNodes.contains(result))) {
                    return Optional.of(result);
                }
                return Optional.of(process(result, recordResult).orElse(result));
            }

            boolean changed = false;

            while (true) {
                Optional<Expression> flattened = preFlatten(expression, session, symbolAllocator, bindings);
                if (flattened.isPresent()) {
                    expression = flattened.get();
                    changed = true;
                }

                Optional<Expression> optimized = processChildren(expression);
                if (optimized.isPresent()) {
                    expression = optimized.get();
                    changed = true;
                }

                optimized = applyRules(expression, session, symbolAllocator, bindings);
                if (optimized.isEmpty()) {
                    // Children are already at a fixed point and no rule matched expression,
                    // so another iteration cannot make further progress.
                    break;
                }

                expression = optimized.get();
                changed = true;

                if (isFixedPointLeaf(expression, bindings) || (optimizedNodes != null && optimizedNodes.contains(expression))) {
                    break;
                }
            }

            if (recordResult && !isFixedPointLeaf(expression, bindings)) {
                if (optimizedNodes == null) {
                    optimizedNodes = Sets.newIdentityHashSet();
                }
                optimizedNodes.add(expression);
            }

            return changed ? Optional.of(expression) : Optional.empty();
        }

        private Optional<Expression> processChildren(Expression expression)
        {
            return switch (expression) {
                case Reference _, Constant _ -> Optional.empty();
                case Cast cast -> processChild(cast.expression()).map(value -> new Cast(value, cast.type(), cast.kind()));
                case IsNull isNull -> processChild(isNull.value()).map(IsNull::new);
                case Logical logical -> mapIfChanged(logical.terms(), this::processChild).map(arguments -> new Logical(logical.operator(), arguments));
                case Call call -> mapIfChanged(call.arguments(), this::processChild).map(arguments -> new Call(call.function(), arguments));
                case Array array -> mapIfChanged(array.elements(), this::processChild).map(elements -> new Array(array.elementType(), elements));
                case Row row -> mapIfChanged(row.items(), this::processChild).map(fields -> new Row(fields, row.type()));
                case Coalesce coalesce -> mapIfChanged(coalesce.operands(), this::processChild).map(Coalesce::new);
                case FieldReference reference -> processChild(reference.base()).map(base -> new FieldReference(base, reference.field()));
                case In in -> {
                    Optional<Expression> value = processChild(in.value());
                    Optional<List<Expression>> list = mapIfChanged(in.valueList(), this::processChild);
                    yield value.isPresent() || list.isPresent() ?
                            Optional.of(new In(value.orElse(in.value()), list.orElse(in.valueList()))) :
                            Optional.empty();
                }
                case Lambda lambda -> processChild(lambda.body()).map(body -> new Lambda(lambda.arguments(), body));
                case Bind bind -> {
                    Optional<List<Expression>> values = mapIfChanged(bind.values(), this::processChild);
                    Optional<Expression> lambda = processChild(bind.function());
                    yield values.isPresent() || lambda.isPresent() ?
                            Optional.of(new Bind(values.orElse(bind.values()), (Lambda) lambda.orElse(bind.function()))) :
                            Optional.empty();
                }
                case Let let -> {
                    Optional<Expression> value = processChild(let.value());
                    Optional<Expression> body = processChild(let.body());
                    yield value.isPresent() || body.isPresent() ?
                            Optional.of(new Let(let.name(), value.orElse(let.value()), body.orElse(let.body()))) :
                            Optional.empty();
                }
                case Match e -> {
                    Optional<Expression> operand = processChild(e.operand());
                    Optional<Expression> defaultValue = processChild(e.defaultValue());
                    Optional<List<MatchClause>> clauses = mapIfChanged(e.clauses(), this::processMatchClause);
                    yield operand.isPresent() || clauses.isPresent() || defaultValue.isPresent() ?
                            Optional.of(new Match(
                                    operand.orElse(e.operand()),
                                    clauses.orElse(e.clauses()),
                                    defaultValue.orElse(e.defaultValue()))) :
                            Optional.empty();
                }
                case Case e -> {
                    Optional<Expression> defaultValue = processChild(e.defaultValue());
                    Optional<List<WhenClause>> clauses = mapIfChanged(e.whenClauses(), this::processWhenClause);
                    yield clauses.isPresent() || defaultValue.isPresent() ?
                            Optional.of(new Case(
                                    clauses.orElse(e.whenClauses()),
                                    defaultValue.orElse(e.defaultValue()))) :
                            Optional.empty();
                }
            };
        }

        private Optional<WhenClause> processWhenClause(WhenClause clause)
        {
            Optional<Expression> operand = processChild(clause.operand());
            Optional<Expression> result = processChild(clause.result());
            return operand.isPresent() || result.isPresent() ?
                    Optional.of(new WhenClause(operand.orElse(clause.operand()), result.orElse(clause.result()))) :
                    Optional.empty();
        }

        private Optional<MatchClause> processMatchClause(MatchClause clause)
        {
            Optional<Expression> predicate = processChild(clause.predicate());
            Optional<Expression> result = processChild(clause.result());
            return predicate.isPresent() || result.isPresent() ?
                    Optional.of(new MatchClause(predicate.orElse(clause.predicate()), result.orElse(clause.result()))) :
                    Optional.empty();
        }
    }
}
