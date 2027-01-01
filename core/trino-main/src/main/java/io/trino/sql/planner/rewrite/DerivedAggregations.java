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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.MultimapBuilder;
import com.google.common.collect.Streams;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.operator.scalar.DivideRoundToScale;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static java.util.Comparator.comparingLong;

/**
 * Computes some of the functions of a single-step aggregation from its other functions.
 */
public final class DerivedAggregations
{
    private static final CatalogSchemaFunctionName AVG_NAME = builtinFunctionName("avg");

    private static final CatalogSchemaFunctionName SUM_NAME = builtinFunctionName("sum");

    private static final CatalogSchemaFunctionName COUNT_NAME = builtinFunctionName("count");

    // Two sums and a count replace the family, so a smaller family would not save an aggregation
    private static final int MIN_FAMILY_SIZE = 4;

    // The difference of two offsets below this magnitude fits in a long
    private static final long OFFSET_LIMIT = 1L << 62;

    private static final CatalogSchemaFunctionName ADD_NAME = builtinFunctionName(ADD);

    private static final CatalogSchemaFunctionName SUBTRACT_NAME = builtinFunctionName(SUBTRACT);

    private static final Set<Type> INTEGER_TYPES = ImmutableSet.of(TINYINT, SMALLINT, INTEGER, BIGINT);

    // stddev and variance are the canonical names of stddev_samp and var_samp
    private static final Map<CatalogSchemaFunctionName, String> STDDEV_TO_VARIANCE = ImmutableMap.of(
            builtinFunctionName("stddev"), "variance",
            builtinFunctionName("stddev_pop"), "var_pop");

    private static final Set<List<Type>> SUPPORTED_ARGUMENT_TYPES = ImmutableSet.of(
            ImmutableList.of(DOUBLE),
            ImmutableList.of(BIGINT));

    private DerivedAggregations() {}

    /**
     * Rewrites a decimal {@code avg(x)} into a projection over {@code sum(x)} and {@code count(x)} when
     * the aggregation already computes {@code sum(x)}, so the decimal summation is not done twice.
     * <p>
     * Decimal only: for {@code double}/{@code real}/{@code bigint} avg and count cost about the same.
     */
    public static Optional<PlanNode> deriveDecimalAverages(
            AggregationNode node,
            Metadata metadata,
            Session session,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator)
    {
        Map<Symbol, Aggregation> aggregations = node.getAggregations();

        Map<Symbol, Aggregation> newAggregations = new LinkedHashMap<>(aggregations);
        Assignments.Builder projections = Assignments.builder()
                .putIdentities(node.getGroupingKeys());
        boolean rewritten = false;

        for (Map.Entry<Symbol, Aggregation> entry : aggregations.entrySet()) {
            Symbol symbol = entry.getKey();
            if (!isDecimalAvg(entry.getValue())) {
                projections.putIdentity(symbol);
                continue;
            }
            Aggregation avg = entry.getValue();
            Expression argument = getOnlyElement(avg.getArguments());

            Optional<Symbol> sumSymbol = matchingAggregation(aggregations, SUM_NAME, argument, avg.getMask());
            if (sumSymbol.isEmpty()) {
                projections.putIdentity(symbol);
                continue;
            }

            // Reuse an existing count(x) over the same argument and mask or create new one
            Symbol countSymbol = matchingAggregation(aggregations, COUNT_NAME, argument, avg.getMask())
                    .orElseGet(() -> {
                        ResolvedFunction countFunction = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of(argument.type()));
                        Symbol newCount = symbolAllocator.newSymbol("count", BIGINT);
                        newAggregations.put(newCount, new Aggregation(
                                countFunction,
                                ImmutableList.of(argument),
                                false,
                                Optional.empty(),
                                Optional.empty(),
                                avg.getMask()));
                        return newCount;
                    });

            newAggregations.remove(symbol);

            Type sumType = aggregations.get(sumSymbol.get()).getResolvedFunction().signature().getReturnType();
            ResolvedFunction reconstruct = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), DivideRoundToScale.NAME, ImmutableList.of(sumType, BIGINT));
            Expression average = new Call(reconstruct, ImmutableList.of(
                    sumSymbol.get().toSymbolReference(),
                    countSymbol.toSymbolReference()));

            Type avgOutputType = avg.getResolvedFunction().signature().getReturnType();
            projections.put(symbol, castIfNecessary(average, avgOutputType));
            rewritten = true;
        }

        if (!rewritten) {
            return Optional.empty();
        }

        AggregationNode newAggregation = AggregationNode.builderFrom(node)
                .setAggregations(newAggregations)
                .build();

        return Optional.of(new ProjectNode(
                idAllocator.getNextId(),
                newAggregation,
                projections.build()));
    }

    private static boolean isDecimalAvg(Aggregation aggregation)
    {
        return aggregation.getResolvedFunction().signature().getName().equals(AVG_NAME)
                && isPlainSingleArgument(aggregation)
                && getOnlyElement(aggregation.getArguments()).type() instanceof DecimalType;
    }

    private static Optional<Symbol> matchingAggregation(Map<Symbol, Aggregation> aggregations, CatalogSchemaFunctionName name, Expression argument, Optional<Symbol> mask)
    {
        for (Map.Entry<Symbol, Aggregation> candidate : aggregations.entrySet()) {
            Aggregation aggregation = candidate.getValue();
            if (aggregation.getResolvedFunction().signature().getName().equals(name)
                    && isPlainSingleArgument(aggregation)
                    && getOnlyElement(aggregation.getArguments()).equals(argument)
                    && aggregation.getMask().equals(mask)) {
                return Optional.of(candidate.getKey());
            }
        }
        return Optional.empty();
    }

    private static boolean isPlainSingleArgument(Aggregation aggregation)
    {
        return !aggregation.isDistinct()
                && aggregation.getFilter().isEmpty()
                && aggregation.getOrderingScheme().isEmpty()
                && aggregation.getArguments().size() == 1;
    }

    private static Expression castIfNecessary(Expression expression, Type targetType)
    {
        if (expression.type().equals(targetType)) {
            return expression;
        }
        return new Cast(expression, targetType);
    }

    /**
     * Computes integer sums that differ only in a constant offset from two of them and a count.
     * Transforms:
     * <pre> {@code
     * - Aggregation: s0 = sum(a0), s1 = sum(a1), s2 = sum(a2), s3 = sum(a3)
     *   - Project: a0 = x, a1 = x + 1, a2 = x + 2, a3 = x + 3
     *     - source
     * }
     * </pre>
     * into:
     * <pre> {@code
     * - Project: s0 = s0, s1 = s0 + 1 * count, s2 = s3 + -1 * count, s3 = s3
     *   - Aggregation: s0 = sum(a0), s3 = sum(a3), count = count(a0)
     *     - Project: a0 = x, a3 = x + 3
     *       - source
     * }
     * </pre>
     * The sums with the smallest and the largest offset are both kept because every other sum lies between them, for each row and for
     * any subset of rows. A query that fails because {@code x + c} or its sum overflows therefore still fails. Deriving a sum from the
     * nearer of the two keeps the product within bigint, so the projection does not add a failure.
     */
    public static Optional<PlanNode> deriveOffsetSums(
            AggregationNode node,
            UnaryOperator<PlanNode> resolver,
            Metadata metadata,
            Session session,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator)
    {
        if (!(resolver.apply(node.getSource()) instanceof ProjectNode project)) {
            return Optional.empty();
        }
        Map<Symbol, Aggregation> aggregations = node.getAggregations();

        ListMultimap<Family, Member> families = MultimapBuilder.linkedHashKeys().arrayListValues().build();
        aggregations.forEach((output, aggregation) -> {
            if (isPlainBigintSum(aggregation)) {
                Expression argument = project.getAssignments().get(Symbol.from(getOnlyElement(aggregation.getArguments())));
                extractOffset(argument).ifPresent(expression -> families.put(
                        new Family(expression.operand(), expression.negated(), aggregation.getMask()),
                        new Member(output, expression.offset())));
            }
        });

        Map<Symbol, Aggregation> newAggregations = new LinkedHashMap<>(aggregations);
        Map<Symbol, Expression> derivedSums = new HashMap<>();
        for (Collection<Member> family : families.asMap().values()) {
            if (family.size() < MIN_FAMILY_SIZE) {
                continue;
            }
            List<Member> members = family.stream()
                    .sorted(comparingLong(Member::offset))
                    .collect(toImmutableList());
            Member min = members.getFirst();
            Member max = members.getLast();

            Aggregation minSum = aggregations.get(min.output());
            Symbol count = symbolAllocator.newSymbol("count", BIGINT);
            newAggregations.put(count, new Aggregation(
                    metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of(BIGINT)),
                    minSum.getArguments(),
                    false,
                    Optional.empty(),
                    Optional.empty(),
                    minSum.getMask()));

            for (Member member : members.subList(1, members.size() - 1)) {
                Member base = min;
                if (max.offset() - member.offset() < member.offset() - min.offset()) {
                    base = max;
                }
                derivedSums.put(member.output(), deriveSum(base.output(), member.offset() - base.offset(), count, metadata, session));
                newAggregations.remove(member.output());
            }
        }

        if (derivedSums.isEmpty()) {
            return Optional.empty();
        }

        Set<Symbol> requiredInputs = Streams.concat(
                        node.getGroupingKeys().stream(),
                        newAggregations.values().stream()
                                .flatMap(aggregation -> SymbolsExtractor.extractUnique(aggregation).stream()))
                .collect(toImmutableSet());

        AggregationNode newAggregation = AggregationNode.builderFrom(node)
                .setSource(new ProjectNode(
                        project.getId(),
                        project.getSource(),
                        project.getAssignments().filter(requiredInputs)))
                .setAggregations(newAggregations)
                .build();

        Assignments.Builder projections = Assignments.builder()
                .putIdentities(node.getGroupingKeys());
        for (Symbol output : aggregations.keySet()) {
            projections.put(output, derivedSums.getOrDefault(output, output.toSymbolReference()));
        }

        return Optional.of(new ProjectNode(
                idAllocator.getNextId(),
                newAggregation,
                projections.build()));
    }

    private static Expression deriveSum(Symbol baseSum, long offset, Symbol count, Metadata metadata, Session session)
    {
        ResolvedFunction add = metadata.resolveOperator(getCharVarcharCoercion(session), ADD, ImmutableList.of(BIGINT, BIGINT));
        ResolvedFunction multiply = metadata.resolveOperator(getCharVarcharCoercion(session), MULTIPLY, ImmutableList.of(BIGINT, BIGINT));
        return new Call(add, ImmutableList.of(
                baseSum.toSymbolReference(),
                new Call(multiply, ImmutableList.of(new Constant(BIGINT, offset), count.toSymbolReference()))));
    }

    private static boolean isPlainBigintSum(Aggregation aggregation)
    {
        return aggregation.getResolvedFunction().signature().getName().equals(SUM_NAME)
                && !aggregation.isDistinct()
                && aggregation.getFilter().isEmpty()
                && aggregation.getOrderingScheme().isEmpty()
                && getOnlyElement(aggregation.getArguments()) instanceof Reference(Type type, _)
                && type.equals(BIGINT);
    }

    private static Optional<OffsetExpression> extractOffset(Expression argument)
    {
        Expression expression = argument;
        if (argument instanceof Cast cast && INTEGER_TYPES.contains(cast.expression().type())) {
            expression = cast.expression();
        }
        if (!INTEGER_TYPES.contains(expression.type()) || !isDeterministic(expression)) {
            return Optional.empty();
        }
        return Optional.of(parseOffset(expression))
                .filter(parsed -> -OFFSET_LIMIT < parsed.offset() && parsed.offset() < OFFSET_LIMIT);
    }

    private static OffsetExpression parseOffset(Expression expression)
    {
        if (expression instanceof Call(ResolvedFunction function, List<Expression> arguments)) {
            boolean add = function.name().equals(ADD_NAME);
            boolean subtract = function.name().equals(SUBTRACT_NAME);
            if ((add || subtract) && arguments.stream().allMatch(argument -> argument.type().equals(expression.type()))) {
                Expression left = arguments.get(0);
                Expression right = arguments.get(1);
                if (right instanceof Constant(_, Long value)) {
                    return new OffsetExpression(left, false, subtract ? -value : value);
                }
                if (left instanceof Constant(_, Long value)) {
                    return new OffsetExpression(right, subtract, value);
                }
            }
        }
        return new OffsetExpression(expression, false, 0);
    }

    /**
     * {@code operand + offset}, or {@code offset - operand} when negated
     */
    private record OffsetExpression(Expression operand, boolean negated, long offset) {}

    private record Family(Expression operand, boolean negated, Optional<Symbol> mask) {}

    private record Member(Symbol output, long offset) {}

    /**
     * Computes {@code stddev(x)} as {@code sqrt(variance(x))} when {@code variance(x)}
     * is computed by the same aggregation, and likewise {@code stddev_pop(x)} as
     * {@code sqrt(var_pop(x))}, so that the shared state is aggregated once.
     */
    public static Optional<PlanNode> deriveStandardDeviations(AggregationNode node, Metadata metadata, Session session, PlanNodeIdAllocator idAllocator)
    {
        Set<String> functionNames = node.getAggregations().values().stream()
                .map(aggregation -> aggregation.getResolvedFunction().signature().getName().functionName())
                .collect(toImmutableSet());
        if (STDDEV_TO_VARIANCE.entrySet().stream()
                .noneMatch(entry -> functionNames.contains(entry.getKey().functionName()) && functionNames.contains(entry.getValue()))) {
            return Optional.empty();
        }

        Map<Aggregation, Symbol> aggregationOutputs = new HashMap<>();
        node.getAggregations().forEach((symbol, aggregation) -> aggregationOutputs.putIfAbsent(aggregation, symbol));

        Map<Symbol, Aggregation> aggregations = new LinkedHashMap<>(node.getAggregations());
        Map<Symbol, Symbol> derivedStddevs = new HashMap<>();
        for (Map.Entry<Symbol, Aggregation> entry : node.getAggregations().entrySet()) {
            Aggregation aggregation = entry.getValue();
            BoundSignature stddevSignature = aggregation.getResolvedFunction().signature();
            String varianceName = STDDEV_TO_VARIANCE.get(stddevSignature.getName());
            if (varianceName == null || !SUPPORTED_ARGUMENT_TYPES.contains(stddevSignature.getArgumentTypes())) {
                continue;
            }
            ResolvedFunction varianceFunction = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), varianceName, stddevSignature.getArgumentTypes());
            verify(stddevSignature.getReturnType().equals(DOUBLE), "Unexpected return type: %s", stddevSignature);
            verify(varianceFunction.signature().getReturnType().equals(DOUBLE), "Unexpected return type: %s", varianceFunction.signature());
            Aggregation variance = new Aggregation(
                    varianceFunction,
                    aggregation.getArguments(),
                    aggregation.isDistinct(),
                    aggregation.getFilter(),
                    aggregation.getOrderingScheme(),
                    aggregation.getMask());
            Symbol varianceSymbol = aggregationOutputs.get(variance);
            if (varianceSymbol != null) {
                aggregations.remove(entry.getKey());
                derivedStddevs.put(entry.getKey(), varianceSymbol);
            }
        }

        if (derivedStddevs.isEmpty()) {
            return Optional.empty();
        }

        ResolvedFunction sqrt = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "sqrt", ImmutableList.of(DOUBLE));
        Assignments.Builder assignments = Assignments.builder();
        for (Symbol output : node.getOutputSymbols()) {
            Symbol varianceSymbol = derivedStddevs.get(output);
            if (varianceSymbol == null) {
                assignments.putIdentity(output);
            }
            else {
                assignments.put(output, new Call(sqrt, ImmutableList.of(varianceSymbol.toSymbolReference())));
            }
        }

        AggregationNode aggregationNode = AggregationNode.builderFrom(node)
                .setAggregations(aggregations)
                .build();
        return Optional.of(new ProjectNode(idAllocator.getNextId(), aggregationNode, assignments.build()));
    }
}
