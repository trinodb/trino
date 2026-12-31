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
package io.trino.sql;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Multimap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.FunctionPreimages;
import io.trino.metadata.Metadata;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.IsNull;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.EquatableValueSet;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.SortedRangeSet;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.BuiltinFunctionCallBuilder;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.type.CharVarcharCoercion;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableListMultimap.toImmutableListMultimap;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SystemSessionProperties.isFunctionPreimagesEnabled;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.StandardTypes.BOOLEAN;
import static io.trino.spi.type.StandardTypes.VARCHAR;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DomainCoercer.applySaturatedCasts;
import static io.trino.type.TypeUtils.isDirectLongComparisonValidForContinuousValues;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public final class DynamicFilters
{
    // the most ranges of a collected dynamic filter whose values are counted range by range
    private static final int MAX_COUNTED_RANGES = 10_000;

    private DynamicFilters() {}

    public static Expression createDynamicFilterExpression(
            Metadata metadata,
            CharVarcharCoercion charVarcharCoercion,
            DynamicFilterId id,
            Type inputType,
            Expression input,
            ComparisonOperator operator)
    {
        return createDynamicFilterExpression(metadata, charVarcharCoercion, id, inputType, input, operator, false);
    }

    public static Expression createDynamicFilterExpression(
            Metadata metadata,
            CharVarcharCoercion charVarcharCoercion,
            DynamicFilterId id,
            Type inputType,
            Expression input,
            ComparisonOperator operator,
            boolean nullAllowed)
    {
        return BuiltinFunctionCallBuilder.resolve(metadata, charVarcharCoercion)
                .setName(nullAllowed ? NullableFunction.NAME : Function.NAME)
                .addArgument(inputType, input)
                .addArgument(new Constant(VarcharType.VARCHAR, Slices.utf8Slice(operator.toString())))
                .addArgument(new Constant(VarcharType.VARCHAR, Slices.utf8Slice(id.toString())))
                .addArgument(BooleanType.BOOLEAN, nullAllowed ? TRUE : FALSE)
                .build();
    }

    @VisibleForTesting
    public static Expression createDynamicFilterExpression(Metadata metadata, CharVarcharCoercion charVarcharCoercion, DynamicFilterId id, Type inputType, Expression input)
    {
        return createDynamicFilterExpression(metadata, charVarcharCoercion, id, inputType, input, EQUAL);
    }

    public static ExtractResult extractDynamicFilters(Expression expression)
    {
        List<Expression> conjuncts = extractConjuncts(expression);

        ImmutableList.Builder<Expression> staticConjuncts = ImmutableList.builder();
        ImmutableList.Builder<Descriptor> dynamicConjuncts = ImmutableList.builder();

        for (Expression conjunct : conjuncts) {
            Optional<Descriptor> descriptor = getDescriptor(conjunct);
            if (descriptor.isPresent()) {
                dynamicConjuncts.add(descriptor.get());
            }
            else {
                staticConjuncts.add(conjunct);
            }
        }

        return new ExtractResult(staticConjuncts.build(), dynamicConjuncts.build());
    }

    public static Multimap<DynamicFilterId, Descriptor> extractSourceSymbols(List<DynamicFilters.Descriptor> dynamicFilters)
    {
        return dynamicFilters.stream()
                .collect(toImmutableListMultimap(
                        DynamicFilters.Descriptor::getId,
                        descriptor -> new DynamicFilters.Descriptor(
                                descriptor.getId(),
                                extractSourceSymbol(descriptor).toSymbolReference(),
                                descriptor.getOperator(),
                                descriptor.isNullAllowed())));
    }

    public static TupleDomain<ColumnHandle> translateSummaryToTupleDomain(
            Session session,
            Metadata metadata,
            FunctionManager functionManager,
            TypeManager typeManager,
            Collection<Descriptor> descriptors,
            Domain summary,
            Map<Symbol, ColumnHandle> columnHandles)
    {
        FunctionPreimages preimages = new FunctionPreimages(metadata, functionManager, typeManager);
        return TupleDomain.withColumnDomains(descriptors.stream()
                .collect(toImmutableMap(
                        descriptor -> {
                            Symbol probeSymbol = Symbol.from(descriptor.getInput());
                            return requireNonNull(columnHandles.get(probeSymbol), () -> format("Missing probe column for %s", probeSymbol));
                        },
                        descriptor -> {
                            Symbol symbol = Symbol.from(descriptor.getInput());
                            Type targetType = symbol.type();
                            Domain updatedSummary = descriptor.applyComparison(summary);
                            if (!updatedSummary.getType().equals(targetType)) {
                                if (isFunctionPreimagesEnabled(session)) {
                                    return preimages.castPreimage(session, updatedSummary, targetType);
                                }
                                return applySaturatedCasts(metadata, functionManager, typeManager.getTypeOperators(), session, updatedSummary, targetType);
                            }
                            return updatedSummary;
                        },
                        Domain::intersect)));
    }

    private static Symbol extractSourceSymbol(DynamicFilters.Descriptor descriptor)
    {
        Expression dynamicFilterExpression = descriptor.getInput();
        if (dynamicFilterExpression instanceof Reference reference) {
            return Symbol.from(reference);
        }
        checkState(dynamicFilterExpression instanceof Cast);
        checkState(((Cast) dynamicFilterExpression).expression() instanceof Reference);
        return Symbol.from(((Cast) dynamicFilterExpression).expression());
    }

    public static Expression replaceDynamicFilterId(Call dynamicFilterFunctionCall, DynamicFilterId newId)
    {
        return new Call(
                dynamicFilterFunctionCall.function(),
                ImmutableList.of(
                        dynamicFilterFunctionCall.arguments().get(0),
                        dynamicFilterFunctionCall.arguments().get(1),
                        new Constant(VarcharType.VARCHAR, Slices.utf8Slice(newId.toString())), // dynamic filter id is the 3rd argument
                        dynamicFilterFunctionCall.arguments().get(3)));
    }

    /**
     * Replaces a discrete set of two or more consecutive values with a single closed range.
     * Applies to the types {@link io.trino.sql.ir.optimizer.rule.SimplifyContinuousInValues} simplifies,
     * where consecutive values differ by one in their long representation.
     * Returns the domain unchanged otherwise.
     */
    public static Domain collapseConsecutiveValues(Domain domain)
    {
        if (!isDirectLongComparisonValidForContinuousValues(domain.getType()) || !(domain.getValues() instanceof SortedRangeSet values)) {
            return domain;
        }
        int valueCount = values.getRangeCount();
        if (valueCount < 2 || !values.isDiscreteSet()) {
            return domain;
        }
        Range span = values.getSpan();
        long min = (long) span.getLowBoundedValue();
        long max = (long) span.getHighBoundedValue();
        // Values are distinct, so an overflowing difference is negative and never matches
        if (max - min != valueCount - 1) {
            return domain;
        }
        return Domain.create(ValueSet.ofRanges(span), domain.isNullAllowed());
    }

    /**
     * The number of distinct values of a collected dynamic filter other than null, which an equality that does not match
     * nulls keeps no rows for, counting NaN as a value, or NaN when unknown. A single value counts one and a range over a
     * type whose values are consecutive integers counts the integers it spans, while all values, an unbounded range, a
     * range over any other type and a domain of more than {@value #MAX_COUNTED_RANGES} ranges that are not all single
     * values are unknown.
     */
    public static double distinctValues(Domain domain)
    {
        if (domain.isNone() || domain.isOnlyNull()) {
            return 0;
        }
        if (domain.isAll()) {
            return Double.NaN;
        }
        if (domain.getValues().isAll()) {
            return Double.NaN;
        }
        return switch (domain.getValues()) {
            case SortedRangeSet ranges -> {
                if (ranges.isDiscreteSet()) {
                    yield ranges.getRangeCount();
                }
                if (ranges.getRangeCount() > MAX_COUNTED_RANGES || !isDirectLongComparisonValidForContinuousValues(domain.getType())) {
                    yield Double.NaN;
                }
                yield rangeValues(domain.getType(), ranges);
            }
            case FloatingPointValueSet values when values.isDiscreteSet() -> values.getOrderedValues().getRangeCount() + (values.isNaNAllowed() ? 1 : 0);
            case EquatableValueSet values when values.inclusive() -> values.getValuesCount();
            default -> Double.NaN;
        };
    }

    /**
     * The integers the ranges span, or NaN when a range is unbounded. The bounds are read from the sorted ranges, a low
     * and a high bound for each range, where a null bound is unbounded.
     */
    private static double rangeValues(Type type, SortedRangeSet ranges)
    {
        Block bounds = ranges.getSortedRanges();
        boolean[] inclusive = ranges.getInclusive();
        double count = 0;
        for (int low = 0; low < 2 * ranges.getRangeCount(); low += 2) {
            int high = low + 1;
            if (bounds.isNull(low) || bounds.isNull(high)) {
                return Double.NaN;
            }
            long lowValue = type.getLong(bounds, low);
            long highValue = type.getLong(bounds, high);
            long difference = highValue - lowValue;
            // the difference of the longs is exact unless it overflows, for a range of more than 2^63 integers
            double width = difference >= 0 ? difference : (double) highValue - (double) lowValue;
            count += width + 1
                    - (inclusive[low] ? 0 : 1)
                    - (inclusive[high] ? 0 : 1);
        }
        return count;
    }

    public static boolean isDynamicFilter(Expression expression)
    {
        return (expression instanceof Call call) && isDynamicFilterFunction(call);
    }

    public static Optional<Descriptor> getDescriptor(Expression expression)
    {
        if (!isDynamicFilter(expression)) {
            return Optional.empty();
        }

        List<Expression> arguments = ((Call) expression).arguments();
        checkArgument(arguments.size() == 4, "invalid arguments count: %s", arguments.size());

        Expression probeSymbol = arguments.get(0);

        Expression operatorExpression = arguments.get(1);
        checkArgument(operatorExpression instanceof Constant literal && literal.type().equals(VarcharType.VARCHAR), "operatorExpression is expected to be a varchar: %s", operatorExpression.getClass().getSimpleName());
        String operatorExpressionString = ((Slice) ((Constant) operatorExpression).value()).toStringUtf8();
        ComparisonOperator operator = ComparisonOperator.valueOf(operatorExpressionString);

        Expression idExpression = arguments.get(2);
        checkArgument(idExpression instanceof Constant literal && literal.type().equals(VarcharType.VARCHAR), "id is expected to be a varchar: %s", idExpression.getClass().getSimpleName());
        String id = ((Slice) ((Constant) idExpression).value()).toStringUtf8();

        Expression nullAllowedExpression = arguments.get(3);
        checkArgument(nullAllowedExpression instanceof Constant literal && literal.type().equals(BooleanType.BOOLEAN), "nullAllowedExpression is expected to be a boolean constant: %s", nullAllowedExpression.getClass().getSimpleName());
        boolean nullAllowed = (boolean) ((Constant) nullAllowedExpression).value();
        return Optional.of(new Descriptor(new DynamicFilterId(id), probeSymbol, operator, nullAllowed));
    }

    private static boolean isDynamicFilterFunction(Call call)
    {
        return isDynamicFilterFunction(call.function().name());
    }

    public static boolean isDynamicFilterFunction(CatalogSchemaFunctionName functionName)
    {
        return functionName.equals(builtinFunctionName(Function.NAME)) || functionName.equals(builtinFunctionName(NullableFunction.NAME));
    }

    public record ExtractResult(List<Expression> staticConjuncts, List<Descriptor> dynamicConjuncts)
    {
        public ExtractResult
        {
            staticConjuncts = ImmutableList.copyOf(requireNonNull(staticConjuncts, "staticConjuncts is null"));
            dynamicConjuncts = ImmutableList.copyOf(requireNonNull(dynamicConjuncts, "dynamicConjuncts is null"));
        }
    }

    public static final class Descriptor
    {
        private final DynamicFilterId id;
        private final Expression input;
        private final ComparisonOperator operator;
        private final boolean nullAllowed;

        public Descriptor(DynamicFilterId id, Expression input, ComparisonOperator operator, boolean nullAllowed)
        {
            this.id = requireNonNull(id, "id is null");
            this.input = requireNonNull(input, "input is null");
            this.operator = requireNonNull(operator, "operator is null");
            checkArgument(!nullAllowed || operator == EQUAL, "nullAllowed should be true only with EQUAL operator");
            this.nullAllowed = nullAllowed;
        }

        public Descriptor(DynamicFilterId id, Expression input, ComparisonOperator operator)
        {
            this(id, input, operator, false);
        }

        public Descriptor(DynamicFilterId id, Expression input)
        {
            this(id, input, EQUAL);
        }

        public DynamicFilterId getId()
        {
            return id;
        }

        public Expression getInput()
        {
            return input;
        }

        public ComparisonOperator getOperator()
        {
            return operator;
        }

        public boolean isNullAllowed()
        {
            return nullAllowed;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            Descriptor that = (Descriptor) o;
            return Objects.equals(id, that.id) &&
                    Objects.equals(input, that.input) &&
                    Objects.equals(operator, that.operator) &&
                    nullAllowed == that.nullAllowed;
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(id, input, operator, nullAllowed);
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("id", id)
                    .add("input", input)
                    .add("operator", operator)
                    .add("nullAllowed", nullAllowed)
                    .toString();
        }

        public Domain applyComparison(Domain domain)
        {
            if (domain.isAll()) {
                return domain;
            }
            if (domain.isNone()) {
                return domain;
            }
            if (domain.isOnlyNull()) {
                if (nullAllowed) {
                    return domain;
                }
                return Domain.none(domain.getType());
            }
            if (operator == EQUAL) {
                if (nullAllowed) {
                    return domain;
                }
                return Domain.create(domain.getValues(), false);
            }
            Range span;
            if (domain.getValues() instanceof FloatingPointValueSet floatingPoint) {
                if (floatingPoint.isNaNAllowed()) {
                    return Domain.create(ValueSet.all(domain.getType()), nullAllowed);
                }
                span = floatingPoint.getOrderedValues().getSpan();
            }
            else {
                span = domain.getValues().getRanges().getSpan();
            }
            return switch (operator) {
                case LESS_THAN -> {
                    Range range = Range.lessThan(span.getType(), span.getHighBoundedValue());
                    yield Domain.create(ValueSet.ofRanges(range), false);
                }
                case LESS_THAN_OR_EQUAL -> {
                    Range range = Range.lessThanOrEqual(span.getType(), span.getHighBoundedValue());
                    yield Domain.create(ValueSet.ofRanges(range), false);
                }
                case GREATER_THAN -> {
                    Range range = Range.greaterThan(span.getType(), span.getLowBoundedValue());
                    yield Domain.create(ValueSet.ofRanges(range), false);
                }
                case GREATER_THAN_OR_EQUAL -> {
                    Range range = Range.greaterThanOrEqual(span.getType(), span.getLowBoundedValue());
                    yield Domain.create(ValueSet.ofRanges(range), false);
                }
                default -> throw new IllegalArgumentException("Unsupported dynamic filtering comparison operator: " + operator);
            };
        }
    }

    @ScalarFunction(value = Function.NAME, hidden = true)
    public static final class Function
    {
        private Function() {}

        public static final String NAME = "$internal$dynamic_filter_function";

        @TypeParameter("T")
        @SqlType(BOOLEAN)
        public static boolean dynamicFilter(@SqlType("T") Object input, @SqlType(VARCHAR) Slice operator, @SqlType(VARCHAR) Slice id, @SqlType(BOOLEAN) boolean nullAllowed)
        {
            throw new UnsupportedOperationException();
        }

        @TypeParameter("T")
        @SqlType(BOOLEAN)
        public static boolean dynamicFilter(@SqlType("T") long input, @SqlType(VARCHAR) Slice operator, @SqlType(VARCHAR) Slice id, @SqlType(BOOLEAN) boolean nullAllowed)
        {
            throw new UnsupportedOperationException();
        }

        @TypeParameter("T")
        @SqlType(BOOLEAN)
        public static boolean dynamicFilter(@SqlType("T") boolean input, @SqlType(VARCHAR) Slice operator, @SqlType(VARCHAR) Slice id, @SqlType(BOOLEAN) boolean nullAllowed)
        {
            throw new UnsupportedOperationException();
        }

        @TypeParameter("T")
        @SqlType(BOOLEAN)
        public static boolean dynamicFilter(@SqlType("T") double input, @SqlType(VARCHAR) Slice operator, @SqlType(VARCHAR) Slice id, @SqlType(BOOLEAN) boolean nullAllowed)
        {
            throw new UnsupportedOperationException();
        }
    }

    // Used for "IS NOT DISTINCT FROM" to let the engine know that the
    // DF expression accepts null parameters.
    // This in turn may influence optimization decisions like whether
    // LEFT join can be converted to INNER.
    @ScalarFunction(value = NullableFunction.NAME, hidden = true)
    public static final class NullableFunction
    {
        private NullableFunction() {}

        private static final String NAME = "$internal$dynamic_filter_nullable_function";

        @TypeParameter("T")
        @SqlType(BOOLEAN)
        public static boolean dynamicFilter(@SqlType("T") Object input, @IsNull boolean inputNull, @SqlType(VARCHAR) Slice operator, @SqlType(VARCHAR) Slice id, @SqlType(BOOLEAN) boolean nullAllowed)
        {
            throw new UnsupportedOperationException();
        }

        @TypeParameter("T")
        @SqlType(BOOLEAN)
        public static boolean dynamicFilter(@SqlType("T") long input, @IsNull boolean inputNull, @SqlType(VARCHAR) Slice operator, @SqlType(VARCHAR) Slice id, @SqlType(BOOLEAN) boolean nullAllowed)
        {
            throw new UnsupportedOperationException();
        }

        @TypeParameter("T")
        @SqlType(BOOLEAN)
        public static boolean dynamicFilter(@SqlType("T") boolean input, @IsNull boolean inputNull, @SqlType(VARCHAR) Slice operator, @SqlType(VARCHAR) Slice id, @SqlType(BOOLEAN) boolean nullAllowed)
        {
            throw new UnsupportedOperationException();
        }

        @TypeParameter("T")
        @SqlType(BOOLEAN)
        public static boolean dynamicFilter(@SqlType("T") double input, @IsNull boolean inputNull, @SqlType(VARCHAR) Slice operator, @SqlType(VARCHAR) Slice id, @SqlType(BOOLEAN) boolean nullAllowed)
        {
            throw new UnsupportedOperationException();
        }
    }
}
