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
package io.trino.cost;

import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.operator.scalar.timestamp.DateDiff;
import io.trino.operator.scalar.timestamp.DateTrunc;
import io.trino.spi.TrinoException;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrVisitor;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

import java.util.List;
import java.util.OptionalDouble;
import java.util.stream.DoubleStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.scalar.DateTimeFunctions.diffDate;
import static io.trino.operator.scalar.DateTimeFunctions.isKnownValidUnit;
import static io.trino.operator.scalar.DateTimeFunctions.truncateDate;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.MODULO;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.NEGATION;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.statistics.StatsUtil.toStatsRepresentation;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.analyzer.ExpressionAnalyzer.isNumericType;
import static io.trino.sql.analyzer.ExpressionAnalyzer.isStringType;
import static io.trino.sql.ir.Cast.Kind.REINTERPRET;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.util.MoreMath.max;
import static io.trino.util.MoreMath.min;
import static io.trino.util.MoreMath.minExcludeNaN;
import static java.lang.Double.NEGATIVE_INFINITY;
import static java.lang.Double.NaN;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.lang.Double.doubleToRawLongBits;
import static java.lang.Double.isFinite;
import static java.lang.Double.isNaN;
import static java.lang.Math.abs;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public class ScalarStatsCalculator
{
    private final PlannerContext plannerContext;

    @Inject
    public ScalarStatsCalculator(PlannerContext plannerContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext cannot be null");
    }

    public SymbolStatsEstimate calculate(Expression scalarExpression, PlanNodeStatsEstimate inputStatistics, Session session)
    {
        return new Visitor(inputStatistics, session).process(scalarExpression);
    }

    private class Visitor
            extends IrVisitor<SymbolStatsEstimate, Void>
    {
        private final PlanNodeStatsEstimate input;
        private final Session session;

        Visitor(PlanNodeStatsEstimate input, Session session)
        {
            this.input = input;
            this.session = session;
        }

        @Override
        protected SymbolStatsEstimate visitExpression(Expression node, Void context)
        {
            return SymbolStatsEstimate.unknown();
        }

        @Override
        protected SymbolStatsEstimate visitReference(Reference node, Void context)
        {
            return input.getSymbolStatistics(Symbol.from(node));
        }

        @Override
        protected SymbolStatsEstimate visitConstant(Constant node, Void context)
        {
            Type type = node.type();
            Object value = node.value();
            if (value == null) {
                return nullStatsEstimate();
            }

            OptionalDouble doubleValue = toStatsRepresentation(type, value);
            SymbolStatsEstimate.Builder estimate = SymbolStatsEstimate.builder()
                    .setNullsFraction(0)
                    .setDistinctValuesCount(1);

            // a NaN value has no place in a range, so its range stays unknown
            if (doubleValue.isPresent() && !isNaN(doubleValue.orElseThrow())) {
                estimate.setLowValue(doubleValue.orElseThrow());
                estimate.setHighValue(doubleValue.orElseThrow());
            }
            if (isStringType(type)) {
                estimate.setAverageRowSize(((Slice) value).length());
            }
            return estimate.build();
        }

        @Override
        protected SymbolStatsEstimate visitCall(Call node, Void context)
        {
            if (node.function().name().equals(builtinFunctionName(NEGATION))) {
                SymbolStatsEstimate stats = process(node.arguments().getFirst());
                return SymbolStatsEstimate.buildFrom(stats)
                        .setLowValue(-stats.getHighValue())
                        .setHighValue(-stats.getLowValue())
                        .build();
            }
            else if (node.function().name().equals(builtinFunctionName(ADD)) ||
                    node.function().name().equals(builtinFunctionName(SUBTRACT)) ||
                    node.function().name().equals(builtinFunctionName(MULTIPLY)) ||
                    node.function().name().equals(builtinFunctionName(DIVIDE)) ||
                    node.function().name().equals(builtinFunctionName(MODULO))) {
                return processArithmetic(node);
            }

            Expression value = plannerContext.getExpressionOptimizer().process(node, session, new SymbolAllocator(extractUnique(node)), ImmutableMap.of()).orElse(node);

            if (value instanceof Constant constant && constant.value() == null) {
                return nullStatsEstimate();
            }

            if (value instanceof Constant) {
                return SymbolStatsEstimate.builder()
                        .setNullsFraction(0)
                        .setDistinctValuesCount(1)
                        .build();
            }

            if (node.function().name().equals(builtinFunctionName("date_trunc"))) {
                return estimateDateTrunc(node);
            }

            return SymbolStatsEstimate.unknown();
        }

        private SymbolStatsEstimate estimateDateTrunc(Call node)
        {
            if (!(node.arguments().getFirst() instanceof Constant(Type _, Slice unit))) {
                return SymbolStatsEstimate.unknown();
            }
            Expression value = node.arguments().get(1);
            Type type = value.type();
            if (!(type instanceof DateType || type instanceof TimestampType) || !isKnownValidUnit(type, unit)) {
                return SymbolStatsEstimate.unknown();
            }

            SymbolStatsEstimate valueStats = process(value);
            if (isNaN(valueStats.getLowValue())) {
                return valueStats;
            }
            double distinctValuesCount = valueStats.getDistinctValuesCount();
            SymbolStatsEstimate.Builder result = SymbolStatsEstimate.builder()
                    .setNullsFraction(valueStats.getNullsFraction());
            if (isFinite(valueStats.getLowValue()) && isFinite(valueStats.getHighValue())) {
                try {
                    long lowValue;
                    long highValue;
                    long buckets;
                    if (type instanceof DateType) {
                        int lowDay = toIntExact((long) valueStats.getLowValue());
                        int highDay = toIntExact((long) valueStats.getHighValue());
                        lowValue = truncateDate(unit, lowDay);
                        highValue = truncateDate(unit, highDay);
                        buckets = diffDate(unit, lowValue, highValue) + 1;
                    }
                    else {
                        lowValue = DateTrunc.truncate(unit, (long) valueStats.getLowValue());
                        highValue = DateTrunc.truncate(unit, (long) valueStats.getHighValue());
                        buckets = DateDiff.diff(unit, lowValue, highValue) + 1;
                    }
                    result.setLowValue(lowValue)
                            .setHighValue(highValue);
                    distinctValuesCount = min(minExcludeNaN(distinctValuesCount, buckets), input.getOutputRowCount());
                }
                catch (ArithmeticException | TrinoException _) {
                    // the bounds or their truncation are outside the DATE or TIMESTAMP range
                }
            }
            return result.setDistinctValuesCount(distinctValuesCount).build();
        }

        @Override
        protected SymbolStatsEstimate visitCast(Cast node, Void context)
        {
            SymbolStatsEstimate sourceStats = process(node.expression());

            // todo - make this general postprocessing rule.
            double distinctValuesCount = sourceStats.getDistinctValuesCount();
            SymbolStatsEstimate.Builder result = SymbolStatsEstimate.builder()
                    .setNullsFraction(sourceStats.getNullsFraction())
                    // Source average row size is a reasonable approximation for CAST result
                    .setAverageRowSize(sourceStats.getAverageRowSize());

            // Source low/high carry over only within one stats representation (e.g. DATE days are not TIMESTAMP micros)
            if (node.kind() == REINTERPRET || isNaN(sourceStats.getLowValue()) || keepsSourceRange(node.expression().type(), node.type())) {
                double lowValue = sourceStats.getLowValue();
                double highValue = sourceStats.getHighValue();
                if (isIntegralType(((Expression) node).type())) {
                    // todo handle low/high value changes if range gets narrower due to cast (e.g. BIGINT -> SMALLINT)
                    if (isFinite(lowValue)) {
                        lowValue = Math.round(lowValue);
                    }
                    if (isFinite(highValue)) {
                        highValue = Math.round(highValue);
                    }
                    if (isFinite(lowValue) && isFinite(highValue)) {
                        double integersInRange = highValue - lowValue + 1;
                        if (!isNaN(distinctValuesCount) && distinctValuesCount > integersInRange) {
                            distinctValuesCount = integersInRange;
                        }
                    }
                }
                result.setLowValue(lowValue)
                        .setHighValue(highValue);
            }

            return result.setDistinctValuesCount(distinctValuesCount).build();
        }

        private static boolean keepsSourceRange(Type source, Type target)
        {
            return ((source == BOOLEAN || isNumericType(source)) && isNumericType(target))
                    || (source instanceof TimestampType && target instanceof TimestampType)
                    || (source instanceof TimestampWithTimeZoneType && target instanceof TimestampWithTimeZoneType);
        }

        private boolean isIntegralType(Type type)
        {
            if (type instanceof BigintType || type instanceof IntegerType || type instanceof SmallintType || type instanceof TinyintType) {
                return true;
            }

            if (type instanceof DecimalType decimalType) {
                return decimalType.getScale() == 0;
            }

            return false;
        }

        protected SymbolStatsEstimate processArithmetic(Call node)
        {
            requireNonNull(node, "node is null");
            SymbolStatsEstimate left = process(node.arguments().get(0));
            SymbolStatsEstimate right = process(node.arguments().get(1));
            if (left.isUnknown() || right.isUnknown()) {
                return SymbolStatsEstimate.unknown();
            }

            SymbolStatsEstimate.Builder result = SymbolStatsEstimate.builder()
                    .setAverageRowSize(Math.max(left.getAverageRowSize(), right.getAverageRowSize()))
                    .setNullsFraction(left.getNullsFraction() + right.getNullsFraction() - left.getNullsFraction() * right.getNullsFraction())
                    .setDistinctValuesCount(min(left.getDistinctValuesCount() * right.getDistinctValuesCount(), input.getOutputRowCount()));

            double leftLow = left.getLowValue();
            double leftHigh = left.getHighValue();
            double rightLow = right.getLowValue();
            double rightHigh = right.getHighValue();
            if (isNaN(leftLow) || isNaN(leftHigh) || isNaN(rightLow) || isNaN(rightHigh)) {
                result.setLowValue(NaN)
                        .setHighValue(NaN);
            }
            else if (node.function().name().equals(builtinFunctionName(DIVIDE)) && isQuotientUnbounded(rightLow, rightHigh)) {
                result.setLowValue(NEGATIVE_INFINITY)
                        .setHighValue(POSITIVE_INFINITY);
            }
            else if (node.function().name().equals(builtinFunctionName(MODULO))) {
                double maxDivisor = max(abs(rightLow), abs(rightHigh));
                if (leftHigh <= 0) {
                    result.setLowValue(max(-maxDivisor, leftLow))
                            .setHighValue(0);
                }
                else if (leftLow >= 0) {
                    result.setLowValue(0)
                            .setHighValue(min(maxDivisor, leftHigh));
                }
                else {
                    result.setLowValue(max(-maxDivisor, leftLow))
                            .setHighValue(min(maxDivisor, leftHigh));
                }
            }
            else {
                double v1 = operate(node.function().name(), leftLow, rightLow);
                double v2 = operate(node.function().name(), leftLow, rightHigh);
                double v3 = operate(node.function().name(), leftHigh, rightLow);
                double v4 = operate(node.function().name(), leftHigh, rightHigh);
                // a corner such as -Inf + Inf or 0 * Inf is NaN and says nothing about the range
                double[] corners = DoubleStream.of(v1, v2, v3, v4)
                        .filter(value -> !isNaN(value))
                        .toArray();

                result.setLowValue(DoubleStream.of(corners).min().orElse(NEGATIVE_INFINITY))
                        .setHighValue(DoubleStream.of(corners).max().orElse(POSITIVE_INFINITY));
            }

            return result.build();
        }

        private double operate(CatalogSchemaFunctionName function, double left, double right)
        {
            return switch (function) {
                case CatalogSchemaFunctionName name when name.equals(builtinFunctionName(ADD)) -> left + right;
                case CatalogSchemaFunctionName name when name.equals(builtinFunctionName(SUBTRACT)) -> left - right;
                case CatalogSchemaFunctionName name when name.equals(builtinFunctionName(MULTIPLY)) -> left * right;
                case CatalogSchemaFunctionName name when name.equals(builtinFunctionName(DIVIDE)) -> left / right;
                case CatalogSchemaFunctionName name when name.equals(builtinFunctionName(MODULO)) -> left % right;
                default -> throw new IllegalStateException("Unsupported binary arithmetic operation: " + function);
            };
        }

        // The corners divide by one signed zero, so they cover the quotients near zero only when every
        // divisor near zero is positive, as in a range starting at +0.0. A range of only zero is unbounded
        // too: integer division by zero fails, and a double divided by zero is an infinity whose sign
        // depends on the sign of the zero.
        private static boolean isQuotientUnbounded(double divisorLow, double divisorHigh)
        {
            return divisorLow <= 0 && divisorHigh >= 0 && !(doubleToRawLongBits(divisorLow) == 0 && divisorHigh > 0);
        }

        @Override
        protected SymbolStatsEstimate visitCoalesce(Coalesce node, Void context)
        {
            requireNonNull(node, "node is null");
            SymbolStatsEstimate result = null;
            for (Expression operand : node.operands()) {
                SymbolStatsEstimate operandEstimates = process(operand);
                if (result != null) {
                    result = estimateCoalesce(result, operandEstimates);
                }
                else {
                    result = operandEstimates;
                }
            }
            return requireNonNull(result, "result is null");
        }

        private SymbolStatsEstimate estimateCoalesce(SymbolStatsEstimate left, SymbolStatsEstimate right)
        {
            // Question to reviewer: do you have a method to check if fraction is empty or saturated?
            if (left.getNullsFraction() == 0) {
                return left;
            }
            if (left.getNullsFraction() == 1.0) {
                return right;
            }
            if (right.getNullsFraction() == 1.0) {
                return left;
            }
            return SymbolStatsEstimate.builder()
                    .setLowValue(min(left.getLowValue(), right.getLowValue()))
                    .setHighValue(max(left.getHighValue(), right.getHighValue()))
                    .setDistinctValuesCount(left.getDistinctValuesCount() +
                            min(right.getDistinctValuesCount(), input.getOutputRowCount() * left.getNullsFraction()))
                    .setNullsFraction(left.getNullsFraction() * right.getNullsFraction())
                    // TODO check if dataSize estimation method is correct
                    .setAverageRowSize(max(left.getAverageRowSize(), right.getAverageRowSize()))
                    .build();
        }

        @Override
        protected SymbolStatsEstimate visitCase(Case node, Void context)
        {
            return estimateBranches(Stream.concat(
                            node.whenClauses().stream()
                                    .map(WhenClause::result),
                            Stream.of(node.defaultValue()))
                    .collect(toImmutableList()));
        }

        @Override
        protected SymbolStatsEstimate visitMatch(Match node, Void context)
        {
            return estimateBranches(Stream.concat(
                            node.clauses().stream()
                                    .map(MatchClause::result),
                            Stream.of(node.defaultValue()))
                    .collect(toImmutableList()));
        }

        private SymbolStatsEstimate estimateBranches(List<Expression> branches)
        {
            List<SymbolStatsEstimate> branchStats = branches.stream()
                    .distinct()
                    .map(this::process)
                    .collect(toImmutableList());
            // a branch that is always NULL has no values, so it does not affect the range, the distinct values or the row size
            List<SymbolStatsEstimate> valueBranchStats = branchStats.stream()
                    .filter(stats -> stats.getNullsFraction() != 1)
                    .collect(toImmutableList());
            if (valueBranchStats.isEmpty()) {
                return nullStatsEstimate();
            }
            // how many rows take each branch is unknown, so the nulls fraction is known only when no branch produces nulls
            double nullsFraction = NaN;
            if (branchStats.stream().allMatch(stats -> stats.getNullsFraction() == 0)) {
                nullsFraction = 0;
            }
            StatisticRange range = valueBranchStats.stream()
                    .map(StatisticRange::from)
                    .reduce(StatisticRange::addAndSumDistinctValues)
                    .orElseThrow();
            return SymbolStatsEstimate.builder()
                    .setLowValue(range.getLow())
                    .setHighValue(range.getHigh())
                    .setDistinctValuesCount(min(range.getDistinctValuesCount(), input.getOutputRowCount()))
                    .setNullsFraction(nullsFraction)
                    // the result's average is a mix of the branch averages, so the largest does not underestimate it
                    .setAverageRowSize(valueBranchStats.stream()
                            .mapToDouble(SymbolStatsEstimate::getAverageRowSize)
                            .max()
                            .orElseThrow())
                    .build();
        }
    }

    private static SymbolStatsEstimate nullStatsEstimate()
    {
        return SymbolStatsEstimate.builder()
                .setDistinctValuesCount(0)
                .setNullsFraction(1)
                .build();
    }
}
