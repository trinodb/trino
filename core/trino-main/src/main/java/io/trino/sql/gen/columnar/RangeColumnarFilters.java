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
package io.trino.sql.gen.columnar;

import io.trino.operator.project.InputChannels;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Reference;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * Builds hand-written filters for the conjunction of comparisons between one column of a
 * fixed-width numeric type and constants, such as {@code x >= 5}, {@code x BETWEEN 1 AND 9}
 * or {@code x <> 0}. They replace the generated filter, which reads every position through the
 * block and type interfaces, with a loop over the raw values (see {@link LongRangeColumnarFilter}
 * and {@link DoubleRangeColumnarFilter}). These comparisons cannot fail, so they can be
 * evaluated together.
 */
public final class RangeColumnarFilters
{
    private RangeColumnarFilters() {}

    /**
     * Returns the column compared by the conjuncts, if every conjunct is a comparison between the
     * same column of a supported type and a non-null constant of that type, and only a single
     * conjunct is a {@code <>} comparison, which is then the only conjunct.
     */
    public static Optional<Reference> getRangeReference(List<Expression> conjuncts)
    {
        checkArgument(!conjuncts.isEmpty(), "conjuncts is empty");
        Reference reference = null;
        for (Expression conjunct : conjuncts) {
            Optional<Term> term = toTerm(conjunct);
            if (term.isEmpty() || (reference != null && !reference.equals(term.get().reference()))) {
                return Optional.empty();
            }
            if (term.get().operator() == NOT_EQUAL && conjuncts.size() > 1) {
                return Optional.empty();
            }
            reference = term.get().reference();
        }
        return Optional.of(reference);
    }

    /**
     * Returns the factory of the filter for the conjuncts, given the input channels of the filter,
     * or empty when {@link #getRangeReference} does not accept the conjuncts.
     */
    public static Optional<Function<InputChannels, ColumnarFilter>> createRangeFilter(List<Expression> conjuncts)
    {
        Optional<Reference> reference = getRangeReference(conjuncts);
        if (reference.isEmpty()) {
            return Optional.empty();
        }
        List<Term> terms = conjuncts.stream()
                .map(conjunct -> toTerm(conjunct).orElseThrow())
                .toList();
        Type type = reference.get().type();
        if (type.equals(DOUBLE) || type.equals(REAL)) {
            return Optional.of(createDoubleRangeFilter(type, terms));
        }
        return Optional.of(createLongRangeFilter(type, terms));
    }

    private static Function<InputChannels, ColumnarFilter> createLongRangeFilter(Type type, List<Term> terms)
    {
        if (terms.getFirst().operator() == NOT_EQUAL) {
            // every value other than the constant, wrapping around: [constant + 1, constant - 1]
            long value = (long) terms.getFirst().value();
            return inputChannels -> new LongRangeColumnarFilter(inputChannels, type, value + 1, -2L);
        }
        long low = Long.MIN_VALUE;
        long high = Long.MAX_VALUE;
        for (Term term : terms) {
            long value = (long) term.value();
            switch (term.operator()) {
                case EQUAL -> {
                    low = max(low, value);
                    high = min(high, value);
                }
                case LESS_THAN -> {
                    if (value == Long.MIN_VALUE) {
                        return SelectNoneColumnarFilter::new;
                    }
                    high = min(high, value - 1);
                }
                case LESS_THAN_OR_EQUAL -> high = min(high, value);
                case GREATER_THAN -> {
                    if (value == Long.MAX_VALUE) {
                        return SelectNoneColumnarFilter::new;
                    }
                    low = max(low, value + 1);
                }
                case GREATER_THAN_OR_EQUAL -> low = max(low, value);
                default -> throw new IllegalArgumentException("Unsupported operator: " + term.operator());
            }
        }
        if (low > high) {
            return SelectNoneColumnarFilter::new;
        }
        long rangeLow = low;
        long span = high - low;
        return inputChannels -> new LongRangeColumnarFilter(inputChannels, type, rangeLow, span);
    }

    private static Function<InputChannels, ColumnarFilter> createDoubleRangeFilter(Type type, List<Term> terms)
    {
        if (terms.getFirst().operator() == NOT_EQUAL) {
            double value = doubleValue(type, terms.getFirst().value());
            return inputChannels -> new DoubleRangeColumnarFilter(inputChannels, type, value, true, value, true, true);
        }
        // NaN is not in any range, as no comparison with it is true
        double low = Double.NEGATIVE_INFINITY;
        boolean lowInclusive = true;
        double high = Double.POSITIVE_INFINITY;
        boolean highInclusive = true;
        for (Term term : terms) {
            double value = doubleValue(type, term.value());
            if (Double.isNaN(value)) {
                return SelectNoneColumnarFilter::new;
            }
            ComparisonOperator operator = term.operator();
            boolean inclusive = switch (operator) {
                case EQUAL, LESS_THAN_OR_EQUAL, GREATER_THAN_OR_EQUAL -> true;
                case LESS_THAN, GREATER_THAN -> false;
                default -> throw new IllegalArgumentException("Unsupported operator: " + operator);
            };
            if (operator == ComparisonOperator.EQUAL || operator == ComparisonOperator.GREATER_THAN || operator == ComparisonOperator.GREATER_THAN_OR_EQUAL) {
                if (value > low || (value == low && !inclusive)) {
                    low = value;
                    lowInclusive = inclusive;
                }
            }
            if (operator == ComparisonOperator.EQUAL || operator == ComparisonOperator.LESS_THAN || operator == ComparisonOperator.LESS_THAN_OR_EQUAL) {
                if (value < high || (value == high && !inclusive)) {
                    high = value;
                    highInclusive = inclusive;
                }
            }
        }
        double rangeLow = low;
        boolean rangeLowInclusive = lowInclusive;
        double rangeHigh = high;
        boolean rangeHighInclusive = highInclusive;
        return inputChannels -> new DoubleRangeColumnarFilter(inputChannels, type, rangeLow, rangeLowInclusive, rangeHigh, rangeHighInclusive, false);
    }

    private static double doubleValue(Type type, Object value)
    {
        if (type.equals(REAL)) {
            return intBitsToFloat((int) (long) value);
        }
        return (double) value;
    }

    // the comparison as "reference operator value"
    private record Term(Reference reference, ComparisonOperator operator, Object value)
    {
        Term
        {
            requireNonNull(reference, "reference is null");
            requireNonNull(operator, "operator is null");
            requireNonNull(value, "value is null");
        }
    }

    private static Optional<Term> toTerm(Expression expression)
    {
        Comparison comparison = matchComparison(expression);
        if (comparison == null) {
            return Optional.empty();
        }
        ComparisonOperator operator = comparison.operator();
        if (operator == ComparisonOperator.IDENTICAL) {
            return Optional.empty();
        }
        if (comparison.left() instanceof Reference reference && comparison.right() instanceof Constant constant) {
            return toTerm(reference, operator, constant);
        }
        if (comparison.left() instanceof Constant constant && comparison.right() instanceof Reference reference) {
            return toTerm(reference, operator.flip(), constant);
        }
        return Optional.empty();
    }

    private static Optional<Term> toTerm(Reference reference, ComparisonOperator operator, Constant constant)
    {
        Type type = reference.type();
        if (!isSupportedType(type) || !constant.type().equals(type) || constant.value() == null) {
            return Optional.empty();
        }
        Class<?> expectedValueClass = type.equals(DOUBLE) ? Double.class : Long.class;
        if (!expectedValueClass.isInstance(constant.value())) {
            return Optional.empty();
        }
        return Optional.of(new Term(reference, operator, constant.value()));
    }

    private static boolean isSupportedType(Type type)
    {
        return type.equals(BIGINT)
                || type.equals(INTEGER)
                || type.equals(SMALLINT)
                || type.equals(TINYINT)
                || type.equals(DATE)
                || type.equals(DOUBLE)
                || type.equals(REAL)
                || (type instanceof DecimalType decimalType && decimalType.isShort())
                || (type instanceof TimestampType timestampType && timestampType.isShort());
    }

    private record SelectNoneColumnarFilter(InputChannels inputChannels)
            implements ColumnarFilter
    {
        @Override
        public int filterPositionsRange(ConnectorSession session, int[] outputPositions, int offset, int size, SourcePage loadedPage)
        {
            return 0;
        }

        @Override
        public int filterPositionsList(ConnectorSession session, int[] outputPositions, int[] activePositions, int offset, int size, SourcePage loadedPage)
        {
            return 0;
        }

        @Override
        public InputChannels getInputChannels()
        {
            return inputChannels;
        }
    }
}
