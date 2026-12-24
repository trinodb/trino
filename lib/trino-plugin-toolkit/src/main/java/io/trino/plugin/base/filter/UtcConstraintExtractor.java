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
package io.trino.plugin.base.filter;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.math.LongMath;
import io.airlift.slice.Slice;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.FunctionName;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.DateType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;

import java.time.Instant;
import java.time.LocalTime;
import java.time.Year;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.plugin.base.expression.ConnectorExpressions.and;
import static io.trino.plugin.base.expression.ConnectorExpressions.extractConjuncts;
import static io.trino.plugin.base.expression.ConnectorExpressions.extractDisjuncts;
import static io.trino.spi.expression.StandardFunctions.BETWEEN_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.CAST_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.IDENTICAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.NOT_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.OR_FUNCTION_NAME;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampWithTimeZoneType.MAX_SHORT_PRECISION;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static java.lang.Math.multiplyExact;
import static java.math.RoundingMode.UNNECESSARY;
import static java.time.DayOfWeek.MONDAY;
import static java.time.ZoneOffset.UTC;
import static java.time.temporal.TemporalAdjusters.previousOrSame;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

/**
 * Some expressions involving the TIMESTAMP WITH TIME ZONE type can be optimized when the time zone is known.
 * It is not possible in the engine, but can be possible in the connector if the connector follows some
 * convention regarding time zones. In some connectors, like the Delta Lake connector, or the Iceberg connector,
 * all values of TIMESTAMP WITH TIME ZONE type are represented using the UTC time zone.
 */
public final class UtcConstraintExtractor
{
    private static final FunctionName DATE_TRUNC_FUNCTION_NAME = new FunctionName("date_trunc");

    private UtcConstraintExtractor() {}

    public static ExtractionResult extractTupleDomain(Constraint constraint)
    {
        TupleDomain<ColumnHandle> result = constraint.getSummary();
        ImmutableList.Builder<ConnectorExpression> remainingExpressions = ImmutableList.builder();
        for (ConnectorExpression conjunct : extractConjuncts(constraint.getExpression())) {
            Optional<TupleDomain<ColumnHandle>> converted = toTupleDomain(conjunct, constraint.getAssignments());
            if (converted.isEmpty()) {
                remainingExpressions.add(conjunct);
            }
            else {
                result = result.intersect(converted.get());
                if (result.isNone()) {
                    return new ExtractionResult(TupleDomain.none(), Constant.TRUE);
                }
                // The domain of a comparison through date_trunc keeps the values on which truncation fails, so it
                // only prunes, and the comparison must remain to raise the failure
                if (containsDateTrunc(conjunct)) {
                    remainingExpressions.add(conjunct);
                }
            }
        }
        return new ExtractionResult(result, and(remainingExpressions.build()));
    }

    private static boolean containsDateTrunc(ConnectorExpression expression)
    {
        if (expression instanceof Call call && call.getFunctionName().equals(DATE_TRUNC_FUNCTION_NAME)) {
            return true;
        }
        return expression.getChildren().stream().anyMatch(UtcConstraintExtractor::containsDateTrunc);
    }

    private static Optional<TupleDomain<ColumnHandle>> toTupleDomain(ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        if (expression instanceof Call call) {
            if (OR_FUNCTION_NAME.equals(call.getFunctionName())) {
                return disjunctsToTupleDomain(call, assignments);
            }
            return toTupleDomain(call, assignments);
        }
        return Optional.empty();
    }

    private static Optional<TupleDomain<ColumnHandle>> disjunctsToTupleDomain(Call orCall, Map<String, ColumnHandle> assignments)
    {
        List<ConnectorExpression> disjuncts = extractDisjuncts(orCall);
        ImmutableList.Builder<TupleDomain<ColumnHandle>> tupleDomains = ImmutableList.builder();
        for (ConnectorExpression disjunct : disjuncts) {
            Optional<TupleDomain<ColumnHandle>> converted = conjunctsToTupleDomain(disjunct, assignments);
            if (converted.isEmpty()) {
                // If any disjunct can't be fully converted, we can't handle the entire OR
                return Optional.empty();
            }
            tupleDomains.add(converted.get());
        }

        return TupleDomain.strictUnion(tupleDomains.build());
    }

    private static Optional<TupleDomain<ColumnHandle>> conjunctsToTupleDomain(ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        List<ConnectorExpression> conjuncts = extractConjuncts(expression);
        TupleDomain<ColumnHandle> result = TupleDomain.all();
        for (ConnectorExpression conjunct : conjuncts) {
            Optional<TupleDomain<ColumnHandle>> converted = toTupleDomain(conjunct, assignments);
            if (converted.isEmpty()) {
                return Optional.empty();
            }
            result = result.intersect(converted.get());
            if (result.isNone()) {
                return Optional.of(TupleDomain.none());
            }
        }
        return Optional.of(result);
    }

    private static Optional<TupleDomain<ColumnHandle>> toTupleDomain(Call call, Map<String, ColumnHandle> assignments)
    {
        if (BETWEEN_FUNCTION_NAME.equals(call.getFunctionName()) && call.getArguments().size() == 3) {
            // value BETWEEN min AND max <=> value >= min AND value <= max. Decompose and reuse the
            // comparison handling below (e.g. cast / date_trunc / year unwrapping for the value).
            ConnectorExpression value = call.getArguments().get(0);
            ConnectorExpression min = call.getArguments().get(1);
            ConnectorExpression max = call.getArguments().get(2);
            Optional<TupleDomain<ColumnHandle>> low = toTupleDomain(new Call(BOOLEAN, GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, ImmutableList.of(value, min)), assignments);
            Optional<TupleDomain<ColumnHandle>> high = toTupleDomain(new Call(BOOLEAN, LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, ImmutableList.of(value, max)), assignments);
            if (low.isPresent() && high.isPresent()) {
                return Optional.of(low.get().intersect(high.get()));
            }
            return Optional.empty();
        }

        if (call.getArguments().size() == 2) {
            ConnectorExpression firstArgument = call.getArguments().get(0);
            ConnectorExpression secondArgument = call.getArguments().get(1);
            FunctionName functionName = call.getFunctionName();

            // The order of a comparison's operands is not part of the connector expression contract, so
            // normalize to <expression> <operator> <constant>. In particular, the engine canonicalizes
            // greater-than comparisons to less-than forms with flipped operands, putting the constant first.
            if (firstArgument instanceof Constant && !(secondArgument instanceof Constant)) {
                ConnectorExpression swappedArgument = firstArgument;
                firstArgument = secondArgument;
                secondArgument = swappedArgument;
                functionName = flipComparison(functionName);
            }

            if (firstArgument instanceof Call firstAsCall && firstAsCall.getFunctionName().equals(CAST_FUNCTION_NAME) &&
                    secondArgument instanceof Constant constant &&
                    // if type do no match, this cannot be a comparison function
                    firstArgument.getType().equals(secondArgument.getType())) {
                return unwrapCastInComparison(
                        functionName,
                        getOnlyElement(firstAsCall.getArguments()),
                        constant,
                        assignments);
            }

            if (firstArgument instanceof Call firstAsCall &&
                    firstAsCall.getFunctionName().equals(DATE_TRUNC_FUNCTION_NAME) && firstAsCall.getArguments().size() == 2 &&
                    firstAsCall.getArguments().get(0) instanceof Constant unit &&
                    secondArgument instanceof Constant constant &&
                    // if type do no match, this cannot be a comparison function
                    firstArgument.getType().equals(secondArgument.getType())) {
                return unwrapDateTruncInComparison(
                        functionName,
                        unit,
                        firstAsCall.getArguments().get(1),
                        constant,
                        assignments);
            }

            if (firstArgument instanceof Call firstAsCall &&
                    firstAsCall.getFunctionName().equals(new FunctionName("year")) &&
                    firstAsCall.getArguments().size() == 1 &&
                    getOnlyElement(firstAsCall.getArguments()).getType() instanceof TimestampWithTimeZoneType &&
                    secondArgument instanceof Constant constant &&
                    // if types do no match, this cannot be a comparison function
                    firstArgument.getType().equals(secondArgument.getType())) {
                return unwrapYearInTimestampTzComparison(
                        functionName,
                        getOnlyElement(firstAsCall.getArguments()),
                        constant,
                        assignments);
            }
        }

        return Optional.empty();
    }

    private static FunctionName flipComparison(FunctionName functionName)
    {
        if (functionName.equals(LESS_THAN_OPERATOR_FUNCTION_NAME)) {
            return GREATER_THAN_OPERATOR_FUNCTION_NAME;
        }
        if (functionName.equals(LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME)) {
            return GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
        }
        if (functionName.equals(GREATER_THAN_OPERATOR_FUNCTION_NAME)) {
            return LESS_THAN_OPERATOR_FUNCTION_NAME;
        }
        if (functionName.equals(GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME)) {
            return LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
        }
        // EQUAL and NOT_EQUAL are symmetric under operand swap
        return functionName;
    }

    private static Optional<TupleDomain<ColumnHandle>> unwrapCastInComparison(
            // upon invocation, we don't know if this really is a comparison
            FunctionName functionName,
            ConnectorExpression castSource,
            Constant constant,
            Map<String, ColumnHandle> assignments)
    {
        if (!(castSource instanceof Variable sourceVariable)) {
            // Engine unwraps casts through function preimages. Within a connector we can do more than
            // engine only for source columns. We cannot draw many conclusions for intermediate expressions without
            // knowing them well.
            return Optional.empty();
        }

        if (constant.getValue() == null) {
            // Comparisons with NULL should be simplified by the engine
            return Optional.empty();
        }

        ColumnHandle column = resolve(sourceVariable, assignments);
        if (sourceVariable.getType() instanceof TimestampWithTimeZoneType columnType) {
            if (constant.getType() == DateType.DATE) {
                return unwrapTimestampTzToDateCast(columnType, functionName, (long) constant.getValue())
                        .map(domain -> TupleDomain.withColumnDomains(ImmutableMap.of(column, domain)));
            }
            // TODO support timestamp constant
        }

        return Optional.empty();
    }

    private static Optional<Domain> unwrapTimestampTzToDateCast(Type columnType, FunctionName functionName, long date)
    {
        // Verify no overflow. Date values must be in integer range.
        verify(date <= Integer.MAX_VALUE, "Date value out of range: %s", date);

        // A date beyond the instants the type can represent is left to the comparison, which matches no value
        long secondsPerDay = MILLISECONDS_PER_DAY / MILLISECONDS_PER_SECOND;
        return representableBounds(columnType, date * secondsPerDay, (date + 1) * secondsPerDay)
                .flatMap(bounds -> createDomain(functionName, columnType, bounds.get(0), bounds.get(1)));
    }

    private static Optional<Domain> unwrapYearInTimestampTzComparison(FunctionName functionName, Type type, Constant constant)
    {
        checkArgument(constant.getValue() != null, "Unexpected constant: %s", constant);

        // A year whose bounds the type cannot represent is left to the comparison, which year() evaluates
        long value = (Long) constant.getValue();
        if (value < Year.MIN_VALUE || value >= Year.MAX_VALUE) {
            return Optional.empty();
        }
        ZonedDateTime periodStart = ZonedDateTime.of((int) value, 1, 1, 0, 0, 0, 0, UTC);
        ZonedDateTime periodEnd = periodStart.plusYears(1);
        return representableBounds(type, periodStart.toEpochSecond(), periodEnd.toEpochSecond())
                .flatMap(bounds -> createDomain(functionName, type, bounds.get(0), bounds.get(1)));
    }

    /// The start and end instants, in seconds, as values of the type, or empty if the type cannot represent them
    private static Optional<List<Object>> representableBounds(Type type, long startEpochSecond, long endEpochSecond)
    {
        try {
            int precision = ((TimestampWithTimeZoneType) type).getPrecision();
            if (precision <= MAX_SHORT_PRECISION) {
                return Optional.of(ImmutableList.of(
                        packDateTimeWithZone(multiplyExact(startEpochSecond, MILLISECONDS_PER_SECOND), UTC_KEY),
                        packDateTimeWithZone(multiplyExact(endEpochSecond, MILLISECONDS_PER_SECOND), UTC_KEY)));
            }
            return Optional.of(ImmutableList.of(
                    LongTimestampWithTimeZone.fromEpochSecondsAndFraction(startEpochSecond, 0, UTC_KEY),
                    LongTimestampWithTimeZone.fromEpochSecondsAndFraction(endEpochSecond, 0, UTC_KEY)));
        }
        catch (ArithmeticException | IllegalArgumentException _) {
            return Optional.empty();
        }
    }

    private static Optional<Domain> createDomain(FunctionName functionName, Type type, Object startOfDate, Object startOfNextDate)
    {
        if (functionName.equals(EQUAL_OPERATOR_FUNCTION_NAME)) {
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.range(type, startOfDate, true, startOfNextDate, false)), false));
        }
        if (functionName.equals(NOT_EQUAL_OPERATOR_FUNCTION_NAME)) {
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.lessThan(type, startOfDate), Range.greaterThanOrEqual(type, startOfNextDate)), false));
        }
        if (functionName.equals(LESS_THAN_OPERATOR_FUNCTION_NAME)) {
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.lessThan(type, startOfDate)), false));
        }
        if (functionName.equals(LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME)) {
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.lessThan(type, startOfNextDate)), false));
        }
        if (functionName.equals(GREATER_THAN_OPERATOR_FUNCTION_NAME)) {
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(type, startOfNextDate)), false));
        }
        if (functionName.equals(GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME)) {
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(type, startOfDate)), false));
        }
        if (functionName.equals(IDENTICAL_OPERATOR_FUNCTION_NAME)) {
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.range(type, startOfDate, true, startOfNextDate, false)), false));
        }

        return Optional.empty();
    }

    private static Optional<TupleDomain<ColumnHandle>> unwrapDateTruncInComparison(
            // upon invocation, we don't know if this really is a comparison
            FunctionName functionName,
            Constant unit,
            ConnectorExpression dateTruncSource,
            Constant constant,
            Map<String, ColumnHandle> assignments)
    {
        if (!(dateTruncSource instanceof Variable sourceVariable)) {
            // Engine unwraps date_trunc through function preimages. Within a connector we can do more than
            // engine only for source columns. We cannot draw many conclusions for intermediate expressions without
            // knowing them well.
            return Optional.empty();
        }

        if (unit.getValue() == null) {
            return Optional.empty();
        }

        if (constant.getValue() == null) {
            // Comparisons with NULL should be simplified by the engine
            return Optional.empty();
        }

        ColumnHandle column = resolve(sourceVariable, assignments);
        if (sourceVariable.getType() instanceof TimestampWithTimeZoneType type) {
            verify(constant.getType().equals(type), "This method should not be invoked when type mismatch (i.e. surely not a comparison)");

            // Truncation fails when the start of the unit falls below the minimum of the type. A domain on the column
            // could prune such a value before the failure, so values that close to the minimum must stay in the domain.
            return unwrapDateTruncInComparison(((Slice) unit.getValue()).toStringUtf8(), functionName, constant)
                    .map(domain -> domain.union(Domain.create(ValueSet.ofRanges(Range.lessThan(type, truncationSafeMinimum(type))), false)))
                    .map(domain -> TupleDomain.withColumnDomains(ImmutableMap.of(column, domain)));
        }

        return Optional.empty();
    }

    /// The smallest value whose truncation to any supported unit succeeds: the start of the second year of the type,
    /// since the start of every unit containing a later value is in range
    private static Object truncationSafeMinimum(TimestampWithTimeZoneType type)
    {
        // The packed representation keeps 52 bits of milliseconds, as does the long one, which shares its range
        ZonedDateTime minimum = Instant.ofEpochMilli(Long.MIN_VALUE >> 12).atZone(UTC);
        long epochMillis = ZonedDateTime.of(minimum.getYear() + 1, 1, 1, 0, 0, 0, 0, UTC).toEpochSecond() * MILLISECONDS_PER_SECOND;
        if (type.getPrecision() <= MAX_SHORT_PRECISION) {
            return packDateTimeWithZone(epochMillis, UTC_KEY);
        }
        return LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, 0, UTC_KEY);
    }

    private static Optional<Domain> unwrapDateTruncInComparison(String unit, FunctionName functionName, Constant constant)
    {
        Type type = constant.getType();
        checkArgument(constant.getValue() != null, "Unexpected constant: %s", constant);

        ZonedDateTime dateTime;
        int precision = ((TimestampWithTimeZoneType) type).getPrecision();
        if (precision <= MAX_SHORT_PRECISION) {
            // Normalized to UTC because for comparisons the zone is irrelevant
            dateTime = Instant.ofEpochMilli(unpackMillisUtc((long) constant.getValue()))
                    .atZone(UTC);
        }
        else {
            if (precision > 9) {
                return Optional.empty();
            }
            // Normalized to UTC because for comparisons the zone is irrelevant
            dateTime = Instant.ofEpochMilli(((LongTimestampWithTimeZone) constant.getValue()).getEpochMillis())
                    .plusNanos(LongMath.divide(((LongTimestampWithTimeZone) constant.getValue()).getPicosOfMilli(), PICOSECONDS_PER_NANOSECOND, UNNECESSARY))
                    .atZone(UTC);
        }

        ZonedDateTime periodStart;
        ZonedDateTime nextPeriodStart;
        switch (unit.toLowerCase(ENGLISH)) {
            case "hour" -> {
                periodStart = ZonedDateTime.of(dateTime.toLocalDate(), LocalTime.of(dateTime.getHour(), 0), UTC);
                nextPeriodStart = periodStart.plusHours(1);
            }
            case "day" -> {
                periodStart = dateTime.toLocalDate().atStartOfDay().atZone(UTC);
                nextPeriodStart = periodStart.plusDays(1);
            }
            case "week" -> {
                periodStart = dateTime.toLocalDate().with(previousOrSame(MONDAY)).atStartOfDay().atZone(UTC);
                nextPeriodStart = periodStart.plusWeeks(1);
            }
            case "month" -> {
                periodStart = dateTime.toLocalDate().withDayOfMonth(1).atStartOfDay().atZone(UTC);
                nextPeriodStart = periodStart.plusMonths(1);
            }
            case "quarter" -> {
                int firstMonthOfQuarter = ((dateTime.getMonthValue() - 1) / 3) * 3 + 1;
                periodStart = dateTime.toLocalDate().withMonth(firstMonthOfQuarter).withDayOfMonth(1).atStartOfDay().atZone(UTC);
                nextPeriodStart = periodStart.plusMonths(3);
            }
            case "year" -> {
                periodStart = dateTime.toLocalDate().withMonth(1).withDayOfMonth(1).atStartOfDay().atZone(UTC);
                nextPeriodStart = periodStart.plusYears(1);
            }
            default -> {
                return Optional.empty();
            }
        }
        boolean constantAtPeriodStart = dateTime.equals(periodStart);

        Object start;
        Object end;
        if (precision <= MAX_SHORT_PRECISION) {
            start = packDateTimeWithZone(periodStart.toEpochSecond() * MILLISECONDS_PER_SECOND, UTC_KEY);
            end = packDateTimeWithZone(nextPeriodStart.toEpochSecond() * MILLISECONDS_PER_SECOND, UTC_KEY);
        }
        else {
            start = LongTimestampWithTimeZone.fromEpochSecondsAndFraction(periodStart.toEpochSecond(), 0, UTC_KEY);
            end = LongTimestampWithTimeZone.fromEpochSecondsAndFraction(nextPeriodStart.toEpochSecond(), 0, UTC_KEY);
        }

        if (functionName.equals(EQUAL_OPERATOR_FUNCTION_NAME)) {
            if (!constantAtPeriodStart) {
                return Optional.of(Domain.none(type));
            }
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.range(type, start, true, end, false)), false));
        }
        if (functionName.equals(NOT_EQUAL_OPERATOR_FUNCTION_NAME)) {
            if (!constantAtPeriodStart) {
                return Optional.of(Domain.notNull(type));
            }
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.lessThan(type, start), Range.greaterThanOrEqual(type, end)), false));
        }
        if (functionName.equals(IDENTICAL_OPERATOR_FUNCTION_NAME)) {
            if (!constantAtPeriodStart) {
                return Optional.of(Domain.none(type));
            }
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.range(type, start, true, end, false)), false));
        }
        if (functionName.equals(LESS_THAN_OPERATOR_FUNCTION_NAME)) {
            if (constantAtPeriodStart) {
                return Optional.of(Domain.create(ValueSet.ofRanges(Range.lessThan(type, start)), false));
            }
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.lessThan(type, end)), false));
        }
        if (functionName.equals(LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME)) {
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.lessThan(type, end)), false));
        }
        if (functionName.equals(GREATER_THAN_OPERATOR_FUNCTION_NAME)) {
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(type, end)), false));
        }
        if (functionName.equals(GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME)) {
            if (constantAtPeriodStart) {
                return Optional.of(Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(type, start)), false));
            }
            return Optional.of(Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(type, end)), false));
        }
        return Optional.empty();
    }

    private static Optional<TupleDomain<ColumnHandle>> unwrapYearInTimestampTzComparison(
            // upon invocation, we don't know if this really is a comparison
            FunctionName functionName,
            ConnectorExpression yearSource,
            Constant constant,
            Map<String, ColumnHandle> assignments)
    {
        if (!(yearSource instanceof Variable sourceVariable)) {
            // Engine unwraps year through function preimages. Within a connector we can do more than
            // engine only for source columns. We cannot draw many conclusions for intermediate expressions without
            // knowing them well.
            return Optional.empty();
        }

        if (constant.getValue() == null) {
            // Comparisons with NULL should be simplified by the engine
            return Optional.empty();
        }

        ColumnHandle column = resolve(sourceVariable, assignments);
        if (sourceVariable.getType() instanceof TimestampWithTimeZoneType type) {
            return unwrapYearInTimestampTzComparison(functionName, type, constant)
                    .map(domain -> TupleDomain.withColumnDomains(ImmutableMap.of(column, domain)));
        }

        return Optional.empty();
    }

    private static ColumnHandle resolve(Variable variable, Map<String, ColumnHandle> assignments)
    {
        ColumnHandle columnHandle = assignments.get(variable.getName());
        checkArgument(columnHandle != null, "No assignment for %s", variable);
        return columnHandle;
    }

    public record ExtractionResult(TupleDomain<ColumnHandle> tupleDomain, ConnectorExpression remainingExpression)
    {
        public ExtractionResult
        {
            requireNonNull(tupleDomain, "tupleDomain is null");
            requireNonNull(remainingExpression, "remainingExpression is null");
        }
    }
}
