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
package io.trino.plugin.salesforce;

import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.trino.plugin.salesforce.SalesforceTableHandle.Sort;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.Range;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static java.time.ZoneOffset.UTC;
import static java.util.stream.Collectors.joining;

/// Translates what was pushed down into a table handle to SOQL.
///
/// Field and object names are validated identifiers, and every value is rendered as a SOQL literal
/// of its own type, so no text from a query reaches the SOQL unescaped.
public final class SalesforceQueryBuilder
{
    public enum PredicateSupport
    {
        /// Not sent to Salesforce
        NONE,
        /// Equality only. Salesforce compares text case-insensitively, so it returns a superset
        /// of the matching records and Trino has to apply the predicate again
        EQUALITY_SUPERSET,
        /// Equality and ranges, with the semantics of Trino
        EXACT,
    }

    static final String ROW_COUNT_ALIAS = "trino_row_count";

    private static final int MAX_RANGES = 100;
    private static final DateTimeFormatter DATE_TIME = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(UTC);
    private static final DateTimeFormatter DATE_TIME_SECONDS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss'Z'").withZone(UTC);
    // Dates that Salesforce accepts in a query
    private static final long MIN_EPOCH_DAY = LocalDate.of(1700, 1, 1).toEpochDay();
    private static final long MAX_EPOCH_DAY = LocalDate.of(4000, 12, 31).toEpochDay();
    private static final long MILLISECONDS_PER_DAY = 86_400_000;
    // The largest number that Salesforce accepts in a filter on a number field
    private static final double MAX_NUMBER = 1e24;
    private static final Pattern RECORD_ID = Pattern.compile("[A-Za-z0-9]{15}(?:[A-Za-z0-9]{3})?");
    private static final Set<String> EQUALITY_FIELD_TYPES = ImmutableSet.of("id", "reference", "string", "picklist", "combobox", "email", "phone", "url");

    private SalesforceQueryBuilder() {}

    public static String buildQuery(SalesforceTableHandle table, List<SalesforceColumnHandle> columns)
    {
        StringBuilder soql = new StringBuilder("SELECT ");
        if (!columns.isEmpty()) {
            soql.append(columns.stream()
                    .map(column -> column.aggregate().map(aggregate -> aggregate + " " + column.name()).orElse(column.name()))
                    .collect(joining(", ")));
        }
        else if (table.groupBy().isPresent()) {
            // only the number of result rows is needed
            soql.append("COUNT(Id) ").append(ROW_COUNT_ALIAS);
        }
        else {
            soql.append("Id");
        }
        soql.append(" FROM ").append(table.objectName());
        appendWhere(soql, table);
        table.groupBy().filter(fields -> !fields.isEmpty()).ifPresent(fields -> soql.append(" GROUP BY ").append(String.join(", ", fields)));
        if (!table.sort().isEmpty()) {
            soql.append(" ORDER BY ").append(table.sort().stream().map(SalesforceQueryBuilder::formatSort).collect(joining(", ")));
        }
        table.limit().ifPresent(limit -> soql.append(" LIMIT ").append(limit));
        return soql.toString();
    }

    /// A query for the number of records a scan of the table reads
    public static String buildCountQuery(SalesforceTableHandle table)
    {
        StringBuilder soql = new StringBuilder("SELECT COUNT() FROM ").append(table.objectName());
        appendWhere(soql, table);
        return soql.toString();
    }

    static String describe(SalesforceTableHandle table)
    {
        StringBuilder text = new StringBuilder(table.objectName());
        if (table.constraint().isNone()) {
            return text.append(" WHERE false").toString();
        }
        appendWhere(text, table);
        table.groupBy().ifPresent(fields -> text.append(" GROUP BY ").append(fields));
        if (!table.sort().isEmpty()) {
            text.append(" ORDER BY ").append(table.sort().stream().map(SalesforceQueryBuilder::formatSort).collect(toImmutableList()));
        }
        table.limit().ifPresent(limit -> text.append(" LIMIT ").append(limit));
        return text.toString();
    }

    private static void appendWhere(StringBuilder soql, SalesforceTableHandle table)
    {
        Map<ColumnHandle, Domain> domains = table.constraint().getDomains().orElseThrow(() -> new IllegalArgumentException("constraint is NONE"));
        List<String> predicates = domains.entrySet().stream()
                .map(entry -> Map.entry((SalesforceColumnHandle) entry.getKey(), entry.getValue()))
                .sorted(Comparator.comparing(entry -> entry.getKey().name()))
                .map(entry -> toPredicate(entry.getKey(), entry.getValue())
                        .orElseThrow(() -> new IllegalArgumentException("Constraint on %s cannot be translated to SOQL".formatted(entry.getKey().name()))))
                .collect(toImmutableList());
        if (!predicates.isEmpty()) {
            soql.append(" WHERE ").append(String.join(" AND ", predicates));
        }
    }

    private static String formatSort(Sort sort)
    {
        return "%s %s NULLS %s".formatted(sort.field(), sort.ascending() ? "ASC" : "DESC", sort.nullsFirst() ? "FIRST" : "LAST");
    }

    public static PredicateSupport predicateSupport(SalesforceColumnHandle column)
    {
        if (!column.filterable() || column.aggregate().isPresent()) {
            return PredicateSupport.NONE;
        }
        Type type = column.type();
        if (type == BOOLEAN || isOrderedExactly(type)) {
            return PredicateSupport.EXACT;
        }
        if (type instanceof VarcharType && EQUALITY_FIELD_TYPES.contains(column.fieldType())) {
            return PredicateSupport.EQUALITY_SUPERSET;
        }
        return PredicateSupport.NONE;
    }

    /// Whether Salesforce orders the values of the type as Trino does.
    /// Text is not: Salesforce sorts it by the locale of the user, mostly ignoring case.
    public static boolean isOrderedExactly(Type type)
    {
        return type == INTEGER || type == BIGINT || type == DOUBLE || type == DATE || type == TIMESTAMP_TZ_MILLIS;
    }

    /// @return the SOQL condition for the domain, or empty when SOQL cannot express it
    public static Optional<String> toPredicate(SalesforceColumnHandle column, Domain domain)
    {
        PredicateSupport support = predicateSupport(column);
        if (support == PredicateSupport.NONE || domain.isAll()) {
            return Optional.empty();
        }
        String field = column.name();
        if (column.type() == BOOLEAN) {
            // Salesforce rejects a range of a checkbox, which is what NOT makes of a condition.
            // A checkbox is never null, and Salesforce reads a comparison of one with null as a comparison with false
            boolean includesTrue = domain.getValues().containsValue(true);
            if (domain.isNullAllowed() || includesTrue == domain.getValues().containsValue(false)) {
                return Optional.empty();
            }
            return Optional.of("%s = %s".formatted(field, includesTrue));
        }
        if (domain.isOnlyNull()) {
            return Optional.of(field + " = null");
        }
        if (domain.getValues().isAll()) {
            return Optional.of(field + " != null");
        }
        if (domain.getValues() instanceof FloatingPointValueSet floatingPoint && floatingPoint.isAllOrderedValues()) {
            // every number. Salesforce has no NaN
            return Optional.of(field + " != null").filter(_ -> !domain.isNullAllowed());
        }

        // Salesforce has no NaN, so only the ordered values of a floating point domain matter
        List<Range> ranges = FloatingPointValueSet.orderedRanges(domain.getValues());
        if (ranges.size() > MAX_RANGES) {
            return Optional.empty();
        }
        List<String> values = new ArrayList<>();
        List<String> conditions = new ArrayList<>();
        for (Range range : ranges) {
            if (range.isSingleValue()) {
                Optional<String> literal = toLiteral(column, range.getSingleValue());
                if (literal.isEmpty()) {
                    return Optional.empty();
                }
                values.add(literal.get());
                continue;
            }
            if (support != PredicateSupport.EXACT) {
                return Optional.empty();
            }
            if (range.isAll()) {
                conditions.add(field + " != null");
                continue;
            }
            // Comparing with < or > never matches null in SOQL, as in SQL
            List<String> bounds = new ArrayList<>();
            if (!range.isLowUnbounded()) {
                Optional<String> literal = toLiteral(column, range.getLowBoundedValue());
                if (literal.isEmpty()) {
                    return Optional.empty();
                }
                bounds.add("%s %s %s".formatted(field, range.isLowInclusive() ? ">=" : ">", literal.get()));
            }
            if (!range.isHighUnbounded()) {
                Optional<String> literal = toLiteral(column, range.getHighBoundedValue());
                if (literal.isEmpty()) {
                    return Optional.empty();
                }
                bounds.add("%s %s %s".formatted(field, range.isHighInclusive() ? "<=" : "<", literal.get()));
            }
            conditions.add(bounds.size() == 1 ? bounds.getFirst() : "(" + String.join(" AND ", bounds) + ")");
        }
        if (values.size() == 1) {
            conditions.add("%s = %s".formatted(field, values.getFirst()));
        }
        else if (column.type() instanceof VarcharType && !values.isEmpty()) {
            conditions.add("%s IN (%s)".formatted(field, String.join(", ", values)));
        }
        else {
            // IN is documented for text only
            values.forEach(value -> conditions.add("%s = %s".formatted(field, value)));
        }
        if (domain.isNullAllowed()) {
            conditions.add(field + " = null");
        }
        if (conditions.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(conditions.size() == 1 ? conditions.getFirst() : "(" + String.join(" OR ", conditions) + ")");
    }

    /// @return the SOQL literal, or empty when Salesforce would reject the query because of it
    private static Optional<String> toLiteral(SalesforceColumnHandle column, Object value)
    {
        Type type = column.type();
        if (type == INTEGER || type == BIGINT) {
            // Salesforce reads the digits as an int without their sign, even for a field of type long
            long number = (long) value;
            if (number < -Integer.MAX_VALUE || number > Integer.MAX_VALUE) {
                return Optional.empty();
            }
            return Optional.of(Long.toString(number));
        }
        if (type == DOUBLE) {
            double number = (double) value;
            // also false for NaN
            if (!(Math.abs(number) < MAX_NUMBER)) {
                return Optional.empty();
            }
            // Without a decimal point, Salesforce rejects a number above the range of an int
            BigDecimal decimal = BigDecimal.valueOf(number);
            return Optional.of(decimal.setScale(Math.max(decimal.scale(), 1)).toPlainString());
        }
        if (type == DATE) {
            long epochDay = (long) value;
            if (epochDay < MIN_EPOCH_DAY || epochDay > MAX_EPOCH_DAY) {
                return Optional.empty();
            }
            return Optional.of(LocalDate.ofEpochDay(epochDay).toString());
        }
        if (type == TIMESTAMP_TZ_MILLIS) {
            long millis = unpackMillisUtc((long) value);
            if (millis < MIN_EPOCH_DAY * MILLISECONDS_PER_DAY || millis > MAX_EPOCH_DAY * MILLISECONDS_PER_DAY) {
                return Optional.empty();
            }
            // The documented format has no fraction of a second, which only few fields hold
            if (millis % 1000 == 0) {
                return Optional.of(DATE_TIME_SECONDS.format(Instant.ofEpochMilli(millis)));
            }
            return Optional.of(DATE_TIME.format(Instant.ofEpochMilli(millis)));
        }
        if (type instanceof VarcharType) {
            String text = ((Slice) value).toStringUtf8();
            // Salesforce rejects a query that compares an ID with text that cannot be one
            if ((column.fieldType().equals("id") || column.fieldType().equals("reference")) && !RECORD_ID.matcher(text).matches()) {
                return Optional.empty();
            }
            return quote(text);
        }
        return Optional.empty();
    }

    /// @return the SOQL string literal, or empty when the text has a character that SOQL has no escape for
    static Optional<String> quote(String text)
    {
        StringBuilder literal = new StringBuilder("'");
        for (int i = 0; i < text.length(); i++) {
            char character = text.charAt(i);
            switch (character) {
                case '\\' -> literal.append("\\\\");
                case '\'' -> literal.append("\\'");
                case '\n' -> literal.append("\\n");
                case '\r' -> literal.append("\\r");
                case '\t' -> literal.append("\\t");
                default -> {
                    if (Character.isISOControl(character)) {
                        return Optional.empty();
                    }
                    literal.append(character);
                }
            }
        }
        return Optional.of(literal.append("'").toString());
    }

    static List<String> fieldNames(List<SalesforceColumnHandle> columns)
    {
        return columns.stream().map(SalesforceColumnHandle::name).collect(toImmutableList());
    }
}
