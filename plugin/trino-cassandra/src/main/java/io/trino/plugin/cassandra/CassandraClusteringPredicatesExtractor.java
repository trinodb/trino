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
package io.trino.plugin.cassandra;

import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.plugin.cassandra.util.CassandraCqlUtils;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;

import java.util.List;
import java.util.Set;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.plugin.cassandra.CassandraTypeManager.floatingPointZero;
import static io.trino.plugin.cassandra.CassandraTypeManager.isCqlLiteralSupported;
import static io.trino.plugin.cassandra.CassandraTypeManager.isFloatingPointZero;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;

public class CassandraClusteringPredicatesExtractor
{
    private final CassandraTypeManager cassandraTypeManager;
    private final ClusteringPushDownResult clusteringPushDownResult;
    private final TupleDomain<ColumnHandle> predicates;

    public CassandraClusteringPredicatesExtractor(CassandraTypeManager cassandraTypeManager, List<CassandraColumnHandle> clusteringColumns, TupleDomain<ColumnHandle> predicates)
    {
        this.cassandraTypeManager = requireNonNull(cassandraTypeManager, "cassandraTypeManager is null");
        this.predicates = requireNonNull(predicates, "predicates is null");
        this.clusteringPushDownResult = getClusteringKeysSet(clusteringColumns, predicates);
    }

    public String getClusteringKeyPredicates()
    {
        return clusteringPushDownResult.domainQuery();
    }

    public TupleDomain<ColumnHandle> getUnenforcedConstraints()
    {
        return predicates.filter((columnHandle, _) -> !clusteringPushDownResult.hasBeenFullyPushed(columnHandle));
    }

    private ClusteringPushDownResult getClusteringKeysSet(List<CassandraColumnHandle> clusteringColumns, TupleDomain<ColumnHandle> predicates)
    {
        ImmutableSet.Builder<ColumnHandle> fullyPushedColumnPredicates = ImmutableSet.builder();
        ImmutableList.Builder<String> clusteringColumnSql = ImmutableList.builder();
        for (CassandraColumnHandle columnHandle : clusteringColumns) {
            Domain domain = predicates.getDomains().get().get(columnHandle);
            if (domain == null) {
                break;
            }
            if (!isCqlLiteralSupported(columnHandle.cassandraType())) {
                break;
            }
            if (domain.isNullAllowed() || (domain.getValues() instanceof FloatingPointValueSet floatingPoint &&
                    (floatingPoint.isNaNAllowed() || floatingPoint.isAllOrderedValues()))) {
                break;
            }

            String predicateString = domain.getValues().getValuesProcessor().transform(
                    ranges -> {
                        if (ranges.getRangeCount() == 1) {
                            Range range = getOnlyElement(ranges.getOrderedRanges());
                            String predicate = translateRangeIntoCql(columnHandle, range);
                            if (predicate != null && (!(domain.getValues() instanceof FloatingPointValueSet) || (!range.isLowUnbounded() && !range.isHighUnbounded()))) {
                                fullyPushedColumnPredicates.add(columnHandle);
                            }
                            return predicate;
                        }
                        if (ranges.getOrderedRanges().stream().allMatch(Range::isSingleValue)) {
                            String inValues = ranges.getOrderedRanges().stream()
                                    .flatMap(range -> toCqlLiterals(columnHandle, range.getSingleValue()).stream())
                                    .collect(joining(","));
                            fullyPushedColumnPredicates.add(columnHandle);
                            return CassandraCqlUtils.validColumnName(columnHandle.name()) + " IN (" + inValues + ")";
                        }
                        return translateRangeIntoCql(columnHandle, ranges.getSpan());
                    },
                    discreteValues -> {
                        if (discreteValues.isInclusive()) {
                            if (discreteValues.getValuesCount() == 0) {
                                return null;
                            }
                            if (discreteValues.getValuesCount() == 1) {
                                fullyPushedColumnPredicates.add(columnHandle);
                                return format(
                                        "%s = %s",
                                        CassandraCqlUtils.validColumnName(columnHandle.name()),
                                        toCqlLiteral(columnHandle, getOnlyElement(discreteValues.getValues())));
                            }

                            String inValues = discreteValues.getValues().stream()
                                    .map(value -> cassandraTypeManager.toCqlLiteral(columnHandle.cassandraType(), value))
                                    .collect(joining(","));
                            fullyPushedColumnPredicates.add(columnHandle);
                            return CassandraCqlUtils.validColumnName(columnHandle.name()) + " IN (" + inValues + " )";
                        }
                        return null;
                    },
                    _ -> null);

            if (predicateString == null) {
                break;
            }
            clusteringColumnSql.add(predicateString);
            // Check for last clustering column should only be restricted by range condition
            if (predicateString.contains(">") || predicateString.contains("<")) {
                break;
            }
        }
        List<String> clusteringColumnPredicates = clusteringColumnSql.build();

        return new ClusteringPushDownResult(fullyPushedColumnPredicates.build(), Joiner.on(" AND ").join(clusteringColumnPredicates));
    }

    private String toCqlLiteral(CassandraColumnHandle columnHandle, Object value)
    {
        return cassandraTypeManager.toCqlLiteral(columnHandle.cassandraType(), value);
    }

    private List<String> toCqlLiterals(CassandraColumnHandle columnHandle, Object value)
    {
        CassandraType type = columnHandle.cassandraType();
        if (isFloatingPointZero(type, value)) {
            return ImmutableList.of(
                    toCqlLiteral(columnHandle, floatingPointZero(type, true)),
                    toCqlLiteral(columnHandle, floatingPointZero(type, false)));
        }
        return ImmutableList.of(toCqlLiteral(columnHandle, value));
    }

    private static Object withZeroSign(CassandraColumnHandle columnHandle, Object value, boolean negative)
    {
        CassandraType type = columnHandle.cassandraType();
        return isFloatingPointZero(type, value) ? floatingPointZero(type, negative) : value;
    }

    private String translateRangeIntoCql(CassandraColumnHandle columnHandle, Range range)
    {
        if (range.isAll()) {
            return null;
        }
        if (range.isSingleValue()) {
            List<String> literals = toCqlLiterals(columnHandle, range.getSingleValue());
            if (literals.size() > 1) {
                return format("%s IN (%s)", CassandraCqlUtils.validColumnName(columnHandle.name()), String.join(",", literals));
            }
            return format(
                    "%s = %s",
                    CassandraCqlUtils.validColumnName(columnHandle.name()),
                    getOnlyElement(literals));
        }

        if (!isOrderedLikeTrino(columnHandle.cassandraType().kind())) {
            return null;
        }

        String lowerBoundPredicate = null;
        String upperBoundPredicate = null;
        if (!range.isLowUnbounded()) {
            String lowBound = toCqlLiteral(columnHandle, withZeroSign(columnHandle, range.getLowBoundedValue(), range.isLowInclusive()));
            lowerBoundPredicate = format(
                    "%s %s %s",
                    CassandraCqlUtils.validColumnName(columnHandle.name()),
                    range.isLowInclusive() ? ">=" : ">",
                    lowBound);
        }
        if (!range.isHighUnbounded()) {
            String highBound = toCqlLiteral(columnHandle, withZeroSign(columnHandle, range.getHighBoundedValue(), !range.isHighInclusive()));
            upperBoundPredicate = format(
                    "%s %s %s",
                    CassandraCqlUtils.validColumnName(columnHandle.name()),
                    range.isHighInclusive() ? "<=" : "<",
                    highBound);
        }
        if (lowerBoundPredicate != null && upperBoundPredicate != null) {
            return format("%s AND %s ", lowerBoundPredicate, upperBoundPredicate);
        }
        if (lowerBoundPredicate != null) {
            return lowerBoundPredicate;
        }
        return upperBoundPredicate;
    }

    private static boolean isOrderedLikeTrino(CassandraType.Kind kind)
    {
        return switch (kind) {
            // Cassandra orders UUIDs by version and time, and IPv4 addresses among IPv6 addresses by their 4 bytes.
            // Trino reads VARINT as VARCHAR.
            case UUID, TIMEUUID, INET, VARINT -> false;
            default -> true;
        };
    }

    private record ClusteringPushDownResult(Set<ColumnHandle> fullyPushedColumnPredicates, String domainQuery)
    {
        private ClusteringPushDownResult
        {
            fullyPushedColumnPredicates = ImmutableSet.copyOf(requireNonNull(fullyPushedColumnPredicates, "fullyPushedColumnPredicates is null"));
            requireNonNull(domainQuery);
        }

        public boolean hasBeenFullyPushed(ColumnHandle column)
        {
            return fullyPushedColumnPredicates.contains(column);
        }
    }
}
