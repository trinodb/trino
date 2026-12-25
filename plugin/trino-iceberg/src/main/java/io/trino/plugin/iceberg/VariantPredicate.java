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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.groupingBy;

/// A condition on a field of a variant column, such as `CAST(v['a'] AS BIGINT) = 5`.
///
/// @param column the top-level variant column, with all fields
/// @param domain the values of the field after a cast to the type of the domain
public record VariantPredicate(IcebergColumnHandle column, VariantPath path, Domain domain)
{
    private static final List<Type> INTEGER_TYPES = ImmutableList.of(TINYINT, SMALLINT, INTEGER, BIGINT);

    public VariantPredicate
    {
        requireNonNull(column, "column is null");
        requireNonNull(path, "path is null");
        requireNonNull(domain, "domain is null");
        checkArgument(column.getVariantPaths().isEmpty(), "column has variant paths");
        checkArgument(!domain.isNullAllowed(), "domain allows null");
    }

    /// Combines the conditions that have the same cast of the same field.
    static Set<VariantPredicate> intersect(Collection<VariantPredicate> predicates)
    {
        record Field(IcebergColumnHandle column, VariantPath path, Type type) {}

        return predicates.stream()
                .collect(groupingBy(predicate -> new Field(predicate.column, predicate.path, predicate.domain.getType())))
                .values().stream()
                .map(sameField -> new VariantPredicate(
                        sameField.getFirst().column,
                        sameField.getFirst().path,
                        sameField.stream()
                                .map(VariantPredicate::domain)
                                .reduce(Domain::intersect)
                                .orElseThrow()))
                .collect(toImmutableSet());
    }

    /// Returns the values that match in a column of the field that has the given type. This is empty if the cast from the type of the
    /// column can fail or change the order of the values.
    Optional<Domain> toColumnDomain(Type columnType)
    {
        if (columnType.equals(domain.getType())) {
            return Optional.of(domain);
        }
        int columnIndex = INTEGER_TYPES.indexOf(columnType);
        int domainIndex = INTEGER_TYPES.indexOf(domain.getType());
        if (columnIndex < 0 || domainIndex < 0 || columnIndex > domainIndex) {
            return Optional.empty();
        }
        // Bloom filters contain the hashes of values in the type of the column, so the domain must have the same type
        Type.Range columnRange = columnType.getRange().orElseThrow();
        long columnMin = (long) columnRange.getMin();
        long columnMax = (long) columnRange.getMax();
        List<Range> ranges = domain.getValues().getRanges().getOrderedRanges().stream()
                .map(range -> range.intersect(Range.range(domain.getType(), columnMin, true, columnMax, true)))
                .flatMap(Optional::stream)
                .map(range -> Range.range(columnType, range.getLowBoundedValue(), range.isLowInclusive(), range.getHighBoundedValue(), range.isHighInclusive()))
                .collect(toImmutableList());
        return Optional.of(Domain.create(ranges.isEmpty() ? ValueSet.none(columnType) : ValueSet.copyOfRanges(columnType, ranges), false));
    }

    /// Returns the field and the type of the cast, such as `v['a']::bigint`.
    @Override
    public String toString()
    {
        return column.getName() + path + "::" + domain.getType().getDisplayName();
    }
}
