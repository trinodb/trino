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
import org.junit.jupiter.api.Test;

import static io.trino.plugin.iceberg.ColumnIdentity.primitiveColumnIdentity;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VariantType.VARIANT;
import static org.assertj.core.api.Assertions.assertThat;

class TestVariantPredicate
{
    @Test
    void testToColumnDomain()
    {
        VariantPredicate predicate = predicate(ValueSet.ofRanges(
                Range.lessThan(BIGINT, -128L),
                Range.equal(BIGINT, 5L),
                Range.greaterThan(BIGINT, 100L)));

        assertThat(predicate.toColumnDomain(BIGINT)).contains(predicate.domain());
        // The values that a TINYINT cannot hold are cut off
        assertThat(predicate.toColumnDomain(TINYINT)).contains(Domain.create(
                ValueSet.ofRanges(Range.equal(TINYINT, 5L), Range.range(TINYINT, 100L, false, 127L, true)),
                false));
        assertThat(predicate(ValueSet.of(BIGINT, 1000L)).toColumnDomain(TINYINT)).contains(Domain.none(TINYINT));

        assertThat(predicate.toColumnDomain(DOUBLE)).isEmpty();
        // The cast to the narrower type can fail
        assertThat(predicate(ValueSet.of(INTEGER, 5L)).toColumnDomain(BIGINT)).isEmpty();
        assertThat(predicate(ValueSet.of(DOUBLE, 5.0)).toColumnDomain(BIGINT)).isEmpty();
    }

    private static VariantPredicate predicate(ValueSet values)
    {
        return new VariantPredicate(
                IcebergColumnHandle.optional(primitiveColumnIdentity(1, "v")).columnType(VARIANT).build(),
                new VariantPath(ImmutableList.of("a")),
                Domain.create(values, false));
    }
}
