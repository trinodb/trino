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
package io.trino.parquet.predicate;

import io.trino.parquet.predicate.TupleDomainParquetPredicate.DomainUserDefinedPredicate;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.filter2.predicate.Statistics;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

import java.util.Comparator;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Float.floatToRawIntBits;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.joda.time.DateTimeZone.UTC;

/**
 * Parquet calls {@link DomainUserDefinedPredicate#canDrop} with the page bounds of the filter that
 * {@link TupleDomainParquetPredicate#toParquetFilter} builds, as the physical type of the column, so the predicate must
 * handle a domain of another type.
 */
public class TestDomainUserDefinedPredicate
{
    private static final ColumnDescriptor FLOAT_COLUMN = new ColumnDescriptor(new String[] {"FloatColumn"}, Types.required(FLOAT).named("FloatColumn"), 0, 0);

    @Test
    public void testCanDropOnTypeMismatchedColumn()
    {
        // a float file under a varchar partition, which Hive reads as real and coerces to varchar, has Float bounds
        DomainUserDefinedPredicate<Float> predicate = new DomainUserDefinedPredicate<>(FLOAT_COLUMN, singleValue(VARCHAR, utf8Slice("1.0")), UTC);

        assertThat(predicate.canDrop(new Statistics<>(1.0f, 2.0f, Comparator.<Float>naturalOrder()))).isFalse();
    }

    @Test
    public void testCanDropOnMatchingColumn()
    {
        DomainUserDefinedPredicate<Float> outside = new DomainUserDefinedPredicate<>(FLOAT_COLUMN, singleValue(REAL, (long) floatToRawIntBits(9.0f)), UTC);
        assertThat(outside.canDrop(new Statistics<>(1.0f, 2.0f, Comparator.<Float>naturalOrder()))).isTrue();

        DomainUserDefinedPredicate<Float> inside = new DomainUserDefinedPredicate<>(FLOAT_COLUMN, singleValue(REAL, (long) floatToRawIntBits(1.0f)), UTC);
        assertThat(inside.canDrop(new Statistics<>(1.0f, 2.0f, Comparator.<Float>naturalOrder()))).isFalse();
    }
}
