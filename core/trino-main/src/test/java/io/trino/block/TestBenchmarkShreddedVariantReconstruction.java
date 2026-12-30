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
package io.trino.block;

import io.trino.block.BenchmarkShreddedVariantReconstruction.MetadataSharing;
import io.trino.block.BenchmarkShreddedVariantReconstruction.Shape;
import io.trino.spi.block.Block;
import io.trino.spi.variant.Variant;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.block.BenchmarkShreddedVariantReconstruction.BIGINT_FIELD;
import static io.trino.block.BenchmarkShreddedVariantReconstruction.VARCHAR_FIELD;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static org.assertj.core.api.Assertions.assertThat;

class TestBenchmarkShreddedVariantReconstruction
{
    @Test
    void testBenchmarkShreddedVariantReconstruction()
    {
        for (Shape shape : Shape.values()) {
            for (MetadataSharing metadata : MetadataSharing.values()) {
                BenchmarkShreddedVariantReconstruction benchmark = new BenchmarkShreddedVariantReconstruction();
                benchmark.shape = shape;
                benchmark.metadata = metadata;
                benchmark.setup();
                Variant[] variants = benchmark.getVariant();
                Variant[] fields = benchmark.getFields();
                Block values = benchmark.convertBlock();
                assertThat(values.getPositionCount()).isEqualTo(variants.length);
                for (int position = 0; position < variants.length; position++) {
                    assertThat(VARBINARY.getSlice(values, position)).isEqualTo(variants[position].data());
                    assertThat(Optional.ofNullable(fields[2 * position])).isEqualTo(variants[position].getObjectField(BIGINT_FIELD));
                    assertThat(Optional.ofNullable(fields[2 * position + 1])).isEqualTo(variants[position].getObjectField(VARCHAR_FIELD));
                }
            }
        }
    }
}
