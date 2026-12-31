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
package io.trino.parquet.reader;

import io.trino.spi.block.VariantBlock;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;

class TestShreddedVariantReaderBenchmark
{
    @Test
    void testShreddedVariantReaderBenchmark()
            throws IOException
    {
        for (BenchmarkShreddedVariantReader.Shape shape : BenchmarkShreddedVariantReader.Shape.values()) {
            BenchmarkShreddedVariantReader benchmark = new BenchmarkShreddedVariantReader();
            benchmark.shape = shape;
            benchmark.fieldCount = 50;
            benchmark.nullFraction = 0.1;
            benchmark.setup(100);
            assertThat(benchmark.read().stream().mapToInt(VariantBlock::getPositionCount).sum()).isEqualTo(100);
            assertThat(benchmark.createShredded().stream().mapToInt(VariantBlock::getPositionCount).sum()).isEqualTo(100);
        }
    }
}
