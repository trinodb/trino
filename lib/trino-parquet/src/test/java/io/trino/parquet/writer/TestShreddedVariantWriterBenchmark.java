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
package io.trino.parquet.writer;

import io.trino.parquet.writer.BenchmarkShreddedVariantWriter.MetadataSharing;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;

class TestShreddedVariantWriterBenchmark
{
    @Test
    void testShreddedVariantWriterBenchmark()
            throws IOException
    {
        for (MetadataSharing metadata : MetadataSharing.values()) {
            BenchmarkShreddedVariantWriter benchmark = new BenchmarkShreddedVariantWriter();
            benchmark.fieldCount = 50;
            benchmark.metadata = metadata;
            benchmark.setup(1000);
            assertThat(benchmark.writeUnshredded()).isPositive();
            assertThat(benchmark.copyShredded()).isPositive();
            // The inferred schema has the type of every field
            assertThat(benchmark.inferAndShred()).isEqualTo(benchmark.shred());
        }
    }
}
