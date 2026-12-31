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
package io.trino.sql.gen;

import org.junit.jupiter.api.Test;

public class TestBenchmarkShreddedVariantProjection
{
    @Test
    public void testBenchmarkShreddedVariantProjection()
    {
        for (BenchmarkShreddedVariantProjection.Projection projection : BenchmarkShreddedVariantProjection.Projection.values()) {
            for (BenchmarkShreddedVariantProjection.Input input : BenchmarkShreddedVariantProjection.Input.values()) {
                BenchmarkShreddedVariantProjection benchmark = new BenchmarkShreddedVariantProjection();
                benchmark.projection = projection;
                benchmark.input = input;
                benchmark.setup();
                benchmark.project();
                benchmark.project();
            }
        }
    }
}
