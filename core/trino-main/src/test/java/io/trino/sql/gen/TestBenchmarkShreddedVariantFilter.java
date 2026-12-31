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

public class TestBenchmarkShreddedVariantFilter
{
    @Test
    public void testBenchmarkShreddedVariantFilter()
    {
        for (BenchmarkShreddedVariantFilter.Filter filter : BenchmarkShreddedVariantFilter.Filter.values()) {
            for (BenchmarkShreddedVariantFilter.Input input : BenchmarkShreddedVariantFilter.Input.values()) {
                BenchmarkShreddedVariantFilter benchmark = new BenchmarkShreddedVariantFilter();
                benchmark.filter = filter;
                benchmark.input = input;
                benchmark.setup();
                benchmark.filter();
                benchmark.filter();
            }
        }
    }
}
