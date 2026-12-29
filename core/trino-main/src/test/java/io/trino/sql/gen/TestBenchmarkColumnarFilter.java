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

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class TestBenchmarkColumnarFilter
{
    @Test
    public void testBenchmarkAndPageFilter()
    {
        for (boolean columnarEvaluationEnabled : ImmutableList.of(true, false)) {
            BenchmarkAndColumnarFilterTpchData benchmark = new BenchmarkAndColumnarFilterTpchData();
            benchmark.columnarEvaluationEnabled = columnarEvaluationEnabled;
            benchmark.setup();
            benchmark.compiled();
        }
    }

    @Test
    public void testBenchmarkVarcharContains()
    {
        for (BenchmarkVarcharContains.Literal literal : BenchmarkVarcharContains.Literal.values()) {
            long[] selected = new long[2];
            for (boolean vectorized : ImmutableList.of(false, true)) {
                BenchmarkVarcharContains benchmark = new BenchmarkVarcharContains();
                benchmark.literal = literal;
                benchmark.matchRate = 0.1;
                benchmark.vectorized = vectorized;
                benchmark.setup();
                selected[vectorized ? 1 : 0] = benchmark.filter();
            }
            assertThat(selected[1]).as(literal.name()).isPositive().isEqualTo(selected[0]);
        }
    }

    @Test
    public void testBenchmarkNullablePageFilter()
    {
        BenchmarkColumnarFilter.runAllCombinations();
    }
}
