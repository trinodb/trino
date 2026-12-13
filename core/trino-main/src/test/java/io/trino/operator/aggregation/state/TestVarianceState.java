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
package io.trino.operator.aggregation.state;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

public class TestVarianceState
{
    @Test
    public void testIdenticalLargeValues()
    {
        // Merging a partial state into an empty final state must not produce
        // NaN from delta * delta overflowing and then being multiplied by 0.
        VarianceState merged = merge(partial(1e200), partial(1e200));
        assertThat(merged.getMean()).isEqualTo(1e200);
        assertThat(sampleVariance(merged)).isEqualTo(0.0);

        VarianceState updated = partial(1e200, 1e200);
        assertThat(sampleVariance(updated)).isEqualTo(0.0);
    }

    @Test
    public void testLargeSpreadOverflowsToInfinity()
    {
        assertThat(sampleVariance(partial(1e200, 2e200, 3e200))).isEqualTo(Double.POSITIVE_INFINITY);
        assertThat(sampleVariance(merge(partial(1e200), partial(2e200, 3e200)))).isEqualTo(Double.POSITIVE_INFINITY);
    }

    @Test
    public void testOppositeSignLargeValues()
    {
        // value - mean overflows here; the variance is Infinity, never
        // -Infinity or NaN, and the mean stays finite.
        VarianceState updated = partial(-9e307, 9e307);
        assertThat(updated.getMean()).isEqualTo(0.0);
        assertThat(sampleVariance(updated)).isEqualTo(Double.POSITIVE_INFINITY);

        VarianceState merged = merge(partial(-9e307), partial(9e307));
        assertThat(merged.getMean()).isEqualTo(0.0);
        assertThat(sampleVariance(merged)).isEqualTo(Double.POSITIVE_INFINITY);

        VarianceState withZero = partial(-Double.MAX_VALUE, Double.MAX_VALUE, 0);
        assertThat(withZero.getMean()).isEqualTo(0.0);
        assertThat(sampleVariance(withZero)).isEqualTo(Double.POSITIVE_INFINITY);

        VarianceState mergedWithZero = merge(partial(-Double.MAX_VALUE), partial(Double.MAX_VALUE, 0));
        assertThat(sampleVariance(mergedWithZero)).isEqualTo(Double.POSITIVE_INFINITY);
    }

    @Test
    public void testFiniteLargeVarianceFromPartials()
    {
        // 1000 zeros and 1000 values of 1e152: the merge correction is
        // finite, but delta * delta * count * count / newCount overflows
        // in that order.
        VarianceState zeros = new TestState();
        VarianceState large = new TestState();
        for (int i = 0; i < 1000; i++) {
            zeros.update(0);
            large.update(1e152);
        }
        VarianceState merged = merge(zeros, large);
        assertThat(sampleVariance(merged)).isCloseTo(2.5012506253126566E303, within(2.5012506253126566E303 * 1e-12));
    }

    private static double sampleVariance(VarianceState state)
    {
        return state.getM2() / (state.getCount() - 1);
    }

    private static VarianceState partial(double... values)
    {
        VarianceState state = new TestState();
        for (double value : values) {
            state.update(value);
        }
        return state;
    }

    private static VarianceState merge(VarianceState... states)
    {
        VarianceState result = new TestState();
        for (VarianceState state : states) {
            result.merge(state);
        }
        return result;
    }

    private static class TestState
            implements VarianceState
    {
        private long count;
        private double mean;
        private double m2;

        @Override
        public long getCount()
        {
            return count;
        }

        @Override
        public void setCount(long value)
        {
            count = value;
        }

        @Override
        public double getMean()
        {
            return mean;
        }

        @Override
        public void setMean(double value)
        {
            mean = value;
        }

        @Override
        public double getM2()
        {
            return m2;
        }

        @Override
        public void setM2(double value)
        {
            m2 = value;
        }

        @Override
        public long getEstimatedSize()
        {
            return 0;
        }
    }
}
