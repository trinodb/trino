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

import io.trino.spi.function.AccumulatorStateFactory;
import org.assertj.core.data.Offset;
import org.junit.jupiter.api.Test;

import static io.trino.operator.aggregation.state.StateCompiler.generateStateFactory;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

public class TestMergeStatisticalStates
{
    private static final AccumulatorStateFactory<VarianceState> VARIANCE = generateStateFactory(VarianceState.class);
    private static final AccumulatorStateFactory<CentralMomentsState> CENTRAL_MOMENTS = generateStateFactory(CentralMomentsState.class);
    private static final AccumulatorStateFactory<CorrelationState> CORRELATION = generateStateFactory(CorrelationState.class);
    private static final AccumulatorStateFactory<RegressionState> REGRESSION = generateStateFactory(RegressionState.class);

    @Test
    public void testEqualValuesHaveNoSpread()
    {
        // With these counts, an average of the means that is weighted by the counts rounds 0.3 to a different value
        int[] counts = {3, 64, 23, 64, 5};
        for (double value : new double[] {0.1, 0.3}) {
            States merged = new States();
            for (int count : counts) {
                merged.merge(createStates(value, 0, count));
            }

            assertThat(merged.variance.getM2()).isZero();
            assertThat(merged.centralMoments.getM2()).isZero();
            assertThat(merged.correlation.getC2()).isZero();
            assertThat(merged.correlation.getM2X()).isZero();
            assertThat(merged.correlation.getM2Y()).isZero();
            assertThat(merged.regression.getM2X()).isZero();
        }
    }

    @Test
    public void testMergeLargeValuesIntoEmptyState()
    {
        // the square of the mean overflows, but the square of the spread does not
        States states = createStates(1e160, 1e150, 10);
        States merged = new States();
        merged.merge(states);

        assertThat(merged.variance.getM2()).isFinite().isEqualTo(states.variance.getM2());
        assertThat(merged.correlation.getM2X()).isFinite().isEqualTo(states.correlation.getM2X());
        assertThat(merged.correlation.getM2Y()).isFinite().isEqualTo(states.correlation.getM2Y());
        assertThat(merged.correlation.getCorrelation()).isFinite().isEqualTo(states.correlation.getCorrelation());
        assertThat(merged.regression.getRegressionSlope()).isFinite().isEqualTo(states.regression.getRegressionSlope());
        assertThat(merged.regression.getRegressionIntercept()).isFinite().isEqualTo(states.regression.getRegressionIntercept());

        // Central moments use the fourth power of the mean, which overflows for smaller values. They are not finite
        // for the values above, even without a merge, because adding the first value to a state squares it.
        states = createStates(1e80, 1e70, 10);
        merged = new States();
        merged.merge(states);

        assertThat(merged.centralMoments.getM1()).isFinite().isEqualTo(states.centralMoments.getM1());
        assertThat(merged.centralMoments.getM2()).isFinite().isEqualTo(states.centralMoments.getM2());
        assertThat(merged.centralMoments.getM3()).isFinite().isEqualTo(states.centralMoments.getM3());
        assertThat(merged.centralMoments.getM4()).isFinite().isEqualTo(states.centralMoments.getM4());
    }

    @Test
    public void testMeanOfFewLargeAndManySmallValues()
    {
        States largeThenSmall = createStates(1e16, 0, 1);
        largeThenSmall.merge(createStates(1, 0, 65536));
        assertMean(largeThenSmall, (1e16 + 65536) / 65537);

        States smallThenLarge = createStates(1, 0, 65536);
        smallThenLarge.merge(createStates(1e16, 0, 1));
        assertMean(smallThenLarge, (1e16 + 65536) / 65537);
    }

    private static void assertMean(States states, double expected)
    {
        Offset<Double> tolerance = within(expected * 1e-15);
        assertThat(states.variance.getMean()).isCloseTo(expected, tolerance);
        assertThat(states.centralMoments.getM1()).isCloseTo(expected, tolerance);
        assertThat(states.correlation.getMeanX()).isCloseTo(expected, tolerance);
        assertThat(states.correlation.getMeanY()).isCloseTo(2 * expected, within(2 * expected * 1e-15));
    }

    private static States createStates(double start, double step, int count)
    {
        States states = new States();
        for (int i = 0; i < count; i++) {
            double value = start + i * step;
            // y is different from x, so that a merge that swaps them does not go unnoticed
            double y = 2 * value;
            states.variance.update(value);
            states.centralMoments.update(value);
            states.correlation.update(value, y);
            states.regression.update(value, y);
        }
        return states;
    }

    private static class States
    {
        private final VarianceState variance = VARIANCE.createSingleState();
        private final CentralMomentsState centralMoments = CENTRAL_MOMENTS.createSingleState();
        private final CorrelationState correlation = CORRELATION.createSingleState();
        private final RegressionState regression = REGRESSION.createSingleState();

        public void merge(States other)
        {
            variance.merge(other.variance);
            centralMoments.merge(other.centralMoments);
            correlation.merge(other.correlation);
            regression.merge(other.regression);
        }
    }
}
