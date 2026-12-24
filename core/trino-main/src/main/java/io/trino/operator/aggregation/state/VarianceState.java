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

import io.trino.spi.function.AccumulatorState;

import static com.google.common.base.Preconditions.checkArgument;

public interface VarianceState
        extends AccumulatorState
{
    long getCount();

    void setCount(long value);

    double getMean();

    void setMean(double value);

    double getM2();

    void setM2(double value);

    default void update(double value)
    {
        setCount(getCount() + 1);
        double mean = getMean();
        double delta = value - mean;
        if (Double.isInfinite(delta) && Double.isFinite(value) && Double.isFinite(mean)) {
            // value and mean are large with opposite signs, so delta overflowed.
            // The true M2 increment exceeds Double.MAX_VALUE, and the weighted
            // mean below stays finite where mean + delta / count would not.
            setMean(mean * (1 - 1.0 / getCount()) + value / getCount());
            setM2(Double.POSITIVE_INFINITY);
            return;
        }
        setMean(mean + delta / getCount());
        setM2(getM2() + delta * (value - getMean()));
    }

    default void merge(VarianceState otherState)
    {
        long count = otherState.getCount();
        double mean = otherState.getMean();
        double m2 = otherState.getM2();

        checkArgument(count >= 0, "count is negative");
        if (count == 0) {
            return;
        }
        if (getCount() == 0) {
            // Adopt the other state as-is. The general formula would compute
            // delta * delta * count * 0 / newCount, which is NaN when
            // delta * delta overflows to infinity.
            setCount(count);
            setMean(mean);
            setM2(m2);
            return;
        }
        long newCount = count + getCount();
        double delta = mean - getMean();
        if (Double.isInfinite(delta) && Double.isFinite(mean) && Double.isFinite(getMean())) {
            // The means are large with opposite signs, so delta overflowed.
            // The true M2 correction exceeds Double.MAX_VALUE, and the
            // weighted mean below stays finite.
            setMean(getMean() * ((double) getCount() / newCount) + mean * ((double) count / newCount));
            setM2(Double.POSITIVE_INFINITY);
            setCount(newCount);
            return;
        }
        // Order the correction as delta * (delta * factor) so that neither
        // delta * delta nor the count product overflows when the final
        // correction is representable.
        double factor = ((double) count / newCount) * getCount();
        setM2(getM2() + m2 + delta * (delta * factor));
        setMean(getMean() + delta * ((double) count / newCount));
        setCount(newCount);
    }
}
