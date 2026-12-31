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
package io.trino.util;

import org.junit.jupiter.api.Test;

import java.util.NoSuchElementException;
import java.util.stream.DoubleStream;

import static io.trino.util.MoreMath.firstNonNaN;
import static io.trino.util.MoreMath.max;
import static io.trino.util.MoreMath.min;
import static java.lang.Double.NEGATIVE_INFINITY;
import static java.lang.Double.NaN;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.lang.Double.doubleToRawLongBits;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestMoreMath
{
    private static final double[] SAMPLE_VALUES = {
            NEGATIVE_INFINITY,
            -10.5,
            -0.0,
            0.0,
            10.5,
            POSITIVE_INFINITY,
            NaN,
    };

    @Test
    public void testMin()
    {
        assertThatThrownBy(() -> min()).isInstanceOf(NoSuchElementException.class);

        for (double a : SAMPLE_VALUES) {
            assertSameBits(min(new double[] {a}), DoubleStream.of(a).min().orElseThrow());
            for (double b : SAMPLE_VALUES) {
                double expectedTwo = DoubleStream.of(a, b).min().orElseThrow();
                assertSameBits(min(a, b), expectedTwo);
                assertSameBits(min(new double[] {a, b}), expectedTwo);
                for (double c : SAMPLE_VALUES) {
                    double expectedThree = DoubleStream.of(a, b, c).min().orElseThrow();
                    assertSameBits(min(a, b, c), expectedThree);
                    assertSameBits(min(a, b, c, 1.0), DoubleStream.of(a, b, c, 1.0).min().orElseThrow());
                }
            }
        }
    }

    @Test
    public void testMax()
    {
        assertThatThrownBy(() -> max()).isInstanceOf(NoSuchElementException.class);

        for (double a : SAMPLE_VALUES) {
            assertSameBits(max(new double[] {a}), DoubleStream.of(a).max().orElseThrow());
            for (double b : SAMPLE_VALUES) {
                double expectedTwo = DoubleStream.of(a, b).max().orElseThrow();
                assertSameBits(max(a, b), expectedTwo);
                assertSameBits(max(new double[] {a, b}), expectedTwo);
                for (double c : SAMPLE_VALUES) {
                    double expectedThree = DoubleStream.of(a, b, c).max().orElseThrow();
                    assertSameBits(max(a, b, c), expectedThree);
                    assertSameBits(max(new double[] {a, b, c}), expectedThree);
                    assertSameBits(max(a, b, c, 1.0), DoubleStream.of(a, b, c, 1.0).max().orElseThrow());
                }
            }
        }
    }

    @Test
    public void testFirstNonNaN()
    {
        assertThatThrownBy(() -> firstNonNaN()).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> firstNonNaN(NaN, NaN)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> firstNonNaN(NaN, NaN, NaN)).isInstanceOf(IllegalArgumentException.class);

        assertSameBits(firstNonNaN(1.0, 2.0), 1.0);
        assertSameBits(firstNonNaN(NaN, 2.0), 2.0);
        assertSameBits(firstNonNaN(-0.0, 0.0), -0.0);
        assertSameBits(firstNonNaN(NaN, -0.0), -0.0);
        assertSameBits(firstNonNaN(NaN, NaN, 3.0), 3.0);
    }

    private static void assertSameBits(double actual, double expected)
    {
        assertThat(doubleToRawLongBits(actual)).isEqualTo(doubleToRawLongBits(expected));
    }
}
