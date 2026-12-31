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

import java.util.NoSuchElementException;

import static java.lang.Double.NaN;
import static java.lang.Double.isNaN;

public final class MoreMath
{
    private MoreMath() {}

    /**
     * See http://floating-point-gui.de/errors/comparison/
     */
    public static boolean nearlyEqual(double a, double b, double epsilon)
    {
        double absA = Math.abs(a);
        double absB = Math.abs(b);
        double diff = Math.abs(a - b);

        if (a == b) { // shortcut, handles infinities
            return true;
        }
        if (a == 0 || b == 0 || diff < Double.MIN_NORMAL) {
            // a or b is zero or both are extremely close to it
            // relative error is less meaningful here
            return diff < (epsilon * Double.MIN_NORMAL);
        } // use relative error
        return diff / Math.min(absA + absB, Double.MAX_VALUE) < epsilon;
    }

    public static double min(double first, double second)
    {
        return Math.min(first, second);
    }

    public static double min(double... values)
    {
        if (values.length == 0) {
            throw new NoSuchElementException("No value present");
        }
        double result = values[0];
        for (int i = 1; i < values.length; i++) {
            result = Math.min(result, values[i]);
        }
        return result;
    }

    public static double max(double first, double second)
    {
        return Math.max(first, second);
    }

    public static double max(double first, double second, double third)
    {
        return Math.max(Math.max(first, second), third);
    }

    public static double max(double... values)
    {
        if (values.length == 0) {
            throw new NoSuchElementException("No value present");
        }
        double result = values[0];
        for (int i = 1; i < values.length; i++) {
            result = Math.max(result, values[i]);
        }
        return result;
    }

    public static double firstNonNaN(double first, double second)
    {
        if (!isNaN(first)) {
            return first;
        }
        if (!isNaN(second)) {
            return second;
        }
        throw new IllegalArgumentException("All values are NaN");
    }

    public static double firstNonNaN(double... values)
    {
        for (double value : values) {
            if (!isNaN(value)) {
                return value;
            }
        }
        throw new IllegalArgumentException("All values are NaN");
    }

    public static double averageExcludingNaNs(double first, double second)
    {
        if (isNaN(first) && isNaN(second)) {
            return NaN;
        }
        if (!isNaN(first) && !isNaN(second)) {
            return (first + second) / 2;
        }
        return firstNonNaN(first, second);
    }

    public static double minExcludeNaN(double v1, double v2)
    {
        if (isNaN(v1)) {
            return v2;
        }
        if (isNaN(v2)) {
            return v1;
        }
        return min(v1, v2);
    }

    public static double maxExcludeNaN(double v1, double v2)
    {
        if (isNaN(v1)) {
            return v2;
        }
        if (isNaN(v2)) {
            return v1;
        }
        return max(v1, v2);
    }

    public static int previousPowerOfTwo(int x)
    {
        return Math.max(1, 1 << (31 - Integer.numberOfLeadingZeros(x)));
    }
}
