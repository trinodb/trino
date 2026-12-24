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

import static com.google.common.base.Preconditions.checkArgument;

final class Means
{
    private Means() {}

    /**
     * Computes the mean of two non-empty sets of values from the mean and the number of values of each set.
     * The result is exact when the means are equal.
     */
    static double mergeMeans(double meanA, long countA, double meanB, long countB)
    {
        checkArgument(countA > 0 && countB > 0, "count is not positive");

        // Start from the mean with more values, so that it moves by at most half of the difference. Moving the mean
        // of a few large values almost all the way to the mean of many small values would lose most of its digits.
        double count = countA + countB;
        if (countA < countB) {
            return meanB + (meanA - meanB) * (countA / count);
        }
        return meanA + (meanB - meanA) * (countB / count);
    }
}
