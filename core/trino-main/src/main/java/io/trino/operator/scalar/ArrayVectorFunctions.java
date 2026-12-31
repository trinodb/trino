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
package io.trino.operator.scalar;

import io.trino.spi.block.Block;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.util.Failures.checkCondition;

public final class ArrayVectorFunctions
{
    private ArrayVectorFunctions() {}

    @Description("Calculates the euclidean distance between two vectors")
    @ScalarFunction
    @SqlType(StandardTypes.DOUBLE)
    public static double euclideanDistance(@SqlType("array(double)") Block first, @SqlType("array(double)") Block second)
    {
        checkCondition(first.getPositionCount() == second.getPositionCount(), INVALID_FUNCTION_ARGUMENT, "The arguments must have the same length");

        double sum = 0.0;
        for (int i = 0; i < first.getPositionCount(); i++) {
            double diff = DOUBLE.getDouble(first, i) - DOUBLE.getDouble(second, i);
            sum += diff * diff;
        }
        if (sum < Double.MIN_NORMAL || sum == Double.POSITIVE_INFINITY) {
            return scaledEuclideanDistance(first, second);
        }
        return Math.sqrt(sum);
    }

    private static double scaledEuclideanDistance(Block first, Block second)
    {
        double max = 0.0;
        for (int i = 0; i < first.getPositionCount(); i++) {
            max = Math.max(max, Math.abs(DOUBLE.getDouble(first, i) - DOUBLE.getDouble(second, i)));
        }
        if (max == 0) {
            return 0.0;
        }

        double scale = scaleForMaximum(max);
        double sum = 0.0;
        for (int i = 0; i < first.getPositionCount(); i++) {
            double diff = (DOUBLE.getDouble(first, i) - DOUBLE.getDouble(second, i)) * scale;
            sum += diff * diff;
        }
        return Math.sqrt(sum) / scale;
    }

    @Description("Calculates the dot product between two vectors")
    @ScalarFunction
    @SqlType(StandardTypes.DOUBLE)
    public static double dotProduct(@SqlType("array(double)") Block first, @SqlType("array(double)") Block second)
    {
        checkCondition(first.getPositionCount() == second.getPositionCount(), INVALID_FUNCTION_ARGUMENT, "The arguments must have the same length");

        double dotProduct = 0.0;
        for (int i = 0; i < first.getPositionCount(); i++) {
            dotProduct += DOUBLE.getDouble(first, i) * DOUBLE.getDouble(second, i);
        }
        return dotProduct;
    }

    @Description("Calculates the cosine similarity between two vectors")
    @ScalarFunction
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double cosineSimilarity(@SqlType("array(double)") Block first, @SqlType("array(double)") Block second)
    {
        checkCondition(first.getPositionCount() == second.getPositionCount(), INVALID_FUNCTION_ARGUMENT, "The arguments must have the same length");

        if (first.hasNull() || second.hasNull()) {
            return null;
        }

        double firstMagnitude = 0.0;
        double secondMagnitude = 0.0;
        double dotProduct = 0.0;
        for (int i = 0; i < first.getPositionCount(); i++) {
            double firstValue = DOUBLE.getDouble(first, i);
            double secondValue = DOUBLE.getDouble(second, i);
            firstMagnitude += firstValue * firstValue;
            secondMagnitude += secondValue * secondValue;
            dotProduct += firstValue * secondValue;
        }

        double magnitudeProduct = firstMagnitude * secondMagnitude;
        // When all of these are in the normal range, the dot product did not overflow (Cauchy-Schwarz inequality),
        // and precision lost to underflow of individual products is within the regular rounding error
        if (firstMagnitude >= Double.MIN_NORMAL && secondMagnitude >= Double.MIN_NORMAL && magnitudeProduct >= Double.MIN_NORMAL && magnitudeProduct <= Double.MAX_VALUE) {
            return dotProduct / Math.sqrt(magnitudeProduct);
        }
        return scaledCosineSimilarity(first, second);
    }

    private static double scaledCosineSimilarity(Block first, Block second)
    {
        double firstScale = vectorScale(first, 0, first.getPositionCount());
        double secondScale = vectorScale(second, 0, second.getPositionCount());

        double firstMagnitude = 0.0;
        double secondMagnitude = 0.0;
        double dotProduct = 0.0;
        for (int i = 0; i < first.getPositionCount(); i++) {
            double firstValue = DOUBLE.getDouble(first, i) * firstScale;
            double secondValue = DOUBLE.getDouble(second, i) * secondScale;
            firstMagnitude += firstValue * firstValue;
            secondMagnitude += secondValue * secondValue;
            dotProduct += firstValue * secondValue;
        }

        checkCondition(firstMagnitude != 0 && secondMagnitude != 0, INVALID_FUNCTION_ARGUMENT, "Vector magnitude cannot be zero");
        return dotProduct / Math.sqrt(firstMagnitude * secondMagnitude);
    }

    @Description("Calculates the cosine distance between two vectors")
    @ScalarFunction
    @SqlType(StandardTypes.DOUBLE)
    @SqlNullable
    public static Double cosineDistance(@SqlType("array(double)") Block first, @SqlType("array(double)") Block second)
    {
        Double cosineSimilarity = cosineSimilarity(first, second);
        if (cosineSimilarity == null) {
            return null;
        }
        return 1.0 - cosineSimilarity;
    }

    /// Returns a power of two that brings the largest absolute value in the vector close to 1,
    /// so that squares of the scaled values can be summed without overflow or underflow.
    static double vectorScale(Block block, int offset, int length)
    {
        double max = 0.0;
        for (int i = 0; i < length; i++) {
            max = Math.max(max, Math.abs(DOUBLE.getDouble(block, offset + i)));
        }
        return scaleForMaximum(max);
    }

    private static double scaleForMaximum(double max)
    {
        return Math.scalb(1.0, -Math.getExponent(max));
    }
}
