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
package io.trino.operator.aggregation;

import com.google.common.annotations.VisibleForTesting;
import io.airlift.slice.SizeOf;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.PriorityQueue;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static it.unimi.dsi.fastutil.Arrays.MAX_ARRAY_SIZE;
import static it.unimi.dsi.fastutil.Arrays.quickSort;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

public class NumericHistogram
{
    private static final byte FORMAT_TAG = 0;
    private static final int INSTANCE_SIZE = instanceSize(NumericHistogram.class);
    /// Large enough for typical bucket counts, so that their arrays never have to grow
    private static final int INITIAL_CAPACITY = 2048;

    private final int maxBuckets;
    /// Number of entries that triggers compaction. The arrays grow up to this length.
    private final int maxEntries;
    private double[] values;
    private double[] weights;

    private int nextIndex;

    public NumericHistogram(int maxBuckets)
    {
        this(maxBuckets, Math.max((int) (maxBuckets * 0.2), 1));
    }

    public NumericHistogram(int maxBuckets, int buffer)
    {
        checkArgument(maxBuckets >= 2, "maxBuckets must be >= 2");
        checkArgument(buffer >= 1, "buffer must be >= 1");

        // the buckets and the buffer must fit in an array
        this.maxBuckets = min(maxBuckets, MAX_ARRAY_SIZE - buffer);
        this.maxEntries = this.maxBuckets + buffer;
        int capacity = min(maxEntries, INITIAL_CAPACITY);
        this.values = new double[capacity];
        this.weights = new double[capacity];
    }

    public NumericHistogram(Slice serialized, int buffer)
    {
        requireNonNull(serialized, "serialized is null");
        checkArgument(buffer >= 1, "buffer must be >= 1");

        SliceInput input = serialized.getInput();

        checkArgument(input.readByte() == FORMAT_TAG, "Unsupported format tag");

        maxBuckets = min(input.readInt(), MAX_ARRAY_SIZE - buffer);
        maxEntries = maxBuckets + buffer;
        nextIndex = input.readInt();
        int capacity = max(nextIndex, min(maxEntries, INITIAL_CAPACITY));
        values = new double[capacity];
        weights = new double[capacity];

        input.readDoubles(values, 0, nextIndex);
        input.readDoubles(weights, 0, nextIndex);
    }

    public Slice serialize()
    {
        compact();

        int requiredBytes = SizeOf.SIZE_OF_BYTE + // format
                SizeOf.SIZE_OF_INT + // max buckets
                SizeOf.SIZE_OF_INT + // entry count
                SizeOf.SIZE_OF_DOUBLE * nextIndex + // values
                SizeOf.SIZE_OF_DOUBLE * nextIndex; // weights

        return Slices.allocate(requiredBytes)
                .getOutput()
                .appendByte(FORMAT_TAG)
                .appendInt(maxBuckets)
                .appendInt(nextIndex)
                .appendDoubles(values, 0, nextIndex)
                .appendDoubles(weights, 0, nextIndex)
                .getUnderlyingSlice();
    }

    public long estimatedInMemorySize()
    {
        return INSTANCE_SIZE + SizeOf.sizeOf(values) + SizeOf.sizeOf(weights);
    }

    public void add(double value)
    {
        add(value, 1);
    }

    public void add(double value, double weight)
    {
        if (nextIndex == values.length) {
            if (nextIndex < maxEntries) {
                ensureCapacity(nextIndex + 1);
            }
            else {
                compact();
            }
        }

        values[nextIndex] = value;
        weights[nextIndex] = weight;

        nextIndex++;
    }

    public void mergeWith(NumericHistogram other)
    {
        int count = nextIndex + other.nextIndex;

        double[] newValues = new double[count];
        double[] newWeights = new double[count];

        concat(newValues, this.values, this.nextIndex, other.values, other.nextIndex);
        concat(newWeights, this.weights, this.nextIndex, other.weights, other.nextIndex);

        count = mergeSameBuckets(newValues, newWeights, count);

        if (count <= maxBuckets) {
            ensureCapacity(count);
            // copy back into this.values/this.weights
            System.arraycopy(newValues, 0, this.values, 0, count);
            System.arraycopy(newWeights, 0, this.weights, 0, count);
            nextIndex = count;
            return;
        }

        sort(newValues, newWeights, count);
        ensureCapacity(maxBuckets);
        store(mergeBuckets(newValues, newWeights, count, maxBuckets));
    }

    public Map<Double, Double> getBuckets()
    {
        compact();

        Map<Double, Double> result = new LinkedHashMap<>();
        for (int i = 0; i < nextIndex; i++) {
            // merging buckets can produce another NaN bucket
            result.merge(values[i], weights[i], NumericHistogram::addWeights);
        }
        return result;
    }

    @VisibleForTesting
    void compact()
    {
        nextIndex = mergeSameBuckets(values, weights, nextIndex);

        if (nextIndex <= maxBuckets) {
            return;
        }

        // entries are guaranteed to be sorted as a side-effect of the call to mergeSameBuckets
        store(mergeBuckets(values, weights, nextIndex, maxBuckets));
    }

    private void ensureCapacity(int capacity)
    {
        if (capacity <= values.length) {
            return;
        }
        int newCapacity = clamp(values.length * 2L, capacity, maxEntries);
        values = Arrays.copyOf(values, newCapacity);
        weights = Arrays.copyOf(weights, newCapacity);
    }

    private static PriorityQueue<Entry> mergeBuckets(double[] values, double[] weights, int count, int targetCount)
    {
        checkArgument(targetCount > 0, "targetCount must be > 0");

        PriorityQueue<Entry> queue = initializeQueue(values, weights, count);

        while (count > targetCount) {
            Entry current = queue.poll();
            if (!current.isValid()) {
                // ignore entries that have already been replaced
                continue;
            }

            count--;

            Entry right = current.getRight();

            // right is guaranteed to exist because we set the penalty of the last bucket to infinity
            // so the first current in the queue can never be the last bucket
            checkState(right != null, "Expected right to be != null");
            checkState(right.isValid(), "Expected right to be valid");

            // merge "current" with "right"
            double newWeight = addWeights(current.getWeight(), right.getWeight());
            double newValue;
            if (current.getWeight() == 0 && right.getWeight() == 0) {
                // buckets of no weight have no weighted mean
                newValue = current.getValue() / 2 + right.getValue() / 2;
            }
            else if (current.getWeight() == 0) {
                // a weightless bucket does not move the other one, even when its value is infinite
                newValue = right.getValue();
            }
            else if (right.getWeight() == 0) {
                newValue = current.getValue();
            }
            else {
                newValue = (current.getValue() * current.getWeight() + right.getValue() * right.getWeight()) / newWeight;
                if (!Double.isFinite(newValue)) {
                    // the weighted sum overflowed
                    newValue = current.getValue() * (current.getWeight() / newWeight) + right.getValue() * (right.getWeight() / newWeight);
                    // rounding can move the result outside the merged values, and past the double range
                    newValue = Math.max(current.getValue(), Math.min(newValue, right.getValue()));
                }
            }

            // mark "right" as invalid so we can skip it if it shows up as we poll from the head of the queue
            right.invalidate();

            // compute the merged entry linked to right of right
            Entry merged = new Entry(current.getId(), newValue, newWeight, right.getRight());
            queue.add(merged);

            Entry left = current.getLeft();
            if (left != null) {
                checkState(left.isValid(), "Expected left to be valid");

                // replace "left" with a new entry with a penalty adjusted to account for (newValue, newWeight)
                left.invalidate();

                // create a new left entry linked to the merged entry
                queue.add(new Entry(left.getId(), left.getValue(), left.getWeight(), left.getLeft(), merged));
            }
        }

        return queue;
    }

    /**
     * Dump the entries in the queue back into the bucket arrays
     * The values are guaranteed to be sorted in increasing order after this method completes
     */
    private void store(PriorityQueue<Entry> queue)
    {
        nextIndex = 0;
        for (Entry entry : queue) {
            if (entry.isValid()) {
                values[nextIndex] = entry.getValue();
                weights[nextIndex] = entry.getWeight();
                nextIndex++;
            }
        }
        sort(values, weights, nextIndex);
    }

    /**
     * Copy two arrays back-to-back onto the target array starting at offset 0
     */
    private static void concat(double[] target, double[] first, int firstLength, double[] second, int secondLength)
    {
        System.arraycopy(first, 0, target, 0, firstLength);
        System.arraycopy(second, 0, target, firstLength, secondLength);
    }

    /**
     * Simple pass that merges entries with the same value
     */
    private static int mergeSameBuckets(double[] values, double[] weights, int nextIndex)
    {
        sort(values, weights, nextIndex);

        int current = 0;
        for (int i = 1; i < nextIndex; i++) {
            if (values[current] == values[i] || (Double.isNaN(values[current]) && Double.isNaN(values[i]))) {
                weights[current] = addWeights(weights[current], weights[i]);
            }
            else {
                current++;
                values[current] = values[i];
                weights[current] = weights[i];
            }
        }
        return current + 1;
    }

    /**
     * Create a priority queue with an entry for each bucket, ordered by the penalty score with respect to the bucket to its right
     * The inputs must be sorted by "value" in increasing order
     * The last bucket has a penalty of infinity
     * Entries are doubly-linked to keep track of the relative position of each bucket
     */
    private static PriorityQueue<Entry> initializeQueue(double[] values, double[] weights, int nextIndex)
    {
        checkArgument(nextIndex > 0, "nextIndex must be > 0");

        PriorityQueue<Entry> queue = new PriorityQueue<>(nextIndex);

        Entry right = new Entry(nextIndex - 1, values[nextIndex - 1], weights[nextIndex - 1], null);
        queue.add(right);
        for (int i = nextIndex - 2; i >= 0; i--) {
            Entry current = new Entry(i, values[i], weights[i], right);
            queue.add(current);
            right = current;
        }

        return queue;
    }

    private static void sort(final double[] values, final double[] weights, int nextIndex)
    {
        // sort x and y value arrays based on the x values
        quickSort(0, nextIndex, (a, b) -> Double.compare(values[a], values[b]), (a, b) -> {
            double temp = values[a];
            values[a] = values[b];
            values[b] = temp;

            temp = weights[a];
            weights[a] = weights[b];
            weights[b] = temp;
        });
    }

    private static double addWeights(double weight1, double weight2)
    {
        double sum = weight1 + weight2;
        if (Double.isInfinite(sum) && Double.isFinite(weight1) && Double.isFinite(weight2)) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "numeric_histogram bucket weight is out of range");
        }
        return sum;
    }

    private static double computePenalty(double value1, double weight1, double value2, double weight2)
    {
        double weight = weight1 + weight2;
        double squaredWeight = weight * weight;
        double squaredDifference = (value1 - value2) * (value1 - value2);
        double weightsProduct = weight1 * weight2;
        double proportionsProduct = weightsProduct / squaredWeight;
        double penalty = weight * squaredDifference * proportionsProduct;

        // squaredWeight is larger than weightsProduct, and proportionsProduct is zero or NaN when squaredWeight overflows
        boolean accurate = Double.isFinite(penalty) && weightsProduct >= Double.MIN_NORMAL && proportionsProduct >= Double.MIN_NORMAL;
        if (!accurate && isPositiveFinite(weight1) && isPositiveFinite(weight2)) {
            // an intermediate result overflowed or underflowed
            double difference = value1 - value2;
            return difference * combineWeights(weight1, weight2) * difference;
        }
        return penalty;
    }

    /// Logarithm of the penalty, which is finite for finite values even when the penalty itself overflows
    private static double computePenaltyLogarithm(double value1, double weight1, double value2, double weight2)
    {
        // halve the values so that their difference cannot overflow
        return 2 * (Math.log(Math.abs(value1 / 2 - value2 / 2)) + Math.log(2)) + Math.log(combineWeights(weight1, weight2));
    }

    /// Computes `weight1 * weight2 / (weight1 + weight2)` without overflow or underflow in the intermediate results
    private static double combineWeights(double weight1, double weight2)
    {
        double min = Math.min(weight1, weight2);
        double max = Math.max(weight1, weight2);
        return min / (1 + min / max);
    }

    private static boolean isPositiveFinite(double weight)
    {
        return weight > 0 && Double.isFinite(weight);
    }

    private static class Entry
            implements Comparable<Entry>
    {
        private final double penalty;
        // orders the entries whose penalty overflows to infinity
        private final double penaltyLogarithm;

        private final int id;
        private final double value;
        private final double weight;

        private boolean valid = true;
        private Entry left;
        private Entry right;

        private Entry(int id, double value, double weight, Entry right)
        {
            this(id, value, weight, null, right);
        }

        private Entry(int id, double value, double weight, Entry left, Entry right)
        {
            this.id = id;
            this.value = value;
            this.weight = weight;
            this.right = right;
            this.left = left;

            if (right != null) {
                right.left = this;
                double mergePenalty = computePenalty(value, weight, right.value, right.weight);
                if (Double.isNaN(mergePenalty)) {
                    // a NaN penalty (NaN values or zero weights) would sort after the last bucket,
                    // so rank it with the infinite penalties, where the id keeps the last bucket last
                    penalty = Double.POSITIVE_INFINITY;
                    penaltyLogarithm = Double.POSITIVE_INFINITY;
                }
                else {
                    penalty = mergePenalty;
                    penaltyLogarithm = penalty == Double.POSITIVE_INFINITY ? computePenaltyLogarithm(value, weight, right.value, right.weight) : 0;
                }
            }
            else {
                penalty = Double.POSITIVE_INFINITY;
                penaltyLogarithm = Double.POSITIVE_INFINITY;
            }

            if (left != null) {
                left.right = this;
            }
        }

        public int getId()
        {
            return id;
        }

        public Entry getLeft()
        {
            return left;
        }

        public Entry getRight()
        {
            return right;
        }

        public double getValue()
        {
            return value;
        }

        public double getWeight()
        {
            return weight;
        }

        public boolean isValid()
        {
            return valid;
        }

        public void invalidate()
        {
            this.valid = false;
        }

        @Override
        public int compareTo(Entry other)
        {
            int result = Double.compare(penalty, other.penalty);
            if (result == 0) {
                result = Double.compare(penaltyLogarithm, other.penaltyLogarithm);
            }
            if (result == 0) {
                result = Integer.compare(id, other.id);
            }
            return result;
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("id", id)
                    .add("value", value)
                    .add("weight", weight)
                    .add("penalty", penalty)
                    .add("valid", valid)
                    .toString();
        }
    }
}
