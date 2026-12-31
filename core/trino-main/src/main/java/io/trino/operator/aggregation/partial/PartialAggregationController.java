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
package io.trino.operator.aggregation.partial;

import io.airlift.units.DataSize;
import io.trino.operator.HashAggregationOperator;

import java.util.OptionalLong;

import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

/**
 * Controls whenever partial aggregation is enabled across all {@link HashAggregationOperator}s
 * for a particular plan node on a single node.
 * Partial aggregation is disabled after sampling sufficient amount of input
 * and the ratio between output(unique) and input rows is too high (> {@link #uniqueRowsRatioThreshold}).
 * <p>
 * Once enough input went by with partial aggregation disabled, it is checked again. By default
 * partial aggregation is enabled again for all the operators. With a single sampler it stays
 * disabled, and one operator at a time takes a turn to aggregate a sample. When the samples add
 * up to enough input, their ratio decides whether partial aggregation is enabled again for all.
 * An operator whose input stalls during its turn keeps the turn, so the others stay disabled
 * until that operator gets more input or closes.
 * <p>
 * The class is thread safe and objects of this class are used potentially by multiple threads/drivers simultaneously.
 * Different threads either:
 * - modify fields via synchronized {@link #onFlush} and the methods for samples.
 * - read volatile {@link #partialAggregationDisabled} and {@link #sampleAvailable} (volatile here gives visibility).
 */
public class PartialAggregationController
{
    /**
     * Process enough pages to fill up partial-aggregation buffer before
     * considering partial-aggregation to be turned off.
     */
    private static final double DISABLE_AGGREGATION_BUFFER_SIZE_TO_INPUT_BYTES_FACTOR = 1.5;
    /**
     * Re-enable partial aggregation periodically in case aggregation efficiency improved.
     */
    private static final double ENABLE_AGGREGATION_BUFFER_SIZE_TO_INPUT_BYTES_FACTOR = DISABLE_AGGREGATION_BUFFER_SIZE_TO_INPUT_BYTES_FACTOR * 200;

    private final DataSize maxPartialMemory;
    private final double uniqueRowsRatioThreshold;
    private final boolean singleSampler;

    private volatile boolean partialAggregationDisabled;
    // Whether an operator can take the turn to sample
    private volatile boolean sampleAvailable;
    // While sampling, the totals count only samples
    private boolean sampling;
    private long totalBytesProcessed;
    private long totalRowProcessed;
    private long totalUniqueRowsProduced;

    public PartialAggregationController(DataSize maxPartialMemory, double uniqueRowsRatioThreshold)
    {
        this(maxPartialMemory, uniqueRowsRatioThreshold, false);
    }

    public PartialAggregationController(DataSize maxPartialMemory, double uniqueRowsRatioThreshold, boolean singleSampler)
    {
        this.maxPartialMemory = requireNonNull(maxPartialMemory, "maxPartialMemory is null");
        this.uniqueRowsRatioThreshold = uniqueRowsRatioThreshold;
        this.singleSampler = singleSampler;
    }

    public boolean isSingleSampler()
    {
        return singleSampler;
    }

    public boolean isPartialAggregationDisabled()
    {
        return partialAggregationDisabled;
    }

    public synchronized void onFlush(long bytesProcessed, long rowsProcessed, OptionalLong uniqueRowsProduced)
    {
        if (!partialAggregationDisabled && uniqueRowsProduced.isEmpty()) {
            // when PA is re-enabled, ignore stats from disabled flushes
            return;
        }
        if (sampling) {
            // only samples decide
            return;
        }

        totalBytesProcessed += bytesProcessed;
        totalRowProcessed += rowsProcessed;
        uniqueRowsProduced.ifPresent(value -> totalUniqueRowsProduced += value);

        if (!partialAggregationDisabled && shouldDisablePartialAggregation()) {
            partialAggregationDisabled = true;
        }

        if (partialAggregationDisabled
                && totalBytesProcessed >= maxPartialMemory.toBytes() * ENABLE_AGGREGATION_BUFFER_SIZE_TO_INPUT_BYTES_FACTOR) {
            resetTotals();
            if (singleSampler) {
                sampling = true;
                sampleAvailable = true;
            }
            else {
                partialAggregationDisabled = false;
            }
        }
    }

    /**
     * Takes the turn to sample, if there is one. The caller aggregates its input even though partial
     * aggregation is disabled. The turn lasts until {@link #onSampleFlush}, {@link #releaseSample} or
     * a successful {@link #tryEnableFromSample}.
     */
    public boolean tryStartSample()
    {
        if (!sampleAvailable) {
            return false;
        }
        synchronized (this) {
            boolean started = sampleAvailable;
            sampleAvailable = false;
            return started;
        }
    }

    public synchronized void onSampleFlush(long bytesProcessed, long rowsProcessed, long uniqueRowsProduced)
    {
        checkSampleStarted();
        totalBytesProcessed += bytesProcessed;
        totalRowProcessed += rowsProcessed;
        totalUniqueRowsProduced += uniqueRowsProduced;

        if (!hasEnoughInput(totalBytesProcessed)) {
            // another turn adds to this sample
            sampleAvailable = true;
            return;
        }
        endSampling(hasTooManyUniqueRows(totalRowProcessed, totalUniqueRowsProduced));
    }

    /**
     * Ends the turn, and enables partial aggregation for all the operators, if the sample is already
     * large enough and reduces the rows enough. A table of few groups may never fill up, so the other
     * operators could wait for its flush until the end of the input. A sample that does not reduce
     * enough is left to its flush, as more input may still improve it.
     */
    public synchronized boolean tryEnableFromSample(long bytesProcessed, long rowsProcessed, long uniqueRowsProduced)
    {
        checkSampleStarted();
        if (!hasEnoughInput(totalBytesProcessed + bytesProcessed)
                || hasTooManyUniqueRows(totalRowProcessed + rowsProcessed, totalUniqueRowsProduced + uniqueRowsProduced)) {
            return false;
        }
        endSampling(false);
        return true;
    }

    /**
     * Gives the turn back without a sample, keeping the samples of earlier turns.
     */
    public synchronized void releaseSample()
    {
        checkSampleStarted();
        sampleAvailable = true;
    }

    private void checkSampleStarted()
    {
        checkState(sampling && !sampleAvailable, "No sample was started");
    }

    private void endSampling(boolean disabled)
    {
        sampling = false;
        resetTotals();
        partialAggregationDisabled = disabled;
    }

    private boolean shouldDisablePartialAggregation()
    {
        return hasEnoughInput(totalBytesProcessed) && hasTooManyUniqueRows(totalRowProcessed, totalUniqueRowsProduced);
    }

    private boolean hasEnoughInput(long bytesProcessed)
    {
        return bytesProcessed >= maxPartialMemory.toBytes() * DISABLE_AGGREGATION_BUFFER_SIZE_TO_INPUT_BYTES_FACTOR;
    }

    private boolean hasTooManyUniqueRows(long rowsProcessed, long uniqueRowsProduced)
    {
        return ((double) uniqueRowsProduced / rowsProcessed) > uniqueRowsRatioThreshold;
    }

    private void resetTotals()
    {
        totalBytesProcessed = 0;
        totalRowProcessed = 0;
        totalUniqueRowsProduced = 0;
    }

    public PartialAggregationController duplicate()
    {
        return new PartialAggregationController(maxPartialMemory, uniqueRowsRatioThreshold, singleSampler);
    }
}
