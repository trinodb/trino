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
package io.trino.operator.output;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;

import static java.util.Objects.requireNonNull;

/// The Bloom filter installed in the output of one task, with the adaptive short-circuit that every operator of the
/// output shares.
///
/// Per partition, the task counts the rows the filter tested and passed. Once a partition tested at least
/// [#SHORT_CIRCUIT_MIN_ROWS] rows and passed more than [#SHORT_CIRCUIT_PASS_RATE] of them, it stops testing. Once every
/// partition stopped, including those whose filter passes every key, the filter detaches and the output partitions rows
/// as if it had none. The counts are the task's, not one partitioner's: a task runs a partitioner per concurrent driver,
/// and each alone may never test enough rows to stop. A partitioner adds a partition's rows to the task's counts after
/// the first page that brings them to at least [#PUBLISH_ROWS] since it last added them, so the drivers of a task
/// contend on the counts about once per that many rows, and a partition that stops testing stops from the next page.
final class AppliedBloomFilter
{
    static final long SHORT_CIRCUIT_MIN_ROWS = 65_536;
    static final double SHORT_CIRCUIT_PASS_RATE = 0.85;
    static final int PUBLISH_ROWS = 1024;

    private final PartitionedBloomPayload payload;
    private final Runnable onDetached;
    @GuardedBy("this")
    private final long[] testedRows;
    @GuardedBy("this")
    private final long[] passedRows;
    @GuardedBy("this")
    private final boolean[] stopped;
    @GuardedBy("this")
    private int stoppedCount;
    // stoppedCount, published for the partitioners to read without the lock on every page
    private volatile int stoppedPartitions;

    /// @param onDetached runs once every partition stopped testing
    AppliedBloomFilter(PartitionedBloomPayload payload, Runnable onDetached)
    {
        this.payload = requireNonNull(payload, "payload is null");
        this.onDetached = requireNonNull(onDetached, "onDetached is null");
        int partitionCount = payload.partitionCount();
        testedRows = new long[partitionCount];
        passedRows = new long[partitionCount];
        stopped = new boolean[partitionCount];
        int count = 0;
        for (int partition = 0; partition < partitionCount; partition++) {
            if (payload.isPassAll(partition)) {
                stopped[partition] = true;
                count++;
            }
        }
        stoppedCount = count;
        stoppedPartitions = count;
    }

    PartitionedBloomPayload payload()
    {
        return payload;
    }

    int partitionCount()
    {
        return payload.partitionCount();
    }

    /// The number of partitions that stopped testing, which only grows.
    int stoppedPartitions()
    {
        return stoppedPartitions;
    }

    /// Whether every partition stopped testing.
    boolean isDetached()
    {
        return stoppedPartitions == payload.partitionCount();
    }

    /// Sets each partition that still tests in `testing`. Returns the number of partitions that stopped.
    synchronized int copyTesting(boolean[] testing)
    {
        for (int partition = 0; partition < stopped.length; partition++) {
            testing[partition] = !stopped[partition];
        }
        return stoppedCount;
    }

    /// Adds rows that one partitioner tested and passed in a partition to the task's counts, and stops the partition once
    /// the task's counts reach the cutoff. Returns whether this call stopped the partition.
    boolean addCounts(int partition, long tested, long passed)
    {
        // the two counts change together, so the cutoff compares the passed rows to the rows tested with them
        synchronized (this) {
            if (stopped[partition]) {
                return false;
            }
            testedRows[partition] += tested;
            passedRows[partition] += passed;
            if (testedRows[partition] < SHORT_CIRCUIT_MIN_ROWS || passedRows[partition] <= SHORT_CIRCUIT_PASS_RATE * testedRows[partition]) {
                return false;
            }
            stopped[partition] = true;
            stoppedCount++;
            stoppedPartitions = stoppedCount;
            if (stoppedCount < stopped.length) {
                return true;
            }
        }
        onDetached.run();
        return true;
    }
}
