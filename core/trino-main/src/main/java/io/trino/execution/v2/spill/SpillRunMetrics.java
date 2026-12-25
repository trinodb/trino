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
package io.trino.execution.v2.spill;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import io.trino.execution.v2.memory.ReclaimPriority;
import io.trino.operator.SpillMetrics;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;

import static io.trino.execution.v2.memory.ReclaimPriority.EVACUATION;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;

/// Spill activity of one operator, which the operator publishes merged with
/// its own metrics. The stock counters keep stock's names and meaning: a spill
/// moves operator state into a run, an unspill reads runs back in the final
/// merge, re-aggregation, or a join's replay, and both count uncompressed page
/// bytes. The other counters measure traffic with the storage of the runs, local
/// or remote, including merge passes before the final merge (sort/window) and
/// recursive re-bucketing passes (hash aggregation). All calls run on the driver
/// thread.
public final class SpillRunMetrics
{
    @VisibleForTesting
    static final String RUNS_WRITTEN = "Spill runs written";
    @VisibleForTesting
    static final String DISK_BYTES_WRITTEN = "Spill disk bytes written";
    @VisibleForTesting
    static final String DISK_BYTES_READ = "Spill disk bytes read";
    @VisibleForTesting
    static final String MERGE_PASSES = "Spill merge passes";
    @VisibleForTesting
    static final String RECLAIMS = "Spill reclaims";
    @VisibleForTesting
    static final String EVACUATIONS = "Spill evacuations";
    @VisibleForTesting
    static final String MAX_MERGE_FAN_IN = "Spill max merge fan-in";
    @VisibleForTesting
    static final String MAX_RECURSION_DEPTH = "Spill max recursion depth";

    private final SpillMetrics spillMetrics = new SpillMetrics();

    private long runsWritten;
    private long diskBytesWritten;
    private long diskBytesRead;
    private long mergePasses;
    private long reclaims;
    private long evacuations;
    private int maxMergeFanIn;
    private int maxRecursionDepth;

    /// The operator sealed a run of its state, which it began writing at `startNanos`.
    public void recordSpillSince(long startNanos, SpillRunHandle run)
    {
        spillMetrics.recordSpillSince(startNanos, run.uncompressedBytes());
        recordRunWritten(run);
    }

    /// The operator spilled because the query budget asked for its memory
    /// back. Every such spill counts as a reclaim. One asked at
    /// [ReclaimPriority#EVACUATION], such as for a budget shrunk from outside
    /// the query, also counts as an evacuation.
    public void recordReclaim(ReclaimPriority priority)
    {
        requireNonNull(priority, "priority is null");
        reclaims++;
        if (priority == EVACUATION) {
            evacuations++;
        }
    }

    void recordMergePass(int fanIn)
    {
        mergePasses++;
        maxMergeFanIn = max(maxMergeFanIn, fanIn);
    }

    /// The operator ran a recursive re-bucketing pass at `recursionDepth` (>= 1).
    /// Counted under [#MERGE_PASSES], with the maximum depth reported under
    /// [#MAX_RECURSION_DEPTH].
    public void recordRecursionPass(int recursionDepth)
    {
        mergePasses++;
        maxRecursionDepth = max(maxRecursionDepth, recursionDepth);
    }

    public void recordRunWritten(SpillRunHandle run)
    {
        runsWritten++;
        diskBytesWritten += run.diskBytes();
    }

    /// The operator read a sealed run back from storage.
    public void recordRunRead(SpillRunHandle run)
    {
        diskBytesRead += run.diskBytes();
    }

    /// The operator read `bytes` of compressed spill data from storage.
    public void recordDiskBytesRead(long bytes)
    {
        diskBytesRead += bytes;
    }

    /// The operator read back `uncompressedBytes` of runs, which it began reading at `startNanos`.
    public void recordUnspillSince(long startNanos, long uncompressedBytes)
    {
        spillMetrics.recordUnspillSince(startNanos, uncompressedBytes);
    }

    public Metrics getMetrics()
    {
        ImmutableMap.Builder<String, Metric<?>> metrics = ImmutableMap.builder();
        metrics.putAll(spillMetrics.getMetrics().getMetrics());
        if (runsWritten > 0 || diskBytesRead > 0 || reclaims > 0) {
            metrics.put(RUNS_WRITTEN, new LongCount(runsWritten));
            metrics.put(DISK_BYTES_WRITTEN, new LongCount(diskBytesWritten));
            metrics.put(DISK_BYTES_READ, new LongCount(diskBytesRead));
            metrics.put(RECLAIMS, new LongCount(reclaims));
            metrics.put(EVACUATIONS, new LongCount(evacuations));
        }
        if (mergePasses > 0) {
            metrics.put(MERGE_PASSES, new LongCount(mergePasses));
        }
        if (maxMergeFanIn > 0) {
            // A histogram, so the maximum survives merging across operators.
            metrics.put(MAX_MERGE_FAN_IN, TDigestHistogram.fromValue(maxMergeFanIn));
        }
        if (maxRecursionDepth > 0) {
            metrics.put(MAX_RECURSION_DEPTH, TDigestHistogram.fromValue(maxRecursionDepth));
        }
        return new Metrics(metrics.buildOrThrow());
    }
}
