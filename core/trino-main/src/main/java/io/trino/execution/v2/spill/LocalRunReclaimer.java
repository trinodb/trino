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

import com.google.common.base.Ticker;
import com.google.errorprone.annotations.ThreadSafe;
import io.trino.spiller.SpillSpaceTracker;

import java.util.Collection;
import java.util.List;
import java.util.function.Predicate;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.execution.v2.spill.DiskTier.SPILL_HOT;
import static io.trino.execution.v2.spill.ReclaimUrgency.EMERGENCY;
import static io.trino.execution.v2.spill.ReclaimUrgency.ROUTINE;
import static java.lang.Math.max;
import static java.util.Comparator.comparingDouble;
import static java.util.Objects.requireNonNull;

/// Gives local disk back to the [NodeDiskManager] by uploading sealed runs, and
/// by evicting the runs that are uploaded. Large and old runs go first: they
/// free the most space per request, and new runs are often deleted soon. Small
/// or new runs are not uploaded at all until an emergency.
///
/// A run that someone reads is left alone, because its file could not go away
/// before the reader is done. Runs with no local file have nothing to give back.
@ThreadSafe
final class LocalRunReclaimer
        implements DiskConsumer
{
    private final Collection<TieredRun> runs;
    private final SpillSpaceTracker localSpillSpace;
    private final RunUploader uploader;
    private final long minRemoteObjectBytes;
    private final long minResidencyNanos;
    private final Ticker ticker;

    /// `runs` is a live view of the sealed runs, which may change at any time.
    LocalRunReclaimer(Collection<TieredRun> runs, SpillSpaceTracker localSpillSpace, RunUploader uploader, long minRemoteObjectBytes, long minResidencyNanos, Ticker ticker)
    {
        this.runs = requireNonNull(runs, "runs is null");
        this.localSpillSpace = requireNonNull(localSpillSpace, "localSpillSpace is null");
        this.uploader = requireNonNull(uploader, "uploader is null");
        this.minRemoteObjectBytes = minRemoteObjectBytes;
        this.minResidencyNanos = minResidencyNanos;
        this.ticker = requireNonNull(ticker, "ticker is null");
    }

    @Override
    public DiskTier tier()
    {
        return SPILL_HOT;
    }

    /// All spill of the node, so the budget also sees unsealed runs and stock's spill.
    @Override
    public long usedBytes()
    {
        return localSpillSpace.getCurrentBytes();
    }

    @Override
    public long reclaimingBytes(ReclaimUrgency urgency)
    {
        long bytes = 0;
        for (TieredRun run : runs) {
            if (run.isLocalFileUploading() || (urgency == ROUTINE && run.isTiered())) {
                bytes += run.diskBytes();
            }
        }
        return bytes;
    }

    @Override
    public long reclaim(long targetBytes, ReclaimUrgency urgency)
    {
        long nowNanos = ticker.read();
        long reclaimedBytes = 0;
        if (urgency != ROUTINE) {
            for (TieredRun run : largestAndOldestFirst(TieredRun::isEvictable, nowNanos)) {
                if (run.evict()) {
                    reclaimedBytes += run.diskBytes();
                }
                if (reclaimedBytes >= targetBytes) {
                    return reclaimedBytes;
                }
            }
        }
        List<TieredRun> uploadable = largestAndOldestFirst(run -> isUploadable(run, urgency, nowNanos), nowNanos);
        return reclaimedBytes + uploader.uploadInBackground(uploadable, targetBytes - reclaimedBytes);
    }

    private boolean isUploadable(TieredRun run, ReclaimUrgency urgency, long nowNanos)
    {
        if (urgency != EMERGENCY && (run.diskBytes() < minRemoteObjectBytes || nowNanos - run.sealedNanos() < minResidencyNanos)) {
            return false;
        }
        return run.isWaitingForUpload(nowNanos);
    }

    private List<TieredRun> largestAndOldestFirst(Predicate<TieredRun> predicate, long nowNanos)
    {
        return runs.stream()
                .filter(predicate)
                .sorted(comparingDouble((TieredRun run) -> (double) run.diskBytes() * max(nowNanos - run.sealedNanos(), 1)).reversed())
                .collect(toImmutableList());
    }
}
