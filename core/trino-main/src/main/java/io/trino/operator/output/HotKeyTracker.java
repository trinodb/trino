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

import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.Slice;
import io.trino.execution.OutputSkewReport;
import io.trino.execution.OutputSkewReport.HotKey;
import io.trino.execution.SaltedKeys;
import io.trino.execution.SaltedKeys.SaltedKey;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.execution.OutputSkewReport.minHotKeyShare;
import static java.lang.Math.max;
import static java.util.Comparator.comparingLong;
import static java.util.Objects.requireNonNull;

/**
 * Shares hot keys between the partition functions of a task and the coordinator: the functions add up the rows
 * of the keys they find, and spread the rows of the keys the coordinator selects.
 */
@ThreadSafe
public final class HotKeyTracker
{
    // The coordinator tries as many keys. With fewer here, the keys it declined could keep others out of the report.
    private static final int MAX_REPORTED_KEYS = 32;
    // The report is part of every task status
    private static final int MAX_REPORTED_KEY_BYTES = 8 * 1024;
    // The coordinator applies the real threshold to the rows of all tasks. A task only leaves out the keys that cannot matter.
    private static final long MIN_REPORTED_ROWS = 4096;
    // A hot key can have a smaller share of the rows in some of the tasks
    private static final double REPORTED_PART_OF_HOT_KEY_SHARE = 0.4;
    // Clustered data can bring many keys that are hot only for a while
    private static final int MAX_TRACKED_KEYS = 128;

    private final Runnable notifyStatusChanged;

    @Nullable
    private volatile SaltedKeys saltedKeys;

    @GuardedBy("this")
    private final Map<Slice, TrackedKey> trackedKeys = new HashMap<>();
    @GuardedBy("this")
    private long rowCount;
    @GuardedBy("this")
    private double minReportedShare = minHotKeyShare(1) * REPORTED_PART_OF_HOT_KEY_SHARE;

    public HotKeyTracker(Runnable notifyStatusChanged)
    {
        this.notifyStatusChanged = requireNonNull(notifyStatusChanged, "notifyStatusChanged is null");
    }

    /**
     * The more partitions the output has, the fewer rows make a key hot.
     */
    synchronized void setPartitionCount(int partitionCount)
    {
        minReportedShare = minHotKeyShare(partitionCount) * REPORTED_PART_OF_HOT_KEY_SHARE;
    }

    /**
     * Updates can be repeated and arrive out of order, so only a higher version replaces the current keys.
     */
    public synchronized void setSaltedKeys(SaltedKeys newSaltedKeys)
    {
        if (saltedKeys == null || newSaltedKeys.version() > saltedKeys.version()) {
            saltedKeys = newSaltedKeys;
        }
    }

    @Nullable
    SaltedKeys getSaltedKeys()
    {
        return saltedKeys;
    }

    /**
     * @param rows the rows partitioned since the last call by the same function
     * @param hotKeys the keys that hold many of them
     */
    void addRows(long rows, List<HotKey> hotKeys)
    {
        boolean newKeyReported = false;
        synchronized (this) {
            rowCount += rows;
            for (HotKey hotKey : hotKeys) {
                TrackedKey trackedKey = trackedKeys.computeIfAbsent(hotKey.key(), _ -> new TrackedKey(hotKey.homePartition()));
                trackedKey.rowCount += hotKey.rowCount();
                if (!trackedKey.reported && trackedKey.rowCount >= minReportedRows()) {
                    trackedKey.reported = true;
                    newKeyReported = true;
                }
            }
            if (trackedKeys.size() > MAX_TRACKED_KEYS) {
                double minTrackedRows = rowCount * minReportedShare / 2;
                trackedKeys.values().removeIf(key -> key.rowCount < minTrackedRows);
            }
        }
        if (newKeyReported) {
            notifyStatusChanged.run();
        }
    }

    /**
     * The hottest keys that are not salted yet, or empty until a partition function has seen rows.
     */
    public synchronized Optional<OutputSkewReport> getReport()
    {
        if (rowCount == 0) {
            return Optional.empty();
        }
        Set<Slice> salted = saltedKeys == null ? ImmutableSet.of() : saltedKeys.keys().stream().map(SaltedKey::key).collect(toImmutableSet());
        double minRows = minReportedRows();
        List<Entry<Slice, TrackedKey>> candidates = trackedKeys.entrySet().stream()
                .filter(entry -> entry.getValue().rowCount >= minRows && !salted.contains(entry.getKey()))
                .sorted(comparingLong((Entry<Slice, TrackedKey> entry) -> entry.getValue().rowCount).reversed())
                .collect(toImmutableList());
        List<HotKey> hotKeys = new ArrayList<>();
        int keyBytes = 0;
        for (Entry<Slice, TrackedKey> candidate : candidates) {
            Slice key = candidate.getKey();
            // A long key that no longer fits does not keep out shorter ones
            if (hotKeys.size() < MAX_REPORTED_KEYS && keyBytes + key.length() <= MAX_REPORTED_KEY_BYTES) {
                hotKeys.add(new HotKey(key, candidate.getValue().homePartition, candidate.getValue().rowCount));
                keyBytes += key.length();
            }
        }
        return Optional.of(new OutputSkewReport(rowCount, hotKeys));
    }

    @GuardedBy("this")
    private double minReportedRows()
    {
        return max(MIN_REPORTED_ROWS, rowCount * minReportedShare);
    }

    private static final class TrackedKey
    {
        private final int homePartition;
        private long rowCount;
        private boolean reported;

        private TrackedKey(int homePartition)
        {
            this.homePartition = homePartition;
        }
    }
}
