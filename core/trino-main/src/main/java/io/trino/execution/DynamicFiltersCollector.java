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
package io.trino.execution;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.DataSize;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.EquatableValueSet;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.SortedRangeSet;
import io.trino.spi.type.FixedWidthType;
import io.trino.sql.planner.plan.DynamicFilterId;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.lang.Math.max;
import static java.util.Comparator.comparingLong;
import static java.util.Objects.requireNonNull;

public class DynamicFiltersCollector
{
    public static final long INITIAL_DYNAMIC_FILTERS_VERSION = 0L;
    public static final VersionedDynamicFilterDomains INITIAL_DYNAMIC_FILTER_DOMAINS =
            new VersionedDynamicFilterDomains(INITIAL_DYNAMIC_FILTERS_VERSION, ImmutableMap.of());

    /// The largest response in which the coordinator accepts the dynamic filters of a task by default. It would request a
    /// larger one again and again, until the query fails.
    public static final DataSize MAX_TASK_RESPONSE_SIZE = DataSize.of(64, MEGABYTE);
    /// The largest estimated size of the domains in one response of a task, as serialized. It leaves half of
    /// [#MAX_TASK_RESPONSE_SIZE] as a margin for what the estimate does not count, such as the names of types.
    public static final DataSize MAX_TASK_DOMAINS_SERIALIZED_SIZE = DataSize.of(32, MEGABYTE);

    private final Runnable notifyTaskStatusChanged;
    private final long maxSerializedSizeInBytes;
    @GuardedBy("this")
    private final Map<DynamicFilterId, VersionedDomain> dynamicFilterDomains = new HashMap<>();
    @GuardedBy("this")
    private long currentVersion;

    public DynamicFiltersCollector(Runnable notifyTaskStatusChanged)
    {
        this(notifyTaskStatusChanged, Long.MAX_VALUE);
    }

    /// @param maxSerializedSizeInBytes the largest estimated size of the serialized domains the caller gets at a time. When
    ///         they do not fit, the largest ones are reduced.
    public DynamicFiltersCollector(Runnable notifyTaskStatusChanged, long maxSerializedSizeInBytes)
    {
        this.notifyTaskStatusChanged = requireNonNull(notifyTaskStatusChanged, "notifyTaskStatusChanged is null");
        this.maxSerializedSizeInBytes = maxSerializedSizeInBytes;
    }

    public void updateDomains(Map<DynamicFilterId, Domain> newDynamicFilterDomains)
    {
        if (newDynamicFilterDomains.isEmpty()) {
            return;
        }

        synchronized (this) {
            long currentVersion = ++this.currentVersion;
            for (Entry<DynamicFilterId, Domain> entry : newDynamicFilterDomains.entrySet()) {
                dynamicFilterDomains.merge(
                        entry.getKey(),
                        new VersionedDomain(currentVersion, entry.getValue()),
                        (oldDomain, newDomain) -> new VersionedDomain(
                                max(oldDomain.getVersion(), newDomain.getVersion()),
                                oldDomain.getDomain().intersect(newDomain.getDomain())));
            }
        }

        notifyTaskStatusChanged.run();
    }

    public synchronized long getDynamicFiltersVersion()
    {
        return currentVersion;
    }

    public synchronized VersionedDynamicFilterDomains acknowledgeAndGetNewDomains(long callersCurrentVersion)
    {
        acknowledge(callersCurrentVersion);

        return getCurrentDynamicFilterDomains();
    }

    public synchronized void acknowledge(long callersCurrentVersion)
    {
        // Remove dynamic filter domains that are already received by caller.
        // This assumes there is only one dynamic filters consumer.
        dynamicFilterDomains.values().removeIf(domain -> domain.getVersion() <= callersCurrentVersion);
    }

    public synchronized VersionedDynamicFilterDomains getCurrentDynamicFilterDomains()
    {
        return new VersionedDynamicFilterDomains(
                currentVersion,
                limitSize(
                        dynamicFilterDomains.entrySet().stream()
                                .collect(toImmutableMap(Entry::getKey, entry -> entry.getValue().getDomain())),
                        maxSerializedSizeInBytes));
    }

    /// Reduces the largest domains until they fit. A domain whose range takes more than an equal share of the maximum size,
    /// such as one of large values, no longer filters, so the smaller domains stay as they are.
    private static Map<DynamicFilterId, Domain> limitSize(Map<DynamicFilterId, Domain> domains, long maxSerializedSizeInBytes)
    {
        if (maxSerializedSizeInBytes == Long.MAX_VALUE) {
            return domains;
        }

        Map<DynamicFilterId, Long> sizes = domains.entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, entry -> estimateSerializedSize(entry.getValue())));
        long totalSize = sizes.values().stream()
                .mapToLong(Long::longValue)
                .sum();
        if (totalSize <= maxSerializedSizeInBytes) {
            return domains;
        }

        List<DynamicFilterId> largestFirst = domains.keySet().stream()
                .sorted(comparingLong((DynamicFilterId filterId) -> sizes.get(filterId)).reversed())
                .collect(toImmutableList());
        Map<DynamicFilterId, Domain> limitedDomains = new HashMap<>(domains);
        for (DynamicFilterId filterId : largestFirst) {
            Domain domain = domains.get(filterId);
            Domain reducedDomain = domain.simplify(1);
            if (estimateSerializedSize(reducedDomain) > maxSerializedSizeInBytes / domains.size()) {
                reducedDomain = Domain.all(domain.getType());
            }
            limitedDomains.put(filterId, reducedDomain);
            totalSize -= sizes.get(filterId) - estimateSerializedSize(reducedDomain);
            if (totalSize <= maxSerializedSizeInBytes) {
                break;
            }
        }
        return limitedDomains;
    }

    /// Estimates the size of the serialized domain without copying its values. The sizes of blocks count a byte for the null
    /// flag of each value and of each nested value, where at most a bit is written, so the estimate of a large domain is
    /// above its real size: by less than half for most types, and several times for a row of booleans. Only nested maps with
    /// very long type names can take more than the estimate.
    @VisibleForTesting
    static long estimateSerializedSize(Domain domain)
    {
        long size = switch (domain.getValues()) {
            case SortedRangeSet ranges -> estimateSize(ranges);
            case FloatingPointValueSet floatingPoint -> estimateSize(floatingPoint.getOrderedValues());
            // every value is written with the name of the type, and a map has the names of its types in the block too
            case EquatableValueSet values -> values.getRetainedSizeInBytes() + 2L * values.getValuesCount() * values.getType().getTypeId().getId().length();
            default -> domain.getRetainedSizeInBytes();
        };
        // base64 writes 3 bytes as 4
        return size * 4 / 3;
    }

    private static long estimateSize(SortedRangeSet ranges)
    {
        // getSortedRanges() copies the values of some of these types
        if (ranges.getType() instanceof FixedWidthType type) {
            return 2L * ranges.getRangeCount() * (type.getFixedSize() + Byte.BYTES);
        }
        Block bounds = ranges.getSortedRanges();
        // a list of values is written as the values and two ids for each of them
        if (bounds instanceof DictionaryBlock dictionary) {
            return dictionary.getDictionary().getSizeInBytes() + (long) dictionary.getPositionCount() * Integer.BYTES;
        }
        return bounds.getSizeInBytes();
    }

    public static class VersionedDynamicFilterDomains
    {
        private final long version;
        private final Map<DynamicFilterId, Domain> dynamicFilterDomains;

        @JsonCreator
        public VersionedDynamicFilterDomains(long version, Map<DynamicFilterId, Domain> dynamicFilterDomains)
        {
            this.version = version;
            this.dynamicFilterDomains = ImmutableMap.copyOf(requireNonNull(dynamicFilterDomains, "dynamicFilterDomains is null"));
        }

        @JsonProperty
        public long getVersion()
        {
            return version;
        }

        @JsonProperty
        public Map<DynamicFilterId, Domain> getDynamicFilterDomains()
        {
            return dynamicFilterDomains;
        }
    }

    private static class VersionedDomain
    {
        private final long version;
        private final Domain domain;

        private VersionedDomain(long version, Domain domain)
        {
            this.version = version;
            this.domain = requireNonNull(domain, "domain is null");
        }

        public long getVersion()
        {
            return version;
        }

        public Domain getDomain()
        {
            return domain;
        }
    }
}
