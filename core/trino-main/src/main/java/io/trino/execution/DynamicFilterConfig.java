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

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.ConfigHidden;
import io.airlift.configuration.DefunctConfig;
import io.airlift.configuration.LegacyConfig;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxDataSize;
import io.airlift.units.MaxRatio;
import io.airlift.units.MinDuration;
import io.airlift.units.Ratio;
import io.trino.plugin.base.configuration.HeapSizeParser;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.concurrent.TimeUnit.SECONDS;

@DefunctConfig({
        "dynamic-filtering-max-per-driver-row-count",
        "dynamic-filtering-max-per-driver-size",
        "dynamic-filtering-range-row-limit-per-driver",
        "dynamic-filtering.service-thread-count",
        "experimental.dynamic-filtering-max-per-driver-row-count",
        "experimental.dynamic-filtering-max-per-driver-size",
        "experimental.dynamic-filtering-refresh-interval",
        "experimental.enable-dynamic-filtering",
        "enable-coordinator-dynamic-filters-distribution",
        "dynamic-filtering.small.max-distinct-values-per-driver",
        "dynamic-filtering.small.max-size-per-driver",
        "dynamic-filtering.small.range-row-limit-per-driver",
        "dynamic-filtering.small.max-size-per-operator",
        "dynamic-filtering.small.max-size-per-filter",
        "dynamic-filtering.small-broadcast.max-distinct-values-per-driver",
        "dynamic-filtering.small-broadcast.max-size-per-driver",
        "dynamic-filtering.small-broadcast.range-row-limit-per-driver",
        "dynamic-filtering.small-broadcast.max-size-per-operator",
        "dynamic-filtering.small-partitioned.max-distinct-values-per-driver",
        "dynamic-filtering.small-partitioned.max-size-per-driver",
        "dynamic-filtering.small-partitioned.range-row-limit-per-driver",
        "dynamic-filtering.small-partitioned.max-size-per-operator",
        "enable-large-dynamic-filters",
        "dynamic-filtering.large-broadcast.max-distinct-values-per-driver",
        "dynamic-filtering.large-broadcast.max-size-per-driver",
        "dynamic-filtering.large-broadcast.range-row-limit-per-driver",
        "dynamic-filtering.large-broadcast.max-size-per-operator",
})
public class DynamicFilterConfig
{
    private boolean enableDynamicFiltering = true;
    private boolean enableDynamicRowFiltering = true;
    private Ratio dynamicRowFilterSelectivityThreshold = Ratio.of(0.7);

    /*
     * dynamic-filtering.* limits are applied when
     * collected over a not pre-partitioned source (when join distribution type is
     * REPLICATED or when FTE is enabled).
     *
     * dynamic-filtering.partitioned.*
     * limits are applied when collected over a pre-partitioned source (when join
     * distribution type is PARTITIONED and FTE is disabled).
     *
     * When FTE is enabled dynamic filters are always collected over non partitioned data,
     * hence the dynamic-filtering.* limits applied.
     */
    private int maxDistinctValuesPerDriver = 50_000;
    private DataSize maxSizePerDriver = DataSize.of(4, MEGABYTE);
    private int rangeRowLimitPerDriver = 100_000;
    private DataSize maxSizePerOperator = DataSize.of(5, MEGABYTE);
    private int partitionedMaxDistinctValuesPerDriver = 20_000;
    private DataSize partitionedMaxSizePerDriver = DataSize.of(200, KILOBYTE);
    private int partitionedRangeRowLimitPerDriver = 30_000;
    private DataSize partitionedMaxSizePerOperator = DataSize.of(5, MEGABYTE);
    private DataSize maxSizePerFilter = DataSize.of(10, MEGABYTE);
    private DynamicFilterWaitPolicy waitPolicy = DynamicFilterWaitPolicy.FIXED;
    private Duration maxWait = new Duration(60, SECONDS);
    private Duration blockingMaxWait = new Duration(10, SECONDS);
    private boolean bloomFilterEnabled;
    private DataSize bloomFilterMaxSize = DataSize.of(16, MEGABYTE);
    private Duration bloomFilterWaitTimeout = new Duration(1, SECONDS);
    private DataSize bloomFilterMaxTotalSizePerQuery = DataSize.of(64, MEGABYTE);
    private DataSize bloomFilterMaxTotalSizePerCoordinator = HeapSizeParser.DEFAULT.parse("5%");

    public boolean isEnableDynamicFiltering()
    {
        return enableDynamicFiltering;
    }

    @Config("enable-dynamic-filtering")
    public DynamicFilterConfig setEnableDynamicFiltering(boolean enableDynamicFiltering)
    {
        this.enableDynamicFiltering = enableDynamicFiltering;
        return this;
    }

    public boolean isEnableDynamicRowFiltering()
    {
        return enableDynamicRowFiltering;
    }

    @Config("enable-dynamic-row-filtering")
    @ConfigDescription("Enable fine-grained filtering of rows in the scan operator using dynamic filters")
    public DynamicFilterConfig setEnableDynamicRowFiltering(boolean enableDynamicRowFiltering)
    {
        this.enableDynamicRowFiltering = enableDynamicRowFiltering;
        return this;
    }

    @NotNull
    @MaxRatio("1")
    public Ratio getDynamicRowFilterSelectivityThreshold()
    {
        return dynamicRowFilterSelectivityThreshold;
    }

    @Config("dynamic-row-filtering.selectivity-threshold")
    @ConfigDescription("Avoid using dynamic row filters when fraction of rows selected is above threshold")
    public DynamicFilterConfig setDynamicRowFilterSelectivityThreshold(Ratio dynamicRowFilterSelectivityThreshold)
    {
        this.dynamicRowFilterSelectivityThreshold = dynamicRowFilterSelectivityThreshold;
        return this;
    }

    @Min(0)
    public int getMaxDistinctValuesPerDriver()
    {
        return maxDistinctValuesPerDriver;
    }

    @LegacyConfig("dynamic-filtering.large.max-distinct-values-per-driver")
    @Config("dynamic-filtering.max-distinct-values-per-driver")
    public DynamicFilterConfig setMaxDistinctValuesPerDriver(int maxDistinctValuesPerDriver)
    {
        this.maxDistinctValuesPerDriver = maxDistinctValuesPerDriver;
        return this;
    }

    public DataSize getMaxSizePerDriver()
    {
        return maxSizePerDriver;
    }

    @LegacyConfig("dynamic-filtering.large.max-size-per-driver")
    @Config("dynamic-filtering.max-size-per-driver")
    public DynamicFilterConfig setMaxSizePerDriver(DataSize maxSizePerDriver)
    {
        this.maxSizePerDriver = maxSizePerDriver;
        return this;
    }

    @Min(0)
    public int getRangeRowLimitPerDriver()
    {
        return rangeRowLimitPerDriver;
    }

    @LegacyConfig("dynamic-filtering.large.range-row-limit-per-driver")
    @Config("dynamic-filtering.range-row-limit-per-driver")
    public DynamicFilterConfig setRangeRowLimitPerDriver(int rangeRowLimitPerDriver)
    {
        this.rangeRowLimitPerDriver = rangeRowLimitPerDriver;
        return this;
    }

    @MaxDataSize("100MB")
    public DataSize getMaxSizePerOperator()
    {
        return maxSizePerOperator;
    }

    @LegacyConfig("dynamic-filtering.large.max-size-per-operator")
    @Config("dynamic-filtering.max-size-per-operator")
    public DynamicFilterConfig setMaxSizePerOperator(DataSize maxSizePerOperator)
    {
        this.maxSizePerOperator = maxSizePerOperator;
        return this;
    }

    @Min(0)
    public int getPartitionedMaxDistinctValuesPerDriver()
    {
        return partitionedMaxDistinctValuesPerDriver;
    }

    @LegacyConfig("dynamic-filtering.large-partitioned.max-distinct-values-per-driver")
    @Config("dynamic-filtering.partitioned.max-distinct-values-per-driver")
    public DynamicFilterConfig setPartitionedMaxDistinctValuesPerDriver(int partitionedMaxDistinctValuesPerDriver)
    {
        this.partitionedMaxDistinctValuesPerDriver = partitionedMaxDistinctValuesPerDriver;
        return this;
    }

    public DataSize getPartitionedMaxSizePerDriver()
    {
        return partitionedMaxSizePerDriver;
    }

    @LegacyConfig("dynamic-filtering.large-partitioned.max-size-per-driver")
    @Config("dynamic-filtering.partitioned.max-size-per-driver")
    public DynamicFilterConfig setPartitionedMaxSizePerDriver(DataSize partitionedMaxSizePerDriver)
    {
        this.partitionedMaxSizePerDriver = partitionedMaxSizePerDriver;
        return this;
    }

    @Min(0)
    public int getPartitionedRangeRowLimitPerDriver()
    {
        return partitionedRangeRowLimitPerDriver;
    }

    @LegacyConfig("dynamic-filtering.large-partitioned.range-row-limit-per-driver")
    @Config("dynamic-filtering.partitioned.range-row-limit-per-driver")
    public DynamicFilterConfig setPartitionedRangeRowLimitPerDriver(int partitionedRangeRowLimitPerDriver)
    {
        this.partitionedRangeRowLimitPerDriver = partitionedRangeRowLimitPerDriver;
        return this;
    }

    @MaxDataSize("50MB")
    public DataSize getPartitionedMaxSizePerOperator()
    {
        return partitionedMaxSizePerOperator;
    }

    @LegacyConfig("dynamic-filtering.large-partitioned.max-size-per-operator")
    @Config("dynamic-filtering.partitioned.max-size-per-operator")
    public DynamicFilterConfig setPartitionedMaxSizePerOperator(DataSize partitionedMaxSizePerOperator)
    {
        this.partitionedMaxSizePerOperator = partitionedMaxSizePerOperator;
        return this;
    }

    @NotNull
    @MaxDataSize("10MB")
    public DataSize getMaxSizePerFilter()
    {
        return maxSizePerFilter;
    }

    @LegacyConfig("dynamic-filtering.large.max-size-per-filter")
    @Config("dynamic-filtering.max-size-per-filter")
    public DynamicFilterConfig setMaxSizePerFilter(DataSize maxSizePerFilter)
    {
        this.maxSizePerFilter = maxSizePerFilter;
        return this;
    }

    @NotNull
    public DynamicFilterWaitPolicy getWaitPolicy()
    {
        return waitPolicy;
    }

    @Config("dynamic-filtering.wait-policy")
    @ConfigDescription("How long table scans wait for dynamic filters before enumerating splits: FIXED waits for the time the connector requests, ADAPTIVE also uses the query plan")
    public DynamicFilterConfig setWaitPolicy(DynamicFilterWaitPolicy waitPolicy)
    {
        this.waitPolicy = waitPolicy;
        return this;
    }

    @NotNull
    @MinDuration("0s")
    public Duration getMaxWait()
    {
        return maxWait;
    }

    @Config("dynamic-filtering.max-wait")
    @ConfigDescription("Under the ADAPTIVE wait policy, maximum time a table scan waits for a dynamic filter: from its first split request when only streaming operators lie between the scan and the join, or from the start of query scheduling when the wait extends the blocking maximum wait. The scan waits at least for the time its connector requests")
    public DynamicFilterConfig setMaxWait(Duration maxWait)
    {
        this.maxWait = maxWait;
        return this;
    }

    @NotNull
    @MinDuration("0s")
    public Duration getBlockingMaxWait()
    {
        return blockingMaxWait;
    }

    @Config("dynamic-filtering.blocking-max-wait")
    @ConfigDescription("Under the ADAPTIVE wait policy, maximum time from the start of query scheduling that a table scan waits for a beneficial dynamic filter when a blocking operator lies between the scan and the join. Unless zero, extended up to the maximum wait while other dynamic filters reduce the build side. The scan waits at least for the time its connector requests")
    public DynamicFilterConfig setBlockingMaxWait(Duration blockingMaxWait)
    {
        this.blockingMaxWait = blockingMaxWait;
        return this;
    }

    public boolean isBloomFilterEnabled()
    {
        return bloomFilterEnabled;
    }

    @Config("dynamic-filtering.bloom-filter.enabled")
    @ConfigDescription("Filter the probe side of partitioned joins before it is shuffled, with a Bloom filter of each join task's build keys")
    public DynamicFilterConfig setBloomFilterEnabled(boolean bloomFilterEnabled)
    {
        this.bloomFilterEnabled = bloomFilterEnabled;
        return this;
    }

    // a task fetches the filters through the exchange client, which reads at most 64 MB, with 1 MB left for their header
    @NotNull
    @MaxDataSize("63MB")
    public DataSize getBloomFilterMaxSize()
    {
        return bloomFilterMaxSize;
    }

    @Config("dynamic-filtering.bloom-filter.max-size")
    @ConfigDescription("Maximum size of the Bloom filters of one join, over all of its partitions")
    public DynamicFilterConfig setBloomFilterMaxSize(DataSize bloomFilterMaxSize)
    {
        this.bloomFilterMaxSize = bloomFilterMaxSize;
        return this;
    }

    @NotNull
    public Duration getBloomFilterWaitTimeout()
    {
        return bloomFilterWaitTimeout;
    }

    @Config("dynamic-filtering.bloom-filter.wait-timeout")
    @ConfigDescription("Maximum time the probe side of a join waits for its Bloom filter before it sends rows unfiltered")
    public DynamicFilterConfig setBloomFilterWaitTimeout(Duration bloomFilterWaitTimeout)
    {
        this.bloomFilterWaitTimeout = bloomFilterWaitTimeout;
        return this;
    }

    @NotNull
    public DataSize getBloomFilterMaxTotalSizePerQuery()
    {
        return bloomFilterMaxTotalSizePerQuery;
    }

    @ConfigHidden
    @Config("dynamic-filtering.bloom-filter.max-total-size-per-query")
    @ConfigDescription("Maximum total size of the Bloom filters of one query that the coordinator holds")
    public DynamicFilterConfig setBloomFilterMaxTotalSizePerQuery(DataSize bloomFilterMaxTotalSizePerQuery)
    {
        this.bloomFilterMaxTotalSizePerQuery = bloomFilterMaxTotalSizePerQuery;
        return this;
    }

    @NotNull
    public DataSize getBloomFilterMaxTotalSizePerCoordinator()
    {
        return bloomFilterMaxTotalSizePerCoordinator;
    }

    @ConfigHidden
    @Config("dynamic-filtering.bloom-filter.max-total-size-per-coordinator")
    @ConfigDescription("Maximum total size of the Bloom filters of all queries that the coordinator holds, as a size or a percentage of the heap")
    public DynamicFilterConfig setBloomFilterMaxTotalSizePerCoordinator(String bloomFilterMaxTotalSizePerCoordinator)
    {
        this.bloomFilterMaxTotalSizePerCoordinator = HeapSizeParser.DEFAULT.parse(bloomFilterMaxTotalSizePerCoordinator);
        return this;
    }

    public enum DynamicFilterWaitPolicy
    {
        /**
         * Table scans wait for dynamic filters for the time their connector requests.
         */
        FIXED,
        /**
         * Table scans also wait longer when the query plan shows that waiting does not delay the query,
         * or predicts that the dynamic filter is worth the delay.
         */
        ADAPTIVE,
    }
}
