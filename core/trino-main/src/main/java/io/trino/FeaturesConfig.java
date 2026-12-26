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
package io.trino;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.DefunctConfig;
import io.airlift.configuration.LegacyConfig;
import io.airlift.units.DataSize;
import io.airlift.units.MaxDataSize;
import io.airlift.units.MaxRatio;
import io.airlift.units.Ratio;
import io.trino.execution.buffer.CompressionCodec;
import io.trino.plugin.base.configuration.ThreadCountParser;
import io.trino.sql.analyzer.RegexLibrary;
import io.trino.type.LikeLibrary;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import java.nio.file.Path;
import java.util.List;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.sql.analyzer.RegexLibrary.JONI;
import static io.trino.type.LikeLibrary.TRINO;

@DefunctConfig({
        "analyzer.experimental-syntax-enabled",
        "arrayagg.implementation",
        "deprecated.disable-set-properties-security-check-for-create-ddl",
        "deprecated.group-by-uses-equal",
        "deprecated.legacy-char-to-varchar-coercion",
        "deprecated.legacy-join-using",
        "deprecated.legacy-map-subscript",
        "deprecated.legacy-order-by",
        "deprecated.legacy-row-field-ordinal-access",
        "deprecated.legacy-row-to-json-cast",
        "deprecated.legacy-timestamp",
        "deprecated.legacy-unnest-array-rows",
        "deprecated.legacy-update-delete-implementation",
        "deprecated.omit-datetime-type-precision",
        "experimental-syntax-enabled",
        "experimental.aggregation-operator-unspill-memory-limit",
        "experimental.filter-and-project-min-output-page-row-count",
        "experimental.filter-and-project-min-output-page-size",
        "experimental.late-materialization.enabled",
        "experimental.memory-revoking-target",
        "experimental.memory-revoking-threshold",
        "experimental.resource-groups-enabled",
        "experimental.spill-enabled",
        "experimental.spill-order-by",
        "experimental.spill-window-operator",
        "experimental.spiller-max-used-space-threshold",
        "experimental.spiller-spill-path",
        "experimental.spiller-threads",
        "fast-inequality-joins",
        "histogram.implementation",
        "legacy.allow-set-view-authorization",
        "legacy.materialized-view-grace-period",
        "multimapagg.implementation",
        "optimizer.iterative-rule-based-column-pruning",
        "optimizer.processing-optimization",
        "parse-decimal-literals-as-double",
        "resource-group-manager",
        "spill-order-by",
        "spill-window-operator",
})
public class FeaturesConfig
{
    public enum DataIntegrityVerification
    {
        NONE, ABORT, RETRY,
    }

    @VisibleForTesting
    public static final String SPILLER_SPILL_PATH = "spiller-spill-path";
    // With the overhead of the page format, the rows have to fit in the HTTP client's default response limit of 16 MB
    static final String JOIN_HOT_KEY_SALTING_BUILD_SIZE_LIMIT = "15MB";

    private boolean redistributeWrites = true;
    private boolean scaleWriters = true;
    private DataSize writerScalingMinDataProcessed = DataSize.of(120, MEGABYTE);
    private DataSize maxMemoryPerPartitionWriter = DataSize.of(256, MEGABYTE);
    private DataIntegrityVerification exchangeDataIntegrityVerification = DataIntegrityVerification.ABORT;
    /**
     * default value is overwritten for fault tolerant execution in {@link #applyFaultTolerantExecutionDefaults()}}
     */
    private CompressionCodec exchangeCompressionCodec = NONE;
    private boolean exchangeAdaptiveCompressionEnabled;
    private boolean exchangePackedBlockEncodingsEnabled;
    private boolean exchangeVectorizedSerdeEnabled = true;
    private boolean pagesIndexEagerCompactionEnabled;
    private int maxRecursionDepth = 10;

    private int re2JDfaStatesLimit = Integer.MAX_VALUE;
    private int re2JDfaRetries = 5;
    private RegexLibrary regexLibrary = JONI;
    private LikeLibrary likeLibrary = TRINO;
    private boolean spillEnabled;
    private DataSize aggregationOperatorUnspillMemoryLimit = DataSize.of(4, MEGABYTE);
    private List<Path> spillerSpillPaths = ImmutableList.of();
    private Integer spillerThreads;
    private Ratio spillMaxUsedSpaceThreshold = Ratio.of(0.9);
    private Ratio memoryRevokingTarget = Ratio.of(0.5);
    private Ratio memoryRevokingThreshold = Ratio.of(0.9);

    private DataSize filterAndProjectMinOutputPageSize = DataSize.of(500, KILOBYTE);
    private int filterAndProjectMinOutputPageRowCount = 256;
    private int maxGroupingSets = 2048;
    private boolean concurrentMetadataEnabled = true;
    private int concurrentMetadataMaxConcurrency = 16;
    private int concurrentMetadataMaxTotalConcurrency = 64;

    private boolean legacyCatalogRoles;
    private boolean incrementalHashArrayLoadFactorEnabled = true;

    private boolean hideInaccessibleColumns;
    private boolean forceSpillingJoin;
    private boolean joinShortCircuitEnabled = true;
    private boolean joinHotKeySaltingEnabled;
    private DataSize joinHotKeySaltingMaxBuildSize = DataSize.valueOf(JOIN_HOT_KEY_SALTING_BUILD_SIZE_LIMIT);

    private boolean columnarFilterEvaluationEnabled = true;
    private boolean columnarProjectionEnabled = true;
    // TODO before enabling the vectorized filter loops by default, measure them on Graviton3, AMD AVX-512 and Intel AVX2 without AVX-512,
    //  and measure the first pages on AVX2, before the JIT has compiled the loops
    private boolean vectorizedExpressionsEnabled;
    private boolean flatAggregationStateEnabled = true;
    private boolean fusedAggregationUpdateEnabled = true;
    private boolean adaptiveFilterReorderingEnabled = true;
    private boolean flatSortBufferEnabled = true;

    private boolean externalExchangeEncryptionEnabled = true;

    private boolean legacyArithmeticDecimalOperators;

    private boolean legacyVarcharToCharCoercion;

    public boolean isRedistributeWrites()
    {
        return redistributeWrites;
    }

    @Config("redistribute-writes")
    public FeaturesConfig setRedistributeWrites(boolean redistributeWrites)
    {
        this.redistributeWrites = redistributeWrites;
        return this;
    }

    public boolean isScaleWriters()
    {
        return scaleWriters;
    }

    @Config("scale-writers")
    public FeaturesConfig setScaleWriters(boolean scaleWriters)
    {
        this.scaleWriters = scaleWriters;
        return this;
    }

    @NotNull
    public DataSize getWriterScalingMinDataProcessed()
    {
        return writerScalingMinDataProcessed;
    }

    @Config("writer-scaling-min-data-processed")
    @ConfigDescription("Minimum amount of uncompressed output data processed by writers before writer scaling can happen")
    public FeaturesConfig setWriterScalingMinDataProcessed(DataSize writerScalingMinDataProcessed)
    {
        this.writerScalingMinDataProcessed = writerScalingMinDataProcessed;
        return this;
    }

    @Deprecated
    @LegacyConfig(value = "writer-min-size", replacedBy = "writer-scaling-min-data-processed")
    @ConfigDescription("Target minimum size of writer output when scaling writers")
    public FeaturesConfig setWriterMinSize(DataSize writerMinSize)
    {
        this.writerScalingMinDataProcessed = succinctBytes(writerMinSize.toBytes() * 2);
        return this;
    }

    @NotNull
    public DataSize getMaxMemoryPerPartitionWriter()
    {
        return maxMemoryPerPartitionWriter;
    }

    @Config("max-memory-per-partition-writer")
    @ConfigDescription("Estimated maximum memory required per partition writer in a single thread")
    public FeaturesConfig setMaxMemoryPerPartitionWriter(DataSize maxMemoryPerPartitionWriter)
    {
        this.maxMemoryPerPartitionWriter = maxMemoryPerPartitionWriter;
        return this;
    }

    @Min(2)
    public int getRe2JDfaStatesLimit()
    {
        return re2JDfaStatesLimit;
    }

    @Config("re2j.dfa-states-limit")
    public FeaturesConfig setRe2JDfaStatesLimit(int re2JDfaStatesLimit)
    {
        this.re2JDfaStatesLimit = re2JDfaStatesLimit;
        return this;
    }

    @Min(0)
    public int getRe2JDfaRetries()
    {
        return re2JDfaRetries;
    }

    @Config("re2j.dfa-retries")
    public FeaturesConfig setRe2JDfaRetries(int re2JDfaRetries)
    {
        this.re2JDfaRetries = re2JDfaRetries;
        return this;
    }

    public RegexLibrary getRegexLibrary()
    {
        return regexLibrary;
    }

    @Config("regex-library")
    @LegacyConfig("deprecated.regex-library")
    @ConfigDescription("Regular expression library to use")
    public FeaturesConfig setRegexLibrary(RegexLibrary regexLibrary)
    {
        this.regexLibrary = regexLibrary;
        return this;
    }

    public LikeLibrary getLikeLibrary()
    {
        return likeLibrary;
    }

    @Config("like-library")
    @ConfigDescription("LIKE pattern matching library to use")
    public FeaturesConfig setLikeLibrary(LikeLibrary likeLibrary)
    {
        this.likeLibrary = likeLibrary;
        return this;
    }

    public boolean isSpillEnabled()
    {
        return spillEnabled;
    }

    @Config("spill-enabled")
    public FeaturesConfig setSpillEnabled(boolean spillEnabled)
    {
        this.spillEnabled = spillEnabled;
        return this;
    }

    public DataSize getAggregationOperatorUnspillMemoryLimit()
    {
        return aggregationOperatorUnspillMemoryLimit;
    }

    @Config("aggregation-operator-unspill-memory-limit")
    public FeaturesConfig setAggregationOperatorUnspillMemoryLimit(DataSize aggregationOperatorUnspillMemoryLimit)
    {
        this.aggregationOperatorUnspillMemoryLimit = aggregationOperatorUnspillMemoryLimit;
        return this;
    }

    public List<Path> getSpillerSpillPaths()
    {
        return spillerSpillPaths;
    }

    @Config("spiller-spill-path")
    public FeaturesConfig setSpillerSpillPaths(List<String> spillPaths)
    {
        this.spillerSpillPaths = spillPaths.stream()
                .map(Path::of)
                .collect(toImmutableList());
        return this;
    }

    @Min(1)
    public int getSpillerThreads()
    {
        if (spillerThreads == null) {
            // Higher default concurrency allows to saturate spill disks better in case of multiple spill locations.
            return Math.max(spillerSpillPaths.size() * 2, 4);
        }
        return spillerThreads;
    }

    @Config("spiller-threads")
    public FeaturesConfig setSpillerThreads(String spillerThreads)
    {
        this.spillerThreads = ThreadCountParser.DEFAULT.parse(spillerThreads);
        return this;
    }

    @NotNull
    @MaxRatio("1")
    public Ratio getMemoryRevokingThreshold()
    {
        return memoryRevokingThreshold;
    }

    @Config("memory-revoking-threshold")
    @ConfigDescription("Revoke memory when memory pool is filled over threshold")
    public FeaturesConfig setMemoryRevokingThreshold(Ratio memoryRevokingThreshold)
    {
        this.memoryRevokingThreshold = memoryRevokingThreshold;
        return this;
    }

    @NotNull
    @MaxRatio("1")
    public Ratio getMemoryRevokingTarget()
    {
        return memoryRevokingTarget;
    }

    @Config("memory-revoking-target")
    @ConfigDescription("When revoking memory, try to revoke so much that pool is filled below target at the end")
    public FeaturesConfig setMemoryRevokingTarget(Ratio memoryRevokingTarget)
    {
        this.memoryRevokingTarget = memoryRevokingTarget;
        return this;
    }

    @NotNull
    @MaxRatio("1")
    public Ratio getSpillMaxUsedSpaceThreshold()
    {
        return spillMaxUsedSpaceThreshold;
    }

    @Config("spiller-max-used-space-threshold")
    @ConfigDescription("Fraction of the disk of a spill path that may be in use")
    public FeaturesConfig setSpillMaxUsedSpaceThreshold(Ratio spillMaxUsedSpaceThreshold)
    {
        this.spillMaxUsedSpaceThreshold = spillMaxUsedSpaceThreshold;
        return this;
    }

    @Deprecated
    @LegacyConfig(value = "exchange.compression-enabled", replacedBy = "exchange.compression-codec")
    public FeaturesConfig setExchangeCompressionEnabled(boolean exchangeCompressionEnabled)
    {
        this.exchangeCompressionCodec = exchangeCompressionEnabled ? LZ4 : NONE;
        return this;
    }

    public CompressionCodec getExchangeCompressionCodec()
    {
        return exchangeCompressionCodec;
    }

    @Config("exchange.compression-codec")
    @ConfigDescription("Compression codec used for data in exchanges")
    public FeaturesConfig setExchangeCompressionCodec(CompressionCodec exchangeCompressionCodec)
    {
        this.exchangeCompressionCodec = exchangeCompressionCodec;
        return this;
    }

    public boolean isExchangeAdaptiveCompressionEnabled()
    {
        return exchangeAdaptiveCompressionEnabled;
    }

    @Config("exchange.adaptive-compression-enabled")
    @ConfigDescription("Skip compressing exchange data where earlier data of the same stream did not compress")
    public FeaturesConfig setExchangeAdaptiveCompressionEnabled(boolean exchangeAdaptiveCompressionEnabled)
    {
        this.exchangeAdaptiveCompressionEnabled = exchangeAdaptiveCompressionEnabled;
        return this;
    }

    public boolean isExchangePackedBlockEncodingsEnabled()
    {
        return exchangePackedBlockEncodingsEnabled;
    }

    @Config("exchange.packed-block-encodings.enabled")
    @ConfigDescription("Serialize exchange data with packed block encodings")
    public FeaturesConfig setExchangePackedBlockEncodingsEnabled(boolean exchangePackedBlockEncodingsEnabled)
    {
        this.exchangePackedBlockEncodingsEnabled = exchangePackedBlockEncodingsEnabled;
        return this;
    }

    @Config("exchange.experimental.vectorized-serde.enabled")
    @ConfigDescription("Enable using Java Vector API for faster serialization and deserialization of exchange data")
    public FeaturesConfig setExchangeVectorizedSerdeEnabled(boolean exchangeVectorizedSerdeEnabled)
    {
        this.exchangeVectorizedSerdeEnabled = exchangeVectorizedSerdeEnabled;
        return this;
    }

    public boolean isExchangeVectorizedSerdeEnabled()
    {
        return exchangeVectorizedSerdeEnabled;
    }

    public DataIntegrityVerification getExchangeDataIntegrityVerification()
    {
        return exchangeDataIntegrityVerification;
    }

    @Config("exchange.data-integrity-verification")
    public FeaturesConfig setExchangeDataIntegrityVerification(DataIntegrityVerification exchangeDataIntegrityVerification)
    {
        this.exchangeDataIntegrityVerification = exchangeDataIntegrityVerification;
        return this;
    }

    public boolean isPagesIndexEagerCompactionEnabled()
    {
        return pagesIndexEagerCompactionEnabled;
    }

    @Config("pages-index.eager-compaction-enabled")
    public FeaturesConfig setPagesIndexEagerCompactionEnabled(boolean pagesIndexEagerCompactionEnabled)
    {
        this.pagesIndexEagerCompactionEnabled = pagesIndexEagerCompactionEnabled;
        return this;
    }

    @MaxDataSize("1MB")
    public DataSize getFilterAndProjectMinOutputPageSize()
    {
        return filterAndProjectMinOutputPageSize;
    }

    @Config("filter-and-project-min-output-page-size")
    public FeaturesConfig setFilterAndProjectMinOutputPageSize(DataSize filterAndProjectMinOutputPageSize)
    {
        this.filterAndProjectMinOutputPageSize = filterAndProjectMinOutputPageSize;
        return this;
    }

    @Min(0)
    public int getFilterAndProjectMinOutputPageRowCount()
    {
        return filterAndProjectMinOutputPageRowCount;
    }

    @Config("filter-and-project-min-output-page-row-count")
    public FeaturesConfig setFilterAndProjectMinOutputPageRowCount(int filterAndProjectMinOutputPageRowCount)
    {
        this.filterAndProjectMinOutputPageRowCount = filterAndProjectMinOutputPageRowCount;
        return this;
    }

    public int getMaxRecursionDepth()
    {
        return maxRecursionDepth;
    }

    @Config("max-recursion-depth")
    @ConfigDescription("Maximum recursion depth for recursive common table expression")
    public FeaturesConfig setMaxRecursionDepth(int maxRecursionDepth)
    {
        this.maxRecursionDepth = maxRecursionDepth;
        return this;
    }

    public int getMaxGroupingSets()
    {
        return maxGroupingSets;
    }

    @Config("analyzer.max-grouping-sets")
    public FeaturesConfig setMaxGroupingSets(int maxGroupingSets)
    {
        this.maxGroupingSets = maxGroupingSets;
        return this;
    }

    public boolean isConcurrentMetadataEnabled()
    {
        return concurrentMetadataEnabled;
    }

    @Config("concurrent-metadata.enabled")
    @ConfigDescription("Look up the tables of a query and their statistics concurrently, in catalogs that support it")
    public FeaturesConfig setConcurrentMetadataEnabled(boolean concurrentMetadataEnabled)
    {
        this.concurrentMetadataEnabled = concurrentMetadataEnabled;
        return this;
    }

    @Min(1)
    public int getConcurrentMetadataMaxConcurrency()
    {
        return concurrentMetadataMaxConcurrency;
    }

    @Config("concurrent-metadata.max-concurrency")
    @ConfigDescription("Maximum number of concurrent metadata lookups for a query")
    public FeaturesConfig setConcurrentMetadataMaxConcurrency(int concurrentMetadataMaxConcurrency)
    {
        this.concurrentMetadataMaxConcurrency = concurrentMetadataMaxConcurrency;
        return this;
    }

    @Min(1)
    public int getConcurrentMetadataMaxTotalConcurrency()
    {
        return concurrentMetadataMaxTotalConcurrency;
    }

    @Config("concurrent-metadata.max-total-concurrency")
    @ConfigDescription("Maximum number of concurrent metadata lookups across all queries")
    public FeaturesConfig setConcurrentMetadataMaxTotalConcurrency(int concurrentMetadataMaxTotalConcurrency)
    {
        this.concurrentMetadataMaxTotalConcurrency = concurrentMetadataMaxTotalConcurrency;
        return this;
    }

    public boolean isLegacyCatalogRoles()
    {
        return legacyCatalogRoles;
    }

    @Config("deprecated.legacy-catalog-roles")
    @ConfigDescription("Enable legacy role management syntax that assumed all roles are catalog scoped")
    public FeaturesConfig setLegacyCatalogRoles(boolean legacyCatalogRoles)
    {
        this.legacyCatalogRoles = legacyCatalogRoles;
        return this;
    }

    public boolean isLegacyVarcharToCharCoercion()
    {
        return legacyVarcharToCharCoercion;
    }

    @Config("deprecated.legacy-varchar-to-char-coercion")
    @ConfigDescription("Implicitly coerce varchar to char, instead of char to varchar")
    public FeaturesConfig setLegacyVarcharToCharCoercion(boolean legacyVarcharToCharCoercion)
    {
        this.legacyVarcharToCharCoercion = legacyVarcharToCharCoercion;
        return this;
    }

    @Deprecated
    public boolean isIncrementalHashArrayLoadFactorEnabled()
    {
        return incrementalHashArrayLoadFactorEnabled;
    }

    @Deprecated
    @Config("incremental-hash-array-load-factor.enabled")
    @ConfigDescription("Use smaller load factor for small hash arrays in order to improve performance")
    public FeaturesConfig setIncrementalHashArrayLoadFactorEnabled(boolean incrementalHashArrayLoadFactorEnabled)
    {
        this.incrementalHashArrayLoadFactorEnabled = incrementalHashArrayLoadFactorEnabled;
        return this;
    }

    public boolean isHideInaccessibleColumns()
    {
        return hideInaccessibleColumns;
    }

    @Config("hide-inaccessible-columns")
    @ConfigDescription("When enabled non-accessible columns are silently filtered from results from SELECT * statements")
    public FeaturesConfig setHideInaccessibleColumns(boolean hideInaccessibleColumns)
    {
        this.hideInaccessibleColumns = hideInaccessibleColumns;
        return this;
    }

    public boolean isForceSpillingJoin()
    {
        return forceSpillingJoin;
    }

    @Config("force-spilling-join-operator")
    @ConfigDescription("Force spilling join operator in favour of the non-spilling one even when there is no spill")
    public FeaturesConfig setForceSpillingJoin(boolean forceSpillingJoin)
    {
        this.forceSpillingJoin = forceSpillingJoin;
        return this;
    }

    public boolean isJoinShortCircuitEnabled()
    {
        return joinShortCircuitEnabled;
    }

    @Config("join-short-circuit-enabled")
    @ConfigDescription("Stop reading one side of a join once the other side turns out to be empty")
    public FeaturesConfig setJoinShortCircuitEnabled(boolean joinShortCircuitEnabled)
    {
        this.joinShortCircuitEnabled = joinShortCircuitEnabled;
        return this;
    }

    public boolean isJoinHotKeySaltingEnabled()
    {
        return joinHotKeySaltingEnabled;
    }

    @Config("experimental.join-hot-key-salting-enabled")
    @ConfigDescription("Spread the probe rows of a very frequent key over several tasks of a partitioned join")
    public FeaturesConfig setJoinHotKeySaltingEnabled(boolean joinHotKeySaltingEnabled)
    {
        this.joinHotKeySaltingEnabled = joinHotKeySaltingEnabled;
        return this;
    }

    @NotNull
    @MaxDataSize(JOIN_HOT_KEY_SALTING_BUILD_SIZE_LIMIT)
    public DataSize getJoinHotKeySaltingMaxBuildSize()
    {
        return joinHotKeySaltingMaxBuildSize;
    }

    @Config("experimental.join-hot-key-salting-max-build-size")
    @ConfigDescription("Maximum size of the build rows of a key that are copied to other tasks to spread the key's probe rows, at most " + JOIN_HOT_KEY_SALTING_BUILD_SIZE_LIMIT)
    public FeaturesConfig setJoinHotKeySaltingMaxBuildSize(DataSize joinHotKeySaltingMaxBuildSize)
    {
        this.joinHotKeySaltingMaxBuildSize = joinHotKeySaltingMaxBuildSize;
        return this;
    }

    public boolean isColumnarFilterEvaluationEnabled()
    {
        return columnarFilterEvaluationEnabled;
    }

    @Config("experimental.columnar-filter-evaluation.enabled")
    @ConfigDescription("Enables columnar evaluation of filters")
    public FeaturesConfig setColumnarFilterEvaluationEnabled(boolean columnarFilterEvaluationEnabled)
    {
        this.columnarFilterEvaluationEnabled = columnarFilterEvaluationEnabled;
        return this;
    }

    public boolean isColumnarProjectionEnabled()
    {
        return columnarProjectionEnabled;
    }

    @Config("experimental.columnar-projection.enabled")
    @ConfigDescription("Enables columnar evaluation of projections")
    public FeaturesConfig setColumnarProjectionEnabled(boolean columnarProjectionEnabled)
    {
        this.columnarProjectionEnabled = columnarProjectionEnabled;
        return this;
    }

    public boolean isVectorizedExpressionsEnabled()
    {
        return vectorizedExpressionsEnabled;
    }

    @Config("experimental.vectorized-expressions.enabled")
    @ConfigDescription("Evaluates supported filters and projections many rows at a time, with vector instructions where the hardware supports them; requires columnar evaluation")
    public FeaturesConfig setVectorizedExpressionsEnabled(boolean vectorizedExpressionsEnabled)
    {
        this.vectorizedExpressionsEnabled = vectorizedExpressionsEnabled;
        return this;
    }

    public boolean isFlatAggregationStateEnabled()
    {
        return flatAggregationStateEnabled;
    }

    @Config("experimental.flat-aggregation-state.enabled")
    @ConfigDescription("Store eligible fixed-width hash aggregation states in one flat row per group")
    public FeaturesConfig setFlatAggregationStateEnabled(boolean flatAggregationStateEnabled)
    {
        this.flatAggregationStateEnabled = flatAggregationStateEnabled;
        return this;
    }

    public boolean isFusedAggregationUpdateEnabled()
    {
        return fusedAggregationUpdateEnabled;
    }

    @Config("experimental.fused-aggregation-update.enabled")
    @ConfigDescription("Update the flat states of hash aggregations together in generated loops; requires flat aggregation state")
    public FeaturesConfig setFusedAggregationUpdateEnabled(boolean fusedAggregationUpdateEnabled)
    {
        this.fusedAggregationUpdateEnabled = fusedAggregationUpdateEnabled;
        return this;
    }

    public boolean isAdaptiveFilterReorderingEnabled()
    {
        return adaptiveFilterReorderingEnabled;
    }

    @Config("experimental.adaptive-filter-reordering.enabled")
    @ConfigDescription("Reorder conjunctive/disjunctive filter terms at runtime based on observed selectivity and performance")
    public FeaturesConfig setAdaptiveFilterReorderingEnabled(boolean adaptiveFilterReorderingEnabled)
    {
        this.adaptiveFilterReorderingEnabled = adaptiveFilterReorderingEnabled;
        return this;
    }

    public boolean isFlatSortBufferEnabled()
    {
        return flatSortBufferEnabled;
    }

    @Config("experimental.flat-sort-buffer.enabled")
    @ConfigDescription("Use a flat sort buffer where supported")
    public FeaturesConfig setFlatSortBufferEnabled(boolean flatSortBufferEnabled)
    {
        this.flatSortBufferEnabled = flatSortBufferEnabled;
        return this;
    }

    public boolean isExternalExchangeEncryptionEnabled()
    {
        return externalExchangeEncryptionEnabled;
    }

    @Config("external-exchange-encryption-enabled")
    @LegacyConfig({"fault-tolerant-execution-exchange-encryption-enabled", "fault-tolerant-execution.exchange-encryption-enabled"})
    public FeaturesConfig setExternalExchangeEncryptionEnabled(boolean externalExchangeEncryptionEnabled)
    {
        this.externalExchangeEncryptionEnabled = externalExchangeEncryptionEnabled;
        return this;
    }

    public void applyFaultTolerantExecutionDefaults()
    {
        exchangeCompressionCodec = LZ4;
    }

    public boolean isLegacyArithmeticDecimalOperators()
    {
        return legacyArithmeticDecimalOperators;
    }

    @Config("deprecated.legacy-arithmetic-decimal-operators")
    public FeaturesConfig setLegacyArithmeticDecimalOperators(boolean value)
    {
        this.legacyArithmeticDecimalOperators = value;
        return this;
    }
}
