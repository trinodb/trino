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
package io.trino.sql.analyzer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.configuration.ConfigurationFactory;
import io.airlift.units.DataSize;
import io.airlift.units.MaxRatio;
import io.airlift.units.Ratio;
import io.trino.FeaturesConfig;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.type.LikeLibrary;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.CompressionCodec.ZSTD;
import static io.trino.sql.analyzer.RegexLibrary.JONI;
import static io.trino.sql.analyzer.RegexLibrary.REGULATOR;
import static io.trino.type.LikeLibrary.TRINO;
import static org.assertj.core.api.Assertions.assertThat;

public class TestFeaturesConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(FeaturesConfig.class)
                .setRedistributeWrites(true)
                .setScaleWriters(true)
                .setWriterScalingMinDataProcessed(DataSize.of(120, MEGABYTE))
                .setMaxMemoryPerPartitionWriter(DataSize.of(256, MEGABYTE))
                .setRegexLibrary(JONI)
                .setLikeLibrary(TRINO)
                .setRe2JDfaStatesLimit(Integer.MAX_VALUE)
                .setRe2JDfaRetries(5)
                .setSpillEnabled(false)
                .setAggregationOperatorUnspillMemoryLimit(DataSize.valueOf("4MB"))
                .setSpillerSpillPaths(ImmutableList.of())
                .setSpillerThreads("4")
                .setSpillMaxUsedSpaceThreshold(Ratio.of(0.9))
                .setMemoryRevokingThreshold(Ratio.of(0.9))
                .setMemoryRevokingTarget(Ratio.of(0.5))
                .setExchangeCompressionCodec(NONE)
                .setExchangeAdaptiveCompressionEnabled(false)
                .setExchangePackedBlockEncodingsEnabled(false)
                .setExchangeVectorizedSerdeEnabled(true)
                .setExchangeDataIntegrityVerification(DataIntegrityVerification.ABORT)
                .setPagesIndexEagerCompactionEnabled(false)
                .setFilterAndProjectMinOutputPageSize(DataSize.of(500, KILOBYTE))
                .setFilterAndProjectMinOutputPageRowCount(256)
                .setMaxRecursionDepth(10)
                .setMaxGroupingSets(2048)
                .setConcurrentMetadataEnabled(true)
                .setConcurrentMetadataMaxConcurrency(16)
                .setConcurrentMetadataMaxTotalConcurrency(64)
                .setLegacyCatalogRoles(false)
                .setIncrementalHashArrayLoadFactorEnabled(true)
                .setHideInaccessibleColumns(false)
                .setForceSpillingJoin(false)
                .setJoinShortCircuitEnabled(true)
                .setJoinHotKeySaltingEnabled(false)
                .setJoinHotKeySaltingMaxBuildSize(DataSize.of(15, MEGABYTE))
                .setColumnarFilterEvaluationEnabled(true)
                .setColumnarProjectionEnabled(true)
                .setVectorizedExpressionsEnabled(false)
                .setFlatAggregationStateEnabled(true)
                .setFusedAggregationUpdateEnabled(true)
                .setAdaptiveFilterReorderingEnabled(true)
                .setFlatSortBufferEnabled(true)
                .setLegacyArithmeticDecimalOperators(false)
                .setLegacyVarcharToCharCoercion(false)
                .setExternalExchangeEncryptionEnabled(true));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("redistribute-writes", "false")
                .put("scale-writers", "false")
                .put("writer-scaling-min-data-processed", "4GB")
                .put("max-memory-per-partition-writer", "4GB")
                .put("regex-library", "REGULATOR")
                .put("like-library", "REGULATOR")
                .put("re2j.dfa-states-limit", "42")
                .put("re2j.dfa-retries", "42")
                .put("spill-enabled", "true")
                .put("aggregation-operator-unspill-memory-limit", "100MB")
                .put("spiller-spill-path", "/tmp/custom/spill/path1,/tmp/custom/spill/path2")
                .put("spiller-threads", "42")
                .put("spiller-max-used-space-threshold", "80%")
                .put("memory-revoking-threshold", "0.2")
                .put("memory-revoking-target", "0.8")
                .put("exchange.compression-codec", "ZSTD")
                .put("exchange.adaptive-compression-enabled", "true")
                .put("exchange.packed-block-encodings.enabled", "true")
                .put("exchange.experimental.vectorized-serde.enabled", "false")
                .put("exchange.data-integrity-verification", "RETRY")
                .put("pages-index.eager-compaction-enabled", "true")
                .put("filter-and-project-min-output-page-size", "1MB")
                .put("filter-and-project-min-output-page-row-count", "2048")
                .put("max-recursion-depth", "8")
                .put("analyzer.max-grouping-sets", "2047")
                .put("concurrent-metadata.enabled", "false")
                .put("concurrent-metadata.max-concurrency", "4")
                .put("concurrent-metadata.max-total-concurrency", "8")
                .put("deprecated.legacy-catalog-roles", "true")
                .put("incremental-hash-array-load-factor.enabled", "false")
                .put("hide-inaccessible-columns", "true")
                .put("force-spilling-join-operator", "true")
                .put("join-short-circuit-enabled", "false")
                .put("experimental.join-hot-key-salting-enabled", "true")
                .put("experimental.join-hot-key-salting-max-build-size", "4MB")
                .put("experimental.columnar-filter-evaluation.enabled", "false")
                .put("experimental.columnar-projection.enabled", "false")
                .put("experimental.vectorized-expressions.enabled", "true")
                .put("experimental.flat-aggregation-state.enabled", "false")
                .put("experimental.fused-aggregation-update.enabled", "false")
                .put("experimental.adaptive-filter-reordering.enabled", "false")
                .put("experimental.flat-sort-buffer.enabled", "false")
                .put("deprecated.legacy-arithmetic-decimal-operators", "true")
                .put("deprecated.legacy-varchar-to-char-coercion", "true")
                .put("external-exchange-encryption-enabled", "false")
                .buildOrThrow();

        FeaturesConfig expected = new FeaturesConfig()
                .setRedistributeWrites(false)
                .setScaleWriters(false)
                .setWriterScalingMinDataProcessed(DataSize.of(4, GIGABYTE))
                .setMaxMemoryPerPartitionWriter(DataSize.of(4, GIGABYTE))
                .setRegexLibrary(REGULATOR)
                .setLikeLibrary(LikeLibrary.REGULATOR)
                .setRe2JDfaStatesLimit(42)
                .setRe2JDfaRetries(42)
                .setSpillEnabled(true)
                .setAggregationOperatorUnspillMemoryLimit(DataSize.valueOf("100MB"))
                .setSpillerSpillPaths(ImmutableList.of("/tmp/custom/spill/path1", "/tmp/custom/spill/path2"))
                .setSpillerThreads("42")
                .setSpillMaxUsedSpaceThreshold(Ratio.of(0.8))
                .setMemoryRevokingThreshold(Ratio.of(0.2))
                .setMemoryRevokingTarget(Ratio.of(0.8))
                .setExchangeCompressionCodec(ZSTD)
                .setExchangeAdaptiveCompressionEnabled(true)
                .setExchangePackedBlockEncodingsEnabled(true)
                .setExchangeVectorizedSerdeEnabled(false)
                .setExchangeDataIntegrityVerification(DataIntegrityVerification.RETRY)
                .setPagesIndexEagerCompactionEnabled(true)
                .setFilterAndProjectMinOutputPageSize(DataSize.of(1, MEGABYTE))
                .setFilterAndProjectMinOutputPageRowCount(2048)
                .setMaxRecursionDepth(8)
                .setMaxGroupingSets(2047)
                .setConcurrentMetadataEnabled(false)
                .setConcurrentMetadataMaxConcurrency(4)
                .setConcurrentMetadataMaxTotalConcurrency(8)
                .setLegacyCatalogRoles(true)
                .setIncrementalHashArrayLoadFactorEnabled(false)
                .setHideInaccessibleColumns(true)
                .setForceSpillingJoin(true)
                .setJoinShortCircuitEnabled(false)
                .setJoinHotKeySaltingEnabled(true)
                .setJoinHotKeySaltingMaxBuildSize(DataSize.of(4, MEGABYTE))
                .setColumnarFilterEvaluationEnabled(false)
                .setColumnarProjectionEnabled(false)
                .setVectorizedExpressionsEnabled(true)
                .setFlatAggregationStateEnabled(false)
                .setFusedAggregationUpdateEnabled(false)
                .setAdaptiveFilterReorderingEnabled(false)
                .setFlatSortBufferEnabled(false)
                .setLegacyArithmeticDecimalOperators(true)
                .setLegacyVarcharToCharCoercion(true)
                .setExternalExchangeEncryptionEnabled(false);
        assertFullMapping(properties, expected);
    }

    @Test
    public void testRatioValidation()
    {
        assertValidates(new FeaturesConfig()
                .setMemoryRevokingThreshold(Ratio.ONE)
                .setMemoryRevokingTarget(Ratio.ZERO)
                .setSpillMaxUsedSpaceThreshold(Ratio.ONE));

        assertFailsValidation(
                new FeaturesConfig().setMemoryRevokingThreshold(Ratio.of(1.1)),
                "memoryRevokingThreshold",
                "must be less than or equal to 1",
                MaxRatio.class);
        assertFailsValidation(
                new FeaturesConfig().setMemoryRevokingTarget(Ratio.of(1.1)),
                "memoryRevokingTarget",
                "must be less than or equal to 1",
                MaxRatio.class);
        assertFailsValidation(
                new FeaturesConfig().setSpillMaxUsedSpaceThreshold(Ratio.of(1.1)),
                "spillMaxUsedSpaceThreshold",
                "must be less than or equal to 1",
                MaxRatio.class);
    }

    @Test
    public void testLegacyRegexLibraryProperty()
    {
        for (RegexLibrary library : RegexLibrary.values()) {
            FeaturesConfig config = new ConfigurationFactory(ImmutableMap.of("deprecated.regex-library", library.name()))
                    .build(FeaturesConfig.class);
            assertThat(config.getRegexLibrary()).isEqualTo(library);
        }
    }
}
