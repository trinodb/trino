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
package io.trino.plugin.hudi;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.airlift.units.MaxRatio;
import io.airlift.units.MinRatio;
import io.airlift.units.Ratio;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static io.airlift.units.DataSize.Unit.MEGABYTE;

public class TestHudiConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(HudiConfig.class)
                .setColumnsToHide(ImmutableList.of())
                .setUseParquetColumnNames(true)
                .setSizeBasedSplitWeightsEnabled(true)
                .setStandardSplitWeightSize(DataSize.of(128, MEGABYTE))
                .setMinimumAssignedSplitWeight(Ratio.of(0.05))
                .setMaxSplitsPerSecond(Integer.MAX_VALUE)
                .setMaxOutstandingSplits(1000)
                .setSplitLoaderParallelism(4)
                .setSplitGeneratorParallelism(4)
                .setPerTransactionMetastoreCacheMaximumSize(2000)
                .setQueryPartitionFilterRequired(false)
                .setQueryPartitionFilterRequiredSchemas(ImmutableList.of())
                .setIgnoreAbsentPartitions(false)
                .setMaxSplitSize(DataSize.of(120, MEGABYTE)));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("hudi.columns-to-hide", "_hoodie_record_key")
                .put("hudi.parquet.use-column-names", "false")
                .put("hudi.size-based-split-weights-enabled", "false")
                .put("hudi.standard-split-weight-size", "64MB")
                .put("hudi.minimum-assigned-split-weight", "0.1")
                .put("hudi.max-splits-per-second", "100")
                .put("hudi.max-outstanding-splits", "100")
                .put("hudi.split-loader-parallelism", "16")
                .put("hudi.split-generator-parallelism", "32")
                .put("hudi.per-transaction-metastore-cache-maximum-size", "1000")
                .put("hudi.query-partition-filter-required", "true")
                .put("hudi.query-partition-filter-required-schemas", "foo, bar")
                .put("hudi.ignore-absent-partitions", "true")
                .put("hudi.max-split-size", "128MB")
                .buildOrThrow();

        HudiConfig expected = new HudiConfig()
                .setColumnsToHide(ImmutableList.of("_hoodie_record_key"))
                .setUseParquetColumnNames(false)
                .setSizeBasedSplitWeightsEnabled(false)
                .setStandardSplitWeightSize(DataSize.of(64, MEGABYTE))
                .setMinimumAssignedSplitWeight(Ratio.of(0.1))
                .setMaxSplitsPerSecond(100)
                .setMaxOutstandingSplits(100)
                .setSplitLoaderParallelism(16)
                .setSplitGeneratorParallelism(32)
                .setPerTransactionMetastoreCacheMaximumSize(1000)
                .setQueryPartitionFilterRequired(true)
                .setQueryPartitionFilterRequiredSchemas(ImmutableList.of("foo", "bar"))
                .setIgnoreAbsentPartitions(true)
                .setMaxSplitSize(DataSize.of(128, MEGABYTE));

        assertFullMapping(properties, expected);
    }

    @Test
    public void testMinimumAssignedSplitWeightValidation()
    {
        assertValidates(new HudiConfig().setMinimumAssignedSplitWeight(Ratio.ONE));
        assertFailsValidation(
                new HudiConfig().setMinimumAssignedSplitWeight(Ratio.ZERO),
                "minimumAssignedSplitWeight",
                "must be greater than 0",
                MinRatio.class);
        assertFailsValidation(
                new HudiConfig().setMinimumAssignedSplitWeight(Ratio.of(1.1)),
                "minimumAssignedSplitWeight",
                "must be less than or equal to 1",
                MaxRatio.class);
    }
}
