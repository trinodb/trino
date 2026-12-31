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
package io.trino.plugin.tpch;

import com.google.common.collect.ImmutableMap;
import jakarta.validation.constraints.Min;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestTpchConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(TpchConfig.class)
                .setColumnNaming(ColumnNaming.SIMPLIFIED)
                .setDecimalTypeMapping(DecimalTypeMapping.DOUBLE)
                .setMaxRowsPerPage(1_000_000)
                .setTableScanRedirectionCatalog(null)
                .setTableScanRedirectionSchema(null)
                .setSplitsPerNode("1C")
                .setPartitioningEnabled(true)
                .setPredicatePushdownEnabled(true));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("tpch.column-naming", "STANDARD")
                .put("tpch.double-type-mapping", "DECIMAL")
                .put("tpch.max-rows-per-page", "4096")
                .put("tpch.table-scan-redirection-catalog", "other_catalog")
                .put("tpch.table-scan-redirection-schema", "other_schema")
                .put("tpch.splits-per-node", "2C")
                .put("tpch.partitioning-enabled", "false")
                .put("tpch.predicate-pushdown-enabled", "false")
                .buildOrThrow();

        TpchConfig expected = new TpchConfig()
                .setColumnNaming(ColumnNaming.STANDARD)
                .setDecimalTypeMapping(DecimalTypeMapping.DECIMAL)
                .setMaxRowsPerPage(4096)
                .setTableScanRedirectionCatalog("other_catalog")
                .setTableScanRedirectionSchema("other_schema")
                .setSplitsPerNode("2C")
                .setPartitioningEnabled(false)
                .setPredicatePushdownEnabled(false);

        assertFullMapping(properties, expected);
    }

    @Test
    public void testSplitsPerNodeParsing()
    {
        int cores = Runtime.getRuntime().availableProcessors();

        TpchConfig config = new TpchConfig();
        assertThat(config.getSplitsPerNode()).isEqualTo(cores);
        assertValidates(config);

        config.setSplitsPerNode("4");
        assertThat(config.getSplitsPerNode()).isEqualTo(4);
        assertValidates(config);

        config.setSplitsPerNode("2C");
        assertThat(config.getSplitsPerNode()).isEqualTo(2 * cores);
        assertValidates(config);

        config.setSplitsPerNode("0");
        assertFailsValidation(config, "splitsPerNode", "must be greater than or equal to 1", Min.class);

        assertThatThrownBy(() -> new TpchConfig().setSplitsPerNode("-1"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TpchConfig().setSplitsPerNode("0C"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
