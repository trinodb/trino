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
package io.trino.server;

import com.google.common.collect.ImmutableMap;
import com.google.inject.Key;
import io.airlift.units.DataSize;
import io.trino.FeaturesConfig;
import io.trino.execution.DynamicFilterConfig;
import io.trino.memory.MemoryManagerConfig;
import io.trino.memory.NodeMemoryConfig;
import io.trino.memory.NodeMemoryConfig.V2BudgetMode;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.sql.planner.OptimizerConfig;
import io.trino.type.LikeLibrary;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.util.Map;

import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.DynamicFilterConfig.DynamicFilterWaitPolicy.ADAPTIVE;
import static io.trino.execution.DynamicFilterConfig.DynamicFilterWaitPolicy.FIXED;
import static io.trino.sql.analyzer.RegexLibrary.JONI;
import static io.trino.sql.analyzer.RegexLibrary.REGULATOR;
import static org.assertj.core.api.Assertions.assertThat;

final class TestV2DefaultsModule
{
    @ParameterizedTest
    @CsvSource({
            "false, true",
            // V2 does not run tasks without the thread-per-driver scheduler
            "true, false",
    })
    void testDefaultsWithoutV2Tasks(String v2Enabled, String threadPerDriverEnabled)
            throws IOException
    {
        try (TestingTrinoServer server = createServer(ImmutableMap.of(
                "experimental.v2-execution-enabled", v2Enabled,
                "experimental.thread-per-driver-scheduler-enabled", threadPerDriverEnabled))) {
            assertThat(Defaults.of(server)).usingRecursiveComparison()
                    .ignoringFields("optimizer.ignoreStatsCalculatorFailures")
                    .isEqualTo(new Defaults(new FeaturesConfig(), new OptimizerConfig(), new DynamicFilterConfig(), new MemoryManagerConfig(), new NodeMemoryConfig()));
        }
    }

    @Test
    void testV2Defaults()
            throws IOException
    {
        try (TestingTrinoServer server = createServer(ImmutableMap.of("experimental.v2-execution-enabled", "true"))) {
            Defaults defaults = Defaults.of(server);
            assertThat(defaults.features().getRegexLibrary()).isEqualTo(REGULATOR);
            assertThat(defaults.features().getLikeLibrary()).isEqualTo(LikeLibrary.REGULATOR);
            assertThat(defaults.features().isExchangePackedBlockEncodingsEnabled()).isTrue();
            assertThat(defaults.optimizer().isShareCommonFragments()).isTrue();
            assertThat(defaults.dynamicFilter().getWaitPolicy()).isEqualTo(ADAPTIVE);
            assertThat(defaults.memoryManager().getMaxQueryMemory()).isEmpty();
            assertThat(defaults.memoryManager().getMaxQueryTotalMemory()).isEmpty();
            assertThat(defaults.nodeMemory().getV2BudgetMode()).isEqualTo(V2BudgetMode.ELASTIC);
            assertThat(defaults.nodeMemory().configuredMaxQueryMemoryPerNode()).isEmpty();
        }
    }

    @Test
    void testConfiguredValuesWin()
            throws IOException
    {
        try (TestingTrinoServer server = createServer(ImmutableMap.<String, String>builder()
                .put("experimental.v2-execution-enabled", "true")
                .put("regex-library", "JONI")
                .put("like-library", "TRINO")
                .put("exchange.packed-block-encodings.enabled", "false")
                .put("optimizer.share-common-fragments", "false")
                .put("dynamic-filtering.wait-policy", "FIXED")
                .put("query.max-memory", "3GB")
                .put("query.max-memory-per-node", "10MB")
                .put("experimental.v2-budget-mode", "FIXED")
                .buildOrThrow())) {
            Defaults defaults = Defaults.of(server);
            assertThat(defaults.features().getRegexLibrary()).isEqualTo(JONI);
            assertThat(defaults.features().getLikeLibrary()).isEqualTo(LikeLibrary.TRINO);
            assertThat(defaults.features().isExchangePackedBlockEncodingsEnabled()).isFalse();
            assertThat(defaults.optimizer().isShareCommonFragments()).isFalse();
            assertThat(defaults.dynamicFilter().getWaitPolicy()).isEqualTo(FIXED);
            assertThat(defaults.memoryManager().getMaxQueryMemory()).contains(DataSize.of(3, GIGABYTE));
            assertThat(defaults.memoryManager().getMaxQueryTotalMemory()).contains(DataSize.of(6, GIGABYTE));
            assertThat(defaults.nodeMemory().getV2BudgetMode()).isEqualTo(V2BudgetMode.FIXED);
            assertThat(defaults.nodeMemory().configuredMaxQueryMemoryPerNode()).contains(DataSize.of(10, MEGABYTE));
        }
    }

    private static TestingTrinoServer createServer(Map<String, String> properties)
    {
        return TestingTrinoServer.builder().setProperties(properties).build();
    }

    private record Defaults(
            FeaturesConfig features,
            OptimizerConfig optimizer,
            DynamicFilterConfig dynamicFilter,
            MemoryManagerConfig memoryManager,
            NodeMemoryConfig nodeMemory)
    {
        static Defaults of(TestingTrinoServer server)
        {
            return new Defaults(
                    server.getInstance(Key.get(FeaturesConfig.class)),
                    server.getInstance(Key.get(OptimizerConfig.class)),
                    server.getInstance(Key.get(DynamicFilterConfig.class)),
                    server.getInstance(Key.get(MemoryManagerConfig.class)),
                    server.getInstance(Key.get(NodeMemoryConfig.class)));
        }
    }
}
