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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Key;
import io.airlift.units.DataSize;
import io.trino.FeaturesConfig;
import io.trino.execution.v2.spill.LocalSpillStorage;
import io.trino.execution.v2.spill.SpillSegmentStore;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spiller.NodeSpillConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestLocalStorageModule
{
    private static final Map<String, String> V2 = ImmutableMap.of("experimental.v2-execution-enabled", "true");

    @TempDir
    private Path directory;

    @Test
    void testPathTurnsOnSpill()
            throws IOException
    {
        Path first = Files.createDirectory(directory.resolve("first"));
        Path second = Files.createDirectory(directory.resolve("second"));
        try (TestingTrinoServer server = server(V2, ImmutableMap.of("node.local-storage-path", first + "," + second))) {
            FeaturesConfig featuresConfig = server.getInstance(Key.get(FeaturesConfig.class));
            assertThat(featuresConfig.isSpillEnabled()).isTrue();
            assertThat(featuresConfig.getSpillerSpillPaths()).containsExactly(first.resolve("spill"), second.resolve("spill"));
            // Both directories are on the same disk
            DataSize capacity = DataSize.ofBytes(Files.getFileStore(directory).getTotalSpace());
            NodeSpillConfig nodeSpillConfig = server.getInstance(Key.get(NodeSpillConfig.class));
            assertThat(nodeSpillConfig.getMaxSpillPerNode()).isEqualTo(capacity);
            assertThat(nodeSpillConfig.getQueryMaxSpillPerNode()).isEqualTo(capacity);

            SpillStorage storage = server.getInstance(new Key<Optional<SpillStorage>>() {}).orElseThrow();
            assertThat(storage).isInstanceOf(LocalSpillStorage.class);
            assertThat(server.getInstance(new Key<Optional<SpillSegmentStore>>() {})).containsSame((LocalSpillStorage) storage);
            assertThat(first.resolve("spill")).isDirectory();
        }
    }

    @Test
    void testExplicitSpillPropertiesWin()
            throws IOException
    {
        try (TestingTrinoServer server = server(V2, ImmutableMap.of(
                "node.local-storage-path", directory.toString(),
                "spill-enabled", "false",
                "max-spill-per-node", "3GB",
                "query-max-spill-per-node", "2GB"))) {
            assertThat(server.getInstance(Key.get(FeaturesConfig.class)).isSpillEnabled()).isFalse();
            NodeSpillConfig nodeSpillConfig = server.getInstance(Key.get(NodeSpillConfig.class));
            assertThat(nodeSpillConfig.getMaxSpillPerNode()).isEqualTo(DataSize.of(3, DataSize.Unit.GIGABYTE));
            assertThat(nodeSpillConfig.getQueryMaxSpillPerNode()).isEqualTo(DataSize.of(2, DataSize.Unit.GIGABYTE));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"experimental.v2-execution-enabled", "experimental.thread-per-driver-scheduler-enabled"})
    void testSpillStaysOptInWithoutV2(String disabled)
            throws IOException
    {
        // V2 does not run tasks without the scheduler either
        Map<String, String> properties = new HashMap<>(V2);
        properties.put(disabled, "false");
        try (TestingTrinoServer server = server(properties, ImmutableMap.of("node.local-storage-path", directory.toString()))) {
            FeaturesConfig featuresConfig = server.getInstance(Key.get(FeaturesConfig.class));
            assertThat(featuresConfig.isSpillEnabled()).isFalse();
            assertThat(featuresConfig.getSpillerSpillPaths()).containsExactly(directory.resolve("spill"));
        }
    }

    @Test
    void testConflictWithSpillPath()
    {
        for (String spillPath : ImmutableList.of(directory.resolve("other").toString(), "")) {
            assertThatThrownBy(() -> server(ImmutableMap.of(
                    "node.local-storage-path", directory.toString(),
                    "spiller-spill-path", spillPath)).close())
                    .hasMessageContaining("node.local-storage-path and spiller-spill-path cannot be used together");
        }
    }

    @SafeVarargs
    private static TestingTrinoServer server(Map<String, String>... properties)
    {
        ImmutableMap.Builder<String, String> builder = ImmutableMap.builder();
        for (Map<String, String> map : properties) {
            builder.putAll(map);
        }
        return TestingTrinoServer.builder()
                .setProperties(builder.buildOrThrow())
                .build();
    }
}
