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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.inject.ConfigurationException;
import com.google.inject.Key;
import io.trino.execution.v2.ExecutionContext;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.Plugin;
import io.trino.spi.spill.SpillObjectStore;
import io.trino.spi.spill.SpillObjectStoreContext;
import io.trino.spi.spill.SpillObjectStoreFactory;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

final class TestTieredSpillModule
        extends AbstractTestTieredSpill
{
    @Test
    void testServerSpillsToStoreAndShutsItDownLast()
            throws Exception
    {
        AtomicReference<Throwable> refusal = new AtomicReference<>();
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setEnvironment("cluster")
                .setProperties(ImmutableMap.of("spill.tier.enabled", "true", "experimental.v2-execution-enabled", "true"))
                .build()) {
            server.installPlugin(new TestingSpillPlugin(store));
            server.loadSpillObjectStore("testing", ImmutableMap.of());

            // Without spill paths, the server writes straight to the store
            SpillStorage storage = server.getInstance(new Key<Optional<SpillStorage>>() {}).orElseThrow();
            assertThat(server.getInstance(new Key<Optional<SpillSegmentStore>>() {}))
                    .describedAs("storage of shared output")
                    .containsSame((SpillSegmentStore) storage);
            ExecutionContext context = context(task());
            SpillRunHandle run = writeRun(storage, context, 1, 10 * KB);
            assertRunPages(readRun(storage, run, context), run, 1);
            assertThat(store.objects().keySet()).allMatch(key -> key.contains("/cluster/")).hasSize(1);

            storage.deleteRun(run);

            store.onShutdown(() -> refusal.set(catchThrowable(() -> storage.createRun(LONGS, SMALL_BUFFERS, context))));
        }
        assertThat(refusal.get())
                .describedAs("failure of a new run while the store is shut down")
                .hasMessage("Spill storage is shut down");
    }

    @Test
    void testServerWithoutV2SpillsSharedOutputToTier()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.of("spill.tier.enabled", "true"))
                .build()) {
            assertThat(server.getInstance(new Key<Optional<SpillSegmentStore>>() {}))
                    .describedAs("storage of shared output")
                    .containsInstanceOf(TieredSpillStorage.class);
        }
    }

    @Test
    void testServerWithoutTierHasOneLocalStorage()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.of("experimental.v2-execution-enabled", "true", "spiller-spill-path", spillPath.toString()))
                .build()) {
            SpillStorage storage = server.getInstance(new Key<Optional<SpillStorage>>() {}).orElseThrow();
            assertThat(storage).isInstanceOf(LocalSpillStorage.class);
            assertThat(server.getInstance(new Key<Optional<SpillSegmentStore>>() {}))
                    .describedAs("storage of shared output")
                    .containsSame((LocalSpillStorage) storage);
            // The disk space accounts belong to the disks, and the scheduler is the only executor outside the storage.
            for (Key<?> key : ImmutableList.of(Key.get(TieredSpillStorage.class), Key.get(SpillDisks.class), Key.get(NodeDiskManager.class), Key.get(ScheduledExecutorService.class, ForTieredSpill.class))) {
                assertThatThrownBy(() -> server.getInstance(key))
                        .describedAs("%s of a server without tiered spill", key)
                        .isInstanceOf(ConfigurationException.class);
            }
        }
    }

    private record TestingSpillPlugin(SpillObjectStore store)
            implements Plugin
    {
        @Override
        public Iterable<SpillObjectStoreFactory> getSpillObjectStoreFactories()
        {
            return ImmutableList.of(new SpillObjectStoreFactory()
            {
                @Override
                public String getName()
                {
                    return "testing";
                }

                @Override
                public SpillObjectStore create(Map<String, String> config, SpillObjectStoreContext context)
                {
                    return store;
                }
            });
        }
    }
}
