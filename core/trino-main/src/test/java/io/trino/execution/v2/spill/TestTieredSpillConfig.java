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

import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.Unit.TERABYTE;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

public class TestTieredSpillConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(TieredSpillConfig.class)
                .setEnabled(false)
                .setMaxRemoteSpillPerNode(DataSize.of(1, TERABYTE))
                .setQueryMaxRemoteSpillPerNode(DataSize.of(1, TERABYTE))
                .setMaxConcurrentUploads(4)
                .setMinRemoteObjectSize(DataSize.of(8, MEGABYTE))
                .setMinResidency(new Duration(15, SECONDS))
                .setReadCacheEnabled(true)
                .setMaxRemoteMergeFanIn(12)
                .setMinReadChunkSize(DataSize.of(4, MEGABYTE))
                .setReadBufferPoolSize(DataSize.of(256, MEGABYTE))
                .setWriteBufferPoolSize(DataSize.of(256, MEGABYTE)));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("spill.tier.enabled", "true")
                .put("max-remote-spill-per-node", "20GB")
                .put("query-max-remote-spill-per-node", "10GB")
                .put("spill.tier.max-concurrent-uploads", "8")
                .put("spill.tier.min-remote-object-size", "16MB")
                .put("spill.tier.min-residency", "1m")
                .put("spill.tier.read-cache-enabled", "false")
                .put("spill.remote.max-merge-fan-in", "6")
                .put("spill.remote.min-read-chunk-size", "8MB")
                .put("spill.remote.read-buffer-pool-size", "1GB")
                .put("spill.remote.write-buffer-pool-size", "2GB")
                .buildOrThrow();

        TieredSpillConfig expected = new TieredSpillConfig()
                .setEnabled(true)
                .setMaxRemoteSpillPerNode(DataSize.of(20, GIGABYTE))
                .setQueryMaxRemoteSpillPerNode(DataSize.of(10, GIGABYTE))
                .setMaxConcurrentUploads(8)
                .setMinRemoteObjectSize(DataSize.of(16, MEGABYTE))
                .setMinResidency(new Duration(1, MINUTES))
                .setReadCacheEnabled(false)
                .setMaxRemoteMergeFanIn(6)
                .setMinReadChunkSize(DataSize.of(8, MEGABYTE))
                .setReadBufferPoolSize(DataSize.of(1, GIGABYTE))
                .setWriteBufferPoolSize(DataSize.of(2, GIGABYTE));

        assertFullMapping(properties, expected);
    }
}
