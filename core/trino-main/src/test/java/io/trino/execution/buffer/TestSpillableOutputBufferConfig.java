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
package io.trino.execution.buffer;

import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.units.DataSize.Unit.MEGABYTE;

public class TestSpillableOutputBufferConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(SpillableOutputBufferConfig.class)
                .setEnabled(true)
                .setTargetSegmentSize(DataSize.of(16, MEGABYTE))
                .setMaxInFlightSpillSize(DataSize.of(64, MEGABYTE)));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("spillable-output-buffer.enabled", "false")
                .put("spillable-output-buffer.target-segment-size", "8MB")
                .put("spillable-output-buffer.max-in-flight-spill-size", "32MB")
                .buildOrThrow();

        SpillableOutputBufferConfig expected = new SpillableOutputBufferConfig()
                .setEnabled(false)
                .setTargetSegmentSize(DataSize.of(8, MEGABYTE))
                .setMaxInFlightSpillSize(DataSize.of(32, MEGABYTE));

        assertFullMapping(properties, expected);
    }
}
