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
import io.trino.server.testing.TestingTrinoServer;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;

final class TestIgnoredV1Properties
{
    @Test
    void testFindsConfiguredProperties()
            throws IOException
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.of(
                        "experimental.v2-execution-enabled", "true",
                        "task.level-time-multiplier", "3",
                        "dynamic-filtering.bloom-filter.enabled", "true",
                        "memory-revoking-target", "0.4",
                        "spiller-threads", "2"))
                .build()) {
            assertThat(server.getInstance(Key.get(IgnoredV1Properties.class)).names())
                    .containsExactly("dynamic-filtering.bloom-filter.enabled", "memory-revoking-target", "task.level-time-multiplier");
        }
    }
}
