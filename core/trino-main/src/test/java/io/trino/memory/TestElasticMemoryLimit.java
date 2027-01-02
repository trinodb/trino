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
package io.trino.memory;

import io.airlift.units.DataSize;
import io.trino.Session;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.RESOURCE_OVERCOMMIT;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.memory.ElasticMemoryLimit.elasticMemoryLimit;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

final class TestElasticMemoryLimit
{
    private static final long POOL_BYTES = 1000;
    private static final Session SESSION = testSessionBuilder().build();

    @Test
    void testLimit()
    {
        assertThat(elasticMemoryLimit(SESSION, Optional.empty(), POOL_BYTES)).hasValue(POOL_BYTES);
        assertThat(elasticMemoryLimit(SESSION, Optional.of(DataSize.ofBytes(2000)), POOL_BYTES)).hasValue(POOL_BYTES);
        assertThat(elasticMemoryLimit(session(QUERY_MAX_MEMORY_PER_NODE, "300B"), Optional.empty(), POOL_BYTES)).hasValue(300);

        // The session can lower the configured limit, but not raise it
        Optional<DataSize> configuredLimit = Optional.of(DataSize.ofBytes(500));
        assertThat(elasticMemoryLimit(SESSION, configuredLimit, POOL_BYTES)).hasValue(500);
        assertThat(elasticMemoryLimit(session(QUERY_MAX_MEMORY_PER_NODE, "300B"), configuredLimit, POOL_BYTES)).hasValue(300);
        assertThat(elasticMemoryLimit(session(QUERY_MAX_MEMORY_PER_NODE, "700B"), configuredLimit, POOL_BYTES)).hasValue(500);
    }

    @Test
    void testQueriesWithoutLimitPerNode()
    {
        Optional<DataSize> configuredLimit = Optional.of(DataSize.ofBytes(500));
        assertThat(elasticMemoryLimit(session(RESOURCE_OVERCOMMIT, "true"), configuredLimit, POOL_BYTES)).hasValue(POOL_BYTES);
        // A limit would fail tasks when the pool is exhausted, instead of leaving the choice to the low memory killer
        assertThat(elasticMemoryLimit(session(RETRY_POLICY, "TASK"), configuredLimit, POOL_BYTES)).isEmpty();
    }

    private static Session session(String property, String value)
    {
        return testSessionBuilder().setSystemProperty(property, value).build();
    }
}
