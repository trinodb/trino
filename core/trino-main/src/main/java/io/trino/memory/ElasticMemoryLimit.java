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

import java.util.Optional;
import java.util.OptionalLong;

import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.getQueryMaxMemoryPerNode;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.resourceOvercommit;
import static io.trino.operator.RetryPolicy.TASK;
import static java.lang.Math.min;

/**
 * The most memory that a query with an elastic budget can use on one node.
 */
public final class ElasticMemoryLimit
{
    private ElasticMemoryLimit() {}

    /**
     * Returns the size of the pool, or the limit per node if the operator or the user set a lower one. Queries that
     * overcommit are limited only by the pool. Queries that retry tasks have no limit, as the low memory killer ends one of
     * their tasks when the pool is exhausted.
     *
     * @param configuredLimit the limit that the operator set, without the default
     */
    public static OptionalLong elasticMemoryLimit(Session session, Optional<DataSize> configuredLimit, long poolBytes)
    {
        if (getRetryPolicy(session) == TASK) {
            return OptionalLong.empty();
        }
        if (resourceOvercommit(session)) {
            return OptionalLong.of(poolBytes);
        }
        long limit = poolBytes;
        if (configuredLimit.isPresent()) {
            limit = min(limit, configuredLimit.get().toBytes());
        }
        // The default of the session property is the limit for queries without an elastic budget
        if (session.getSystemProperties().containsKey(QUERY_MAX_MEMORY_PER_NODE)) {
            limit = min(limit, getQueryMaxMemoryPerNode(session).toBytes());
        }
        return OptionalLong.of(limit);
    }
}
