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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import com.google.inject.Inject;
import io.airlift.configuration.ConfigurationFactory;
import io.airlift.log.Logger;

import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;

/**
 * Warns at startup about configured properties that V2 execution ignores. They are still accepted, because queries
 * that fall back to the stock engine can use them.
 */
public class IgnoredV1Properties
{
    private static final Logger log = Logger.get(IgnoredV1Properties.class);

    private static final Set<String> PROPERTIES = ImmutableSet.of(
            "aggregation-operator-unspill-memory-limit",
            "dynamic-filtering.bloom-filter.enabled",
            "dynamic-filtering.bloom-filter.max-size",
            "dynamic-filtering.bloom-filter.max-total-size-per-coordinator",
            "dynamic-filtering.bloom-filter.max-total-size-per-query",
            "dynamic-filtering.bloom-filter.wait-timeout",
            "experimental.vectorized-expressions.enabled",
            "force-spilling-join-operator",
            "incremental-hash-array-load-factor.enabled",
            "memory-revoking-target",
            "memory-revoking-threshold",
            "task.level-time-multiplier");

    private final Set<String> names;

    @Inject
    public IgnoredV1Properties(ConfigurationFactory configurationFactory)
    {
        names = Sets.intersection(PROPERTIES, configurationFactory.getProperties().keySet()).stream()
                .sorted()
                .collect(toImmutableSet());
        if (!names.isEmpty()) {
            log.warn("V2 execution ignores these configured properties, which at most affect queries that fall back to the stock engine: %s", String.join(", ", names));
        }
    }

    @VisibleForTesting
    Set<String> names()
    {
        return names;
    }
}
