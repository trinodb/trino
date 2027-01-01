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
package io.trino.plugin.resourcegroups;

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import io.trino.spi.resourcegroups.ResourceGroupConfigurationManager;
import io.trino.spi.resourcegroups.ResourceGroupConfigurationManagerContext;
import io.trino.spi.resourcegroups.ResourceGroupConfigurationManagerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * Configures a flat list of query pools with a few properties, for clusters that do not need a tree of resource groups.
 * The pools become the sub-groups of one root group, so the resource group engine enforces them like any other group.
 */
public class PoolsResourceGroupConfigurationManagerFactory
        implements ResourceGroupConfigurationManagerFactory
{
    private static final String ROOT_GROUP = "global";
    private static final String POOLS = "resource-groups.pools";
    private static final String MAX_RUNNING = "resource-groups.max-running";
    private static final String POOL_PREFIX = "resource-groups.pool.";
    private static final Pattern POOL_NAME = Pattern.compile("[a-zA-Z0-9_-]+");
    private static final Splitter LIST_SPLITTER = Splitter.on(',').trimResults().omitEmptyStrings();
    // the default of query.max-queued-queries
    private static final int DEFAULT_MAX_QUEUED = 5000;

    @Override
    public String getName()
    {
        return "pools";
    }

    @Override
    public ResourceGroupConfigurationManager<?> create(Map<String, String> config, ResourceGroupConfigurationManagerContext context)
    {
        return new FileResourceGroupConfigurationManager(context.getMemoryPoolManager(), createManagerSpec(config));
    }

    static ManagerSpec createManagerSpec(Map<String, String> config)
    {
        Map<String, String> properties = new HashMap<>(config);
        List<String> poolNames = LIST_SPLITTER.splitToList(remove(properties, POOLS).orElse(""));
        checkArgument(!poolNames.isEmpty(), "%s must name at least one pool", POOLS);

        ImmutableList.Builder<ResourceGroupSpec> pools = ImmutableList.builder();
        ImmutableList.Builder<SelectorSpec> selectors = ImmutableList.builder();
        long maxRunning = 0;
        long maxQueued = 0;
        for (int index = 0; index < poolNames.size(); index++) {
            String name = poolNames.get(index);
            checkArgument(POOL_NAME.matcher(name).matches(), "Invalid pool name: %s", name);
            String prefix = POOL_PREFIX + name + ".";

            ResourceGroupSpec pool = group(
                    name,
                    removeInteger(properties, prefix + "max-running", 1)
                            .orElseThrow(() -> new IllegalArgumentException(prefix + "max-running is required")),
                    removeInteger(properties, prefix + "max-queued", 0).orElse(DEFAULT_MAX_QUEUED),
                    Optional.empty(),
                    Optional.of(removeInteger(properties, prefix + "weight", 1).orElse(1)),
                    ImmutableList.of());
            pools.add(pool);
            maxRunning += pool.getHardConcurrencyLimit();
            maxQueued += pool.getMaxQueued();

            Optional<List<String>> clientTags = remove(properties, prefix + "client-tags").map(LIST_SPLITTER::splitToList);
            // an empty list would match every query
            checkArgument(clientTags.isEmpty() || !clientTags.get().isEmpty(), "%sclient-tags must name at least one tag", prefix);

            SelectorSpec selector = new SelectorSpec(
                    remove(properties, prefix + "user").map(Pattern::compile),
                    remove(properties, prefix + "user-group").map(Pattern::compile),
                    Optional.empty(),
                    Optional.empty(),
                    remove(properties, prefix + "source").map(Pattern::compile),
                    Optional.empty(),
                    Optional.empty(),
                    clientTags,
                    Optional.empty(),
                    new ResourceGroupIdTemplate(ROOT_GROUP + "." + name));
            selectors.add(selector);

            // The last pool takes the remaining queries, so no query is rejected because it matches no pool
            boolean matchesEveryQuery = selector.getUserRegex().isEmpty() &&
                    selector.getUserGroupRegex().isEmpty() &&
                    selector.getSourceRegex().isEmpty() &&
                    selector.getClientTags().isEmpty();
            if (index == poolNames.size() - 1) {
                checkArgument(matchesEveryQuery, "Pool '%s' is the last one and takes all remaining queries, so it must not set user, user-group, source, or client-tags", name);
            }
            else {
                checkArgument(!matchesEveryQuery, "Pool '%s' must set user, user-group, source, or client-tags, because only the last pool takes all remaining queries", name);
            }
        }

        ResourceGroupSpec root = group(
                ROOT_GROUP,
                removeInteger(properties, MAX_RUNNING, 1).orElse(Ints.saturatedCast(maxRunning)),
                Ints.saturatedCast(maxQueued),
                Optional.of("weighted_fair"),
                Optional.empty(),
                pools.build());

        checkArgument(properties.isEmpty(), "Unknown resource group pool properties: %s", new TreeSet<>(properties.keySet()));
        return new ManagerSpec(ImmutableList.of(root), selectors.build(), Optional.empty(), Optional.empty());
    }

    private static ResourceGroupSpec group(
            String name,
            int maxRunning,
            int maxQueued,
            Optional<String> schedulingPolicy,
            Optional<Integer> weight,
            List<ResourceGroupSpec> subGroups)
    {
        return new ResourceGroupSpec(
                new ResourceGroupNameTemplate(name),
                Optional.empty(),
                maxQueued,
                Optional.empty(),
                Optional.of(maxRunning),
                Optional.empty(),
                schedulingPolicy,
                weight,
                Optional.of(subGroups),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    private static Optional<String> remove(Map<String, String> properties, String name)
    {
        return Optional.ofNullable(properties.remove(name));
    }

    private static Optional<Integer> removeInteger(Map<String, String> properties, String name, int min)
    {
        return remove(properties, name).map(value -> {
            Integer number = Ints.tryParse(value.trim());
            checkArgument(number != null && number >= min, "%s must be an integer of at least %s: %s", name, min, value);
            return number;
        });
    }
}
