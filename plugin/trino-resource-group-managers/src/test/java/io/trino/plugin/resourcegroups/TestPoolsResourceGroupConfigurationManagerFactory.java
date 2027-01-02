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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.resourcegroups.ResourceGroupId;
import io.trino.spi.resourcegroups.SelectionContext;
import io.trino.spi.resourcegroups.SelectionCriteria;
import io.trino.spi.session.ResourceEstimates;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;

import static io.trino.plugin.resourcegroups.PoolsResourceGroupConfigurationManagerFactory.createManagerSpec;
import static io.trino.spi.resourcegroups.SchedulingPolicy.WEIGHTED_FAIR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestPoolsResourceGroupConfigurationManagerFactory
{
    private static final Map<String, String> POOLS = ImmutableMap.<String, String>builder()
            .put("resource-groups.pools", "etl, bi, adhoc")
            .put("resource-groups.max-running", "100")
            .put("resource-groups.pool.etl.max-running", "20")
            .put("resource-groups.pool.etl.max-queued", "500")
            .put("resource-groups.pool.etl.source", "airflow.*")
            .put("resource-groups.pool.bi.max-running", "80")
            .put("resource-groups.pool.bi.weight", "3")
            .put("resource-groups.pool.bi.client-tags", "dashboard")
            .put("resource-groups.pool.adhoc.max-running", "30")
            .buildOrThrow();

    private final FileResourceGroupConfigurationManager manager = new FileResourceGroupConfigurationManager(_ -> {}, createManagerSpec(POOLS));

    @Test
    void testGroups()
    {
        TestingResourceGroup etl = configure("airflow-daily");
        assertThat(etl.getId()).isEqualTo(new ResourceGroupId(new ResourceGroupId("global"), "etl"));
        assertThat(etl.getHardConcurrencyLimit()).isEqualTo(20);
        assertThat(etl.getMaxQueuedQueries()).isEqualTo(500);
        assertThat(etl.getSchedulingWeight()).isEqualTo(1);

        TestingResourceGroup bi = configure("superset", "dashboard", "other");
        assertThat(bi.getId().getLastSegment()).isEqualTo("bi");
        assertThat(bi.getHardConcurrencyLimit()).isEqualTo(80);
        assertThat(bi.getMaxQueuedQueries()).isEqualTo(5000);
        assertThat(bi.getSchedulingWeight()).isEqualTo(3);

        assertThat(configure("anything").getId().getLastSegment()).isEqualTo("adhoc");

        SelectionContext<ResourceGroupIdTemplate> rootContext = manager.parentGroupContext(match("anything"));
        TestingResourceGroup root = new TestingResourceGroup(rootContext.getResourceGroupId());
        manager.configure(root, rootContext);
        assertThat(root.getHardConcurrencyLimit()).isEqualTo(100);
        assertThat(root.getMaxQueuedQueries()).isEqualTo(10_500);
        assertThat(root.getSchedulingPolicy()).isEqualTo(WEIGHTED_FAIR);
    }

    @Test
    void testInvalid()
    {
        assertInvalid(ImmutableMap.of(), "resource-groups.pools must name at least one pool");
        assertInvalid(
                ImmutableMap.of("resource-groups.pools", "a.b"),
                "Invalid pool name: a.b");
        assertInvalid(
                ImmutableMap.of("resource-groups.pools", "all"),
                "resource-groups.pool.all.max-running is required");
        assertInvalid(
                ImmutableMap.of("resource-groups.pools", "all", "resource-groups.pool.all.max-running", "0"),
                "resource-groups.pool.all.max-running must be an integer of at least 1: 0");
        assertInvalid(
                ImmutableMap.of("resource-groups.pools", "all", "resource-groups.pool.all.max-running", "1", "resource-groups.pool.al.weight", "1"),
                "Unknown resource group pool properties: [resource-groups.pool.al.weight]");
        assertInvalid(
                ImmutableMap.of("resource-groups.pools", "all", "resource-groups.pool.all.max-running", "1", "resource-groups.pool.all.user", "alice"),
                "Pool 'all' is the last one and takes all remaining queries, so it must not set user, user-group, source, or client-tags");
        assertInvalid(
                ImmutableMap.of("resource-groups.pools", "first,last", "resource-groups.pool.first.max-running", "1", "resource-groups.pool.last.max-running", "1"),
                "Pool 'first' must set user, user-group, source, or client-tags, because only the last pool takes all remaining queries");
        assertInvalid(
                ImmutableMap.of("resource-groups.pools", "first,last", "resource-groups.pool.first.max-running", "1", "resource-groups.pool.first.client-tags", "", "resource-groups.pool.last.max-running", "1"),
                "resource-groups.pool.first.client-tags must name at least one tag");
    }

    private static void assertInvalid(Map<String, String> config, String message)
    {
        assertThatThrownBy(() -> createManagerSpec(config))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
    }

    private TestingResourceGroup configure(String source, String... clientTags)
    {
        SelectionContext<ResourceGroupIdTemplate> context = match(source, clientTags);
        TestingResourceGroup group = new TestingResourceGroup(context.getResourceGroupId());
        manager.configure(group, context);
        return group;
    }

    private SelectionContext<ResourceGroupIdTemplate> match(String source, String... clientTags)
    {
        return manager.match(new SelectionCriteria(
                true,
                "user",
                ImmutableSet.of(),
                "user",
                Optional.empty(),
                Optional.of(source),
                ImmutableSet.copyOf(clientTags),
                new ResourceEstimates(Optional.empty(), Optional.empty(), Optional.empty()),
                "SELECT 1",
                Optional.empty())).orElseThrow();
    }
}
