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
package io.trino.execution.scheduler.faulttolerant;

import com.google.common.collect.ImmutableSet;
import io.trino.node.InternalNode;
import io.trino.spi.NodeVersion;
import org.junit.jupiter.api.Test;

import java.net.URI;

import static io.trino.execution.scheduler.faulttolerant.EventDrivenTaskSourceFactory.arbitraryDistributionComputeTaskMinCount;
import static org.assertj.core.api.Assertions.assertThat;

public class TestEventDrivenTaskSourceFactory
{
    private static final InternalNode COORDINATOR = createNode("coordinator", true);
    private static final InternalNode WORKER_1 = createNode("worker-1", false);
    private static final InternalNode WORKER_2 = createNode("worker-2", false);
    private static final InternalNode WORKER_3 = createNode("worker-3", false);

    @Test
    public void testArbitraryDistributionComputeTaskMinCountWithoutSpreading()
    {
        assertThat(arbitraryDistributionComputeTaskMinCount(false, ImmutableSet.of(COORDINATOR, WORKER_1, WORKER_2, WORKER_3))).isEqualTo(1);
        assertThat(arbitraryDistributionComputeTaskMinCount(false, ImmutableSet.of())).isEqualTo(1);
    }

    @Test
    public void testArbitraryDistributionComputeTaskMinCountWithSpreading()
    {
        // a task per worker node, the coordinator is not counted
        assertThat(arbitraryDistributionComputeTaskMinCount(true, ImmutableSet.of(COORDINATOR, WORKER_1, WORKER_2, WORKER_3))).isEqualTo(3);
        assertThat(arbitraryDistributionComputeTaskMinCount(true, ImmutableSet.of(WORKER_1, WORKER_2))).isEqualTo(2);

        // at least a single task when there are no worker nodes
        assertThat(arbitraryDistributionComputeTaskMinCount(true, ImmutableSet.of(COORDINATOR))).isEqualTo(1);
        assertThat(arbitraryDistributionComputeTaskMinCount(true, ImmutableSet.of())).isEqualTo(1);
    }

    private static InternalNode createNode(String nodeIdentifier, boolean coordinator)
    {
        return new InternalNode(nodeIdentifier, nodeIdentifier + "-instance", URI.create("http://" + nodeIdentifier + ":8080"), NodeVersion.UNKNOWN, coordinator);
    }
}
