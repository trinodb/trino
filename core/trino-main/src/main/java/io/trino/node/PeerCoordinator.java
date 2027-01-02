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
package io.trino.node;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Another coordinator of this cluster.
 *
 * @param coordinatorId the suffix of the IDs of the queries the coordinator process created
 * @param state the last known state, which is never {@link NodeState#INVALID}. The queries of a {@link NodeState#GONE} coordinator are lost.
 */
public record PeerCoordinator(InternalNode node, String coordinatorId, Cohort cohort, NodeState state)
{
    public PeerCoordinator
    {
        requireNonNull(node, "node is null");
        requireNonNull(coordinatorId, "coordinatorId is null");
        requireNonNull(cohort, "cohort is null");
        requireNonNull(state, "state is null");
        checkArgument(node.isCoordinator(), "node is not a coordinator: %s", node);
    }
}
