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
package io.trino.execution.scheduler;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.Multimap;
import io.trino.metadata.Split;
import io.trino.node.InternalNode;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static java.util.Comparator.comparing;
import static java.util.Objects.requireNonNull;

/**
 * Places all splits on one node, which is the node that suits one of the splits.
 */
public class SingleNodeSplitPlacementPolicy
        implements SplitPlacementPolicy
{
    private final NodeSelector nodeSelector;

    private Optional<InternalNode> node = Optional.empty();

    public SingleNodeSplitPlacementPolicy(NodeSelector nodeSelector)
    {
        this.nodeSelector = requireNonNull(nodeSelector, "nodeSelector is null");
    }

    @Override
    public SplitPlacementResult computeAssignments(Set<Split> splits)
    {
        if (node.isEmpty()) {
            SplitPlacementResult placement = nodeSelector.computeAssignments(ImmutableSet.of(selectRepresentative(splits)), ImmutableList.of());
            if (placement.getAssignments().isEmpty()) {
                return placement;
            }
            node = Optional.of(getOnlyElement(placement.getAssignments().keySet()));
        }
        Multimap<InternalNode, Split> assignments = LinkedHashMultimap.create();
        assignments.putAll(node.get(), splits);
        return new SplitPlacementResult(immediateVoidFuture(), assignments);
    }

    /**
     * Selects a split that requires a node, or else the split with the lowest affinity key, so that a repeated query reads the
     * data that an earlier run cached on the node.
     */
    private static Split selectRepresentative(Set<Split> splits)
    {
        return splits.stream()
                .filter(split -> !split.isRemotelyAccessible())
                .findFirst()
                .or(() -> splits.stream()
                        .filter(split -> split.getConnectorSplit().getAffinityKey().isPresent())
                        .min(comparing(split -> split.getConnectorSplit().getAffinityKey().orElseThrow())))
                .orElseGet(() -> splits.iterator().next());
    }

    @Override
    public void lockDownNodes()
    {
        nodeSelector.lockDownNodes();
    }

    @Override
    public List<InternalNode> allNodes()
    {
        return node.map(ImmutableList::of).orElseGet(() -> ImmutableList.copyOf(nodeSelector.allNodes()));
    }
}
