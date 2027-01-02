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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.CheckpointNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.RemoteSourceNode;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * The parts of a plan between its checkpoints. The tasks of a region send pages directly to each other, so a region can only be
 * run again as a whole. Regions only share data through checkpoints, so none of them has to run again because another one failed.
 * <p>
 * A region ends at one fragment, which writes a checkpoint that other regions read. The root region ends at the root fragment
 * instead. A fragment with several consumers has all of them in its own region, unless it writes a checkpoint.
 */
public final class CheckpointRegions
{
    public static final int ROOT_REGION_ID = 0;

    private final List<Region> regions;
    private final Map<PlanFragmentId, Integer> fragmentRegions;

    /**
     * @param fragments all fragments of a plan
     */
    public static CheckpointRegions create(Collection<PlanFragment> fragments)
    {
        Map<PlanFragmentId, PlanFragment> fragmentsById = fragments.stream()
                .collect(toImmutableMap(PlanFragment::getId, identity()));
        if (fragments.stream().noneMatch(CheckpointRegions::writesCheckpoint)) {
            return new CheckpointRegions(ImmutableList.of(new Region(ROOT_REGION_ID, fragmentsById.keySet(), ImmutableMap.of())));
        }

        Set<PlanFragmentId> sourceFragments = fragments.stream()
                .flatMap(fragment -> fragment.getRemoteSourceNodes().stream())
                .flatMap(source -> source.getSourceFragmentIds().stream())
                .collect(toImmutableSet());
        List<PlanFragmentId> regionRoots = new ArrayList<>();
        regionRoots.add(fragmentsById.keySet().stream()
                .filter(fragment -> !sourceFragments.contains(fragment))
                .collect(onlyElement()));

        ImmutableList.Builder<Region> regions = ImmutableList.builder();
        for (int regionId = ROOT_REGION_ID; regionId < regionRoots.size(); regionId++) {
            Set<PlanFragmentId> regionFragments = new LinkedHashSet<>();
            Map<PlanFragmentId, Integer> checkpoints = new LinkedHashMap<>();
            Queue<PlanFragmentId> unvisited = new ArrayDeque<>();
            unvisited.add(regionRoots.get(regionId));
            while (!unvisited.isEmpty()) {
                PlanFragmentId fragmentId = unvisited.remove();
                if (!regionFragments.add(fragmentId)) {
                    continue;
                }
                for (RemoteSourceNode source : fragmentsById.get(fragmentId).getRemoteSourceNodes()) {
                    for (PlanFragmentId sourceFragment : source.getSourceFragmentIds()) {
                        if (!writesCheckpoint(fragmentsById.get(sourceFragment))) {
                            unvisited.add(sourceFragment);
                            continue;
                        }
                        if (!regionRoots.contains(sourceFragment)) {
                            regionRoots.add(sourceFragment);
                        }
                        checkpoints.put(sourceFragment, regionRoots.indexOf(sourceFragment));
                    }
                }
            }
            regions.add(new Region(regionId, regionFragments, checkpoints));
        }
        return new CheckpointRegions(regions.build());
    }

    public static boolean writesCheckpoint(PlanFragment fragment)
    {
        return fragment.getRoot() instanceof CheckpointNode;
    }

    private CheckpointRegions(List<Region> regions)
    {
        this.regions = ImmutableList.copyOf(requireNonNull(regions, "regions is null"));
        ImmutableMap.Builder<PlanFragmentId, Integer> fragmentRegions = ImmutableMap.builder();
        for (int regionId = 0; regionId < regions.size(); regionId++) {
            Region region = regions.get(regionId);
            checkState(region.id() == regionId, "Region %s is at position %s", region.id(), regionId);
            for (PlanFragmentId fragment : region.fragments()) {
                fragmentRegions.put(fragment, regionId);
            }
        }
        // Fails for a fragment that runs in several regions, because its consumers are in different ones
        this.fragmentRegions = fragmentRegions.buildOrThrow();
    }

    /**
     * Returns the regions in the order of their IDs.
     */
    public List<Region> regions()
    {
        return regions;
    }

    public Map<PlanFragmentId, Integer> fragmentRegions()
    {
        return fragmentRegions;
    }

    /**
     * @param checkpoints the region that writes each checkpoint that this region reads, by the fragment that writes it
     */
    public record Region(int id, Set<PlanFragmentId> fragments, Map<PlanFragmentId, Integer> checkpoints)
    {
        public Region
        {
            fragments = ImmutableSet.copyOf(fragments);
            checkpoints = ImmutableMap.copyOf(checkpoints);
        }
    }
}
