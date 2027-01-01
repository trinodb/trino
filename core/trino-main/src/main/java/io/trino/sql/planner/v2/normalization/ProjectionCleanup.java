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
package io.trino.sql.planner.v2.normalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.Optional;

import static io.trino.sql.planner.rewrite.ProjectionRewrites.inlineProjections;

/**
 * Merges projections with each other and removes the ones that do nothing.
 */
public final class ProjectionCleanup
{
    private ProjectionCleanup() {}

    /**
     * Merges a projection with the projections below it as far as possible, and drops it if it returns its input.
     */
    public static PlanNode mergeProjections(ProjectNode project)
    {
        if (isRedundant(project)) {
            return project.getSource();
        }
        if (!(project.getSource() instanceof ProjectNode child)) {
            return project;
        }
        Optional<ProjectNode> inlined = inlineProjections(project, child);
        if (inlined.isEmpty()) {
            return project;
        }
        ProjectNode merged = inlined.get();
        if (merged.getSource() instanceof ProjectNode remaining) {
            // With fewer expressions, it can be possible to merge it with the projection below
            merged = (ProjectNode) merged.replaceChildren(ImmutableList.of(mergeProjections(remaining)));
        }
        return mergeProjections(merged);
    }

    static boolean isRedundant(ProjectNode project)
    {
        return project.isIdentity() && ImmutableSet.copyOf(project.getOutputSymbols()).equals(ImmutableSet.copyOf(project.getSource().getOutputSymbols()));
    }
}
