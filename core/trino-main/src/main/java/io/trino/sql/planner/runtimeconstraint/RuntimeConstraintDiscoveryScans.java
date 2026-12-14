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
package io.trino.sql.planner.runtimeconstraint;

import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.IndexJoinNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;

import java.util.HashSet;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/// Finds the table scans whose split enumeration must wait for physical discovery.
///
/// The decision is structural: a scan needs discovery when a [RuntimeConstraintOrigin] is above it, in its fragment or
/// in a fragment that consumes it. Other scans cannot receive a runtime constraint, so their connector split source can
/// open at once.
public final class RuntimeConstraintDiscoveryScans
{
    // Joins originate constraints for their inputs and route constraints from above into both inputs. A filtering semi
    // join originates membership for its source. Spatial and index joins are included conservatively.
    private static final RuntimeConstraintOrigin JOINS = node ->
            node instanceof JoinNode || node instanceof SemiJoinNode || node instanceof SpatialJoinNode || node instanceof IndexJoinNode;
    // A partial or single TopN originates an ordering bound for its input. A final TopN does not: its bound cannot pass
    // the partial TopN below it.
    private static final RuntimeConstraintOrigin TOP_N = node ->
            node instanceof TopNNode topN && topN.getStep() != TopNNode.Step.FINAL;

    private RuntimeConstraintDiscoveryScans() {}

    public static Set<PlanNodeId> findDiscoveryScans(SubPlan plan, Set<RuntimeConstraintOrigin> origins)
    {
        requireNonNull(plan, "plan is null");
        requireNonNull(origins, "origins is null");
        ImmutableSet.Builder<PlanNodeId> scans = ImmutableSet.builder();
        visitFragment(plan, false, origins, scans);
        return scans.build();
    }

    /// Whether any plan node of any fragment can originate a runtime constraint.
    public static boolean hasRuntimeConstraintOrigin(SubPlan plan, Set<RuntimeConstraintOrigin> origins)
    {
        requireNonNull(plan, "plan is null");
        requireNonNull(origins, "origins is null");
        return plan.getAllFragments().stream()
                .anyMatch(fragment -> PlanNodeSearcher.searchFrom(fragment.getRoot())
                        .where(node -> isOrigin(node, origins))
                        .matches());
    }

    private static void visitFragment(SubPlan plan, boolean originAbove, Set<RuntimeConstraintOrigin> origins, ImmutableSet.Builder<PlanNodeId> scans)
    {
        Set<PlanFragmentId> fragmentsBelowOrigin = new HashSet<>();
        visitNode(plan.getFragment().getRoot(), originAbove, origins, scans, fragmentsBelowOrigin);
        for (SubPlan child : plan.getChildren()) {
            visitFragment(child, fragmentsBelowOrigin.contains(child.getFragment().getId()), origins, scans);
        }
    }

    private static void visitNode(PlanNode node, boolean originAbove, Set<RuntimeConstraintOrigin> origins, ImmutableSet.Builder<PlanNodeId> scans, Set<PlanFragmentId> fragmentsBelowOrigin)
    {
        if (node instanceof TableScanNode && originAbove) {
            scans.add(node.getId());
        }
        if (node instanceof RemoteSourceNode remoteSource && originAbove) {
            fragmentsBelowOrigin.addAll(remoteSource.getSourceFragmentIds());
        }
        boolean originAboveSources = originAbove || isOrigin(node, origins);
        for (PlanNode source : node.getSources()) {
            visitNode(source, originAboveSources, origins, scans, fragmentsBelowOrigin);
        }
    }

    private static boolean isOrigin(PlanNode node, Set<RuntimeConstraintOrigin> origins)
    {
        if (JOINS.canOriginate(node) || TOP_N.canOriginate(node)) {
            return true;
        }
        for (RuntimeConstraintOrigin origin : origins) {
            if (origin.canOriginate(node)) {
                return true;
            }
        }
        return false;
    }
}
