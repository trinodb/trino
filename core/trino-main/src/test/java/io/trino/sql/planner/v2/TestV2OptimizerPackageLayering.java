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
package io.trino.sql.planner.v2;

import com.google.common.graph.GraphBuilder;
import com.google.common.graph.Graphs;
import com.google.common.graph.ImmutableGraph;
import io.trino.sql.planner.v2.analysis.ValueIdentity;
import io.trino.sql.planner.v2.cascades.operator.Operator;
import io.trino.sql.planner.v2.cascades.property.PhysicalPropertySet;
import io.trino.sql.planner.v2.finalization.PlanFinalizer;
import io.trino.sql.planner.v2.normalization.PlanNormalizer;
import io.trino.sql.planner.v2.unnesting.SubqueryUnnester;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static com.google.common.reflect.Reflection.getPackageName;
import static io.trino.sql.planner.PlannerClassDependencies.plannerDependencies;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The packages of the V2 optimizer are layers, so that each can be understood with nothing but the ones below it.
 */
class TestV2OptimizerPackageLayering
{
    private final ImmutableGraph<String> packages;

    TestV2OptimizerPackageLayering()
            throws IOException
    {
        ImmutableGraph.Builder<String> packages = GraphBuilder.directed().immutable();
        plannerDependencies(V2OptimizerFactory.class, TestV2OptimizerPackageLayering::isLayered).forEach((user, used) -> {
            packages.addNode(getPackageName(user));
            if (!getPackageName(user).equals(getPackageName(used))) {
                packages.putEdge(getPackageName(user), getPackageName(used));
            }
        });
        this.packages = packages.build();
    }

    /**
     * Every layer can read the session properties, which use no layer themselves
     */
    private static boolean isLayered(String className)
    {
        return className.startsWith(V2OptimizerFactory.class.getPackageName() + ".") && !className.equals(V2OptimizerSessionProperties.class.getName());
    }

    @Test
    void testNoCycles()
    {
        assertThat(packages.nodes())
                .filteredOn(name -> packages.successors(name).stream()
                        .anyMatch(used -> Graphs.reachableNodes(packages, used).contains(name)))
                .isEmpty();
    }

    @Test
    void testLayers()
    {
        String analysis = ValueIdentity.class.getPackageName();
        String unnesting = SubqueryUnnester.class.getPackageName();
        String normalization = PlanNormalizer.class.getPackageName();
        String finalization = PlanFinalizer.class.getPackageName();
        assertThat(packages.successors(analysis)).isEmpty();
        assertThat(packages.successors(unnesting)).containsExactly(analysis);
        assertThat(packages.successors(normalization)).containsExactlyInAnyOrder(analysis, unnesting);
        assertThat(packages.successors(finalization)).containsExactlyInAnyOrder(analysis, normalization);
    }

    @Test
    void testOperatorsDoNotUseMemo()
    {
        assertThat(packages.successors(Operator.class.getPackageName()))
                .containsExactly(PhysicalPropertySet.class.getPackageName());
    }
}
