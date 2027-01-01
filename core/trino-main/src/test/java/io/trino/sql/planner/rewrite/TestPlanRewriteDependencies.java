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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.LogicalPlanner;
import io.trino.sql.planner.PlanOptimizers;
import io.trino.sql.planner.optimizations.Cardinality;
import io.trino.sql.planner.optimizations.PartialAggregationUtil;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.optimizations.WindowNodeUtil;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.PlannerClassDependencies.plannerDependencies;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Both optimizers use the rewrites, so the rewrites must not depend on either of them.
 */
class TestPlanRewriteDependencies
{
    // These are utilities, not optimizers. PlanNodeSearcher also accepts the Lookup of the default optimizer.
    private static final Set<String> SHARED_CLASSES = Stream.of(
                    Cardinality.class,
                    PartialAggregationUtil.class,
                    PlanNodeSearcher.class,
                    SymbolMapper.class,
                    WindowNodeUtil.class)
            .map(Class::getName)
            .collect(toImmutableSet());
    private static final Set<String> OPTIMIZER_PIPELINES = ImmutableSet.of(PlanOptimizers.class.getName(), LogicalPlanner.class.getName());

    @Test
    void testDoesNotUseOptimizers()
            throws IOException
    {
        assertThat(plannerDependencies(PlanNodeRewrites.class, TestPlanRewriteDependencies::isOptimizer).asMap()).isEmpty();
    }

    private static boolean isOptimizer(String className)
    {
        return (className.startsWith("io.trino.sql.planner.iterative.") ||
                className.startsWith("io.trino.sql.planner.optimizations.") ||
                className.startsWith("io.trino.sql.planner.v2.") ||
                OPTIMIZER_PIPELINES.contains(className)) &&
                !SHARED_CLASSES.contains(className);
    }
}
