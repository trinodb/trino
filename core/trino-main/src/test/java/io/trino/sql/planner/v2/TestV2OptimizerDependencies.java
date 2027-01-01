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

import io.trino.sql.planner.optimizations.Cardinality;
import io.trino.sql.planner.optimizations.PartialAggregationUtil;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.optimizations.QueryCardinalityUtil;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.optimizations.WindowNodeUtil;
import io.trino.sql.planner.optimizations.joins.CrossJoins;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.PlannerClassDependencies.plannerDependencies;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The V2 optimizer replaces the rules of the default optimizer, so it must work without them.
 */
class TestV2OptimizerDependencies
{
    // These are not rules, and stay when the rules are gone. Only CrossJoins still needs one: its JoinGraph moves projections
    // below joins with PushProjectionThroughJoin.
    private static final Set<String> SHARED_CLASSES = Stream.of(
                    Cardinality.class,
                    CrossJoins.class,
                    PartialAggregationUtil.class,
                    PlanNodeSearcher.class,
                    PlanOptimizer.class,
                    QueryCardinalityUtil.class,
                    SymbolMapper.class,
                    WindowNodeUtil.class)
            .map(Class::getName)
            .collect(toImmutableSet());

    @Test
    void testDoesNotUseRules()
            throws IOException
    {
        assertThat(plannerDependencies(V2OptimizerFactory.class, TestV2OptimizerDependencies::isLegacy).asMap()).isEmpty();
    }

    private static boolean isLegacy(String className)
    {
        return (className.startsWith("io.trino.sql.planner.iterative.") || className.startsWith("io.trino.sql.planner.optimizations.")) &&
                !SHARED_CLASSES.contains(className);
    }
}
