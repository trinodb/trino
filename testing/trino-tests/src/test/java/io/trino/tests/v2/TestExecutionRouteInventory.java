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
package io.trino.tests.v2;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import com.google.common.reflect.ClassPath;
import io.trino.operator.Operator;
import io.trino.operator.ScanFilterAndProjectOperator;
import io.trino.operator.WorkProcessorOperator;
import io.trino.operator.WorkProcessorSourceOperator;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.tests.v2.ExecutionRouteInventory.LocalRoute;
import io.trino.tests.v2.ExecutionRouteInventory.OperatorRoute;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Modifier;
import java.util.Map;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.tests.v2.ExecutionRouteInventory.NOT_ROUTES;
import static io.trino.tests.v2.ExecutionRouteInventory.OPERATORS;
import static io.trino.tests.v2.ExecutionRouteInventory.PLAN_NODES;
import static io.trino.tests.v2.ExecutionRouteInventory.V2Implementation.NATIVE;
import static io.trino.tests.v2.ExecutionRouteInventory.V2Implementation.SHARED_INTERNALS;
import static io.trino.tests.v2.ExecutionRouteInventory.V2_BINDINGS;
import static io.trino.tests.v2.ExecutionRouteInventory.V2_SPECIALIZATIONS;
import static io.trino.tests.v2.ExecutionRouteInventory.routesForOperatorType;
import static org.assertj.core.api.Assertions.assertThat;

public class TestExecutionRouteInventory
{
    @Test
    public void testEveryOperatorIsClassified()
            throws IOException
    {
        Set<Class<?>> operators = mainClasses(Operator.class.getProtectionDomain().getCodeSource().getLocation().toString()).stream()
                .filter(clazz -> Operator.class.isAssignableFrom(clazz) || WorkProcessorOperator.class.isAssignableFrom(clazz) || WorkProcessorSourceOperator.class.isAssignableFrom(clazz))
                .filter(clazz -> !clazz.isInterface() && !Modifier.isAbstract(clazz.getModifiers()))
                .collect(toImmutableSet());

        Set<Class<?>> classified = OPERATORS.stream()
                .map(OperatorRoute::operatorClass)
                .collect(toImmutableSet());

        // A new operator needs a V2 status before V2 can claim complete coverage
        assertThat(classified).doesNotContainAnyElementsOf(NOT_ROUTES);
        assertEqualsIgnoreOrder(operators, Sets.union(classified, NOT_ROUTES), "Operator classes");
    }

    @Test
    public void testEveryV2OperatorIsDeclared()
            throws IOException
    {
        Set<String> v2Operators = mainClasses(io.trino.execution.v2.Operator.class.getProtectionDomain().getCodeSource().getLocation().toString()).stream()
                .filter(io.trino.execution.v2.Operator.class::isAssignableFrom)
                .filter(clazz -> !clazz.isInterface() && !Modifier.isAbstract(clazz.getModifiers()))
                .map(Class::getSimpleName)
                .collect(toImmutableSet());

        // Every V2 operator class is bound under a name that takes over a stock route, or reports the type of one that is
        assertThat(v2Operators).containsAll(V2_SPECIALIZATIONS.keySet());
        assertThat(V2_BINDINGS.keySet()).containsAll(Sets.difference(v2Operators, V2_SPECIALIZATIONS.keySet()));
        assertThat(V2_BINDINGS.keySet()).containsAll(V2_SPECIALIZATIONS.values());

        // A V2 binding that keeps a stock name takes over the route of that name
        for (Map.Entry<String, Class<?>> binding : V2_BINDINGS.entrySet()) {
            assertThat(routesForOperatorType(binding.getKey()))
                    .describedAs("routes of V2 binding %s", binding.getKey())
                    .extracting(OperatorRoute::operatorClass)
                    .containsOnly(binding.getValue());
        }

        // The routes declared to run natively or over shared internals are exactly those a V2 binding takes
        // over, and stock's fused scan, which V2 runs as a batch scan, filter and projection
        Set<Class<?>> declared = OPERATORS.stream()
                .filter(route -> route.v2Implementation() == NATIVE || route.v2Implementation() == SHARED_INTERNALS)
                .map(OperatorRoute::operatorClass)
                .collect(toImmutableSet());
        assertEqualsIgnoreOrder(Sets.union(ImmutableSet.copyOf(V2_BINDINGS.values()), ImmutableSet.of(ScanFilterAndProjectOperator.class)), declared, "Routes V2 bindings take over");
    }

    @Test
    public void testEveryPlanNodeIsClassified()
            throws IOException
    {
        Set<Class<?>> planNodes = mainClasses(PlanNode.class.getProtectionDomain().getCodeSource().getLocation().toString()).stream()
                .filter(PlanNode.class::isAssignableFrom)
                .filter(clazz -> !Modifier.isAbstract(clazz.getModifiers()))
                .collect(toImmutableSet());

        // A new plan node needs its operators, or a reason it never reaches local planning
        assertEqualsIgnoreOrder(planNodes, PLAN_NODES.keySet(), "Plan nodes");
    }

    @Test
    public void testEveryOperatorHasAPlanRoute()
    {
        Set<Class<?>> routed = PLAN_NODES.values().stream()
                .filter(LocalRoute.class::isInstance)
                .map(LocalRoute.class::cast)
                .flatMap(route -> route.operators().stream())
                .collect(toImmutableSet());

        assertEqualsIgnoreOrder(routed, OPERATORS.stream()
                .map(OperatorRoute::operatorClass)
                .collect(toImmutableSet()), "Operators with a plan route");
    }

    private static Set<Class<?>> mainClasses(String codeSource)
            throws IOException
    {
        // The module is a class directory in its own build and a jar to other modules
        String jarEntries = "jar:" + codeSource + "!/";
        return ClassPath.from(TestExecutionRouteInventory.class.getClassLoader()).getAllClasses().stream()
                .filter(classInfo -> classInfo.getPackageName().startsWith("io.trino"))
                .filter(classInfo -> classInfo.url().toString().startsWith(codeSource) || classInfo.url().toString().startsWith(jarEntries))
                .map(ClassPath.ClassInfo::load)
                .collect(toImmutableSet());
    }
}
