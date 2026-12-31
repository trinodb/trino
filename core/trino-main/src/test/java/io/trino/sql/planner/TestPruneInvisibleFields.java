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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import io.trino.sql.analyzer.Field;
import io.trino.sql.analyzer.RelationId;
import io.trino.sql.analyzer.RelationType;
import io.trino.sql.analyzer.Scope;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.QueryPlanner.pruneInvisibleFields;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPruneInvisibleFields
{
    @Test
    public void testPrunesHiddenFields()
    {
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
        Symbol a = new Symbol(BIGINT, "a");
        Symbol hidden = new Symbol(BIGINT, "hidden");
        Symbol b = new Symbol(BIGINT, "b");
        PlanNode root = new ValuesNode(idAllocator.getNextId(), ImmutableList.of(a, hidden, b));
        Scope scope = Scope.builder()
                .withRelationType(
                        RelationId.anonymous(),
                        new RelationType(
                                Field.newUnqualified("a", BIGINT),
                                Field.builder().name(Optional.of("hidden")).type(BIGINT).hidden(true).build(),
                                Field.newUnqualified("b", BIGINT)))
                .build();
        RelationPlan plan = new RelationPlan(root, scope, ImmutableList.of(a, hidden, b), Optional.empty());

        NodeAndMappings result = pruneInvisibleFields(plan, idAllocator);

        assertThat(result.getNode()).isInstanceOf(ProjectNode.class);
        assertThat(result.getNode().getOutputSymbols()).containsExactly(a, b);
        assertThat(result.getFields()).containsExactly(a, b);
    }

    @Test
    public void testWrapsProjectWhenVisibleFieldsReordered()
    {
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
        Symbol a = new Symbol(BIGINT, "a");
        Symbol b = new Symbol(BIGINT, "b");
        PlanNode root = new ValuesNode(idAllocator.getNextId(), ImmutableList.of(a, b));
        Scope scope = Scope.builder()
                .withRelationType(
                        RelationId.anonymous(),
                        new RelationType(
                                Field.newUnqualified("b", BIGINT),
                                Field.newUnqualified("a", BIGINT)))
                .build();
        RelationPlan plan = new RelationPlan(root, scope, ImmutableList.of(b, a), Optional.empty());

        NodeAndMappings result = pruneInvisibleFields(plan, idAllocator);

        assertThat(result.getNode()).isInstanceOf(ProjectNode.class);
        assertThat(result.getNode().getOutputSymbols()).containsExactly(b, a);
        assertThat(result.getFields()).containsExactly(b, a);
    }

    @Test
    public void testPreservesDuplicateFieldMappings()
    {
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
        Symbol a = new Symbol(BIGINT, "a");
        Symbol b = new Symbol(BIGINT, "b");

        // Both fields reference the only output symbol
        PlanNode singleOutputRoot = new ValuesNode(idAllocator.getNextId(), ImmutableList.of(a));
        Scope duplicateScope = Scope.builder()
                .withRelationType(
                        RelationId.anonymous(),
                        new RelationType(
                                Field.newUnqualified("a1", BIGINT),
                                Field.newUnqualified("a2", BIGINT)))
                .build();
        RelationPlan planWithSingleOutput = new RelationPlan(singleOutputRoot, duplicateScope, ImmutableList.of(a, a), Optional.empty());

        NodeAndMappings result1 = pruneInvisibleFields(planWithSingleOutput, idAllocator);
        assertThat(result1.getNode().getOutputSymbols()).containsExactly(a);
        assertThat(result1.getFields()).containsExactly(a, a);

        // The extra output must be pruned even when the field counts match
        PlanNode multiOutputRoot = new ValuesNode(idAllocator.getNextId(), ImmutableList.of(a, b));
        RelationPlan planWithExtraOutput = new RelationPlan(multiOutputRoot, duplicateScope, ImmutableList.of(a, a), Optional.empty());

        NodeAndMappings result2 = pruneInvisibleFields(planWithExtraOutput, idAllocator);
        assertThat(result2.getNode()).isInstanceOf(ProjectNode.class);
        assertThat(result2.getNode().getOutputSymbols()).containsExactly(a);
        assertThat(result2.getFields()).containsExactly(a, a);
    }
}
