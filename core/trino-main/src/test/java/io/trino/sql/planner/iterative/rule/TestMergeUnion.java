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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.iterative.Memo;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SetOperationNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.union;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static org.assertj.core.api.Assertions.assertThat;

public class TestMergeUnion
        extends BaseRuleTest
{
    @Test
    public void testFlattening()
    {
        tester().assertThat(new MergeUnion())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    Symbol c = p.symbol("c");
                    Symbol d = p.symbol("d");
                    Symbol e = p.symbol("e");
                    UnionNode u1 = p.union(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(c, a)
                                    .put(c, b)
                                    .build(),
                            ImmutableList.of(
                                    p.values(1, a),
                                    p.values(1, b)));
                    UnionNode u2 = p.union(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(d, a)
                                    .put(d, b)
                                    .build(),
                            ImmutableList.of(
                                    p.values(1, a),
                                    p.values(1, b)));
                    return p.union(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(e, c)
                                    .put(e, d)
                                    .build(),
                            ImmutableList.of(u1, u2));
                })
                .matches(
                        union(values("a"), values("b"), values("a"), values("b")));
    }

    @Test
    public void testMixedFlattening()
    {
        tester().assertThat(new MergeUnion())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    Symbol c = p.symbol("c");
                    Symbol d = p.symbol("d");
                    Symbol e = p.symbol("e");
                    UnionNode u1 = p.union(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(c, a)
                                    .put(c, b)
                                    .build(),
                            ImmutableList.of(
                                    p.values(1, a),
                                    p.values(1, b)));
                    return p.union(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(e, c)
                                    .put(e, d)
                                    .build(),
                            ImmutableList.of(u1, p.values(1, d)));
                })
                .matches(union(values("a"), values("b"), values("d")));
    }

    @Test
    public void testNotFlattening()
    {
        tester().assertThat(new MergeUnion())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    Symbol c = p.symbol("c");
                    return p.union(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(c, a)
                                    .put(c, b)
                                    .build(),
                            ImmutableList.of(p.values(1, a), p.values(1, b)));
                })
                .doesNotFire();
    }

    @Test
    public void testMultiLevelFlatteningAndDuplicateColumnMapping()
    {
        tester().assertThat(new MergeUnion())
                .on(p -> {
                    Symbol a1 = p.symbol("a1");
                    Symbol b1 = p.symbol("b1");
                    Symbol c1 = p.symbol("c1");
                    Symbol d1 = p.symbol("d1");
                    Symbol d2 = p.symbol("d2");
                    Symbol u1Out = p.symbol("u1_out");
                    Symbol u2Out = p.symbol("u2_out");
                    Symbol out1 = p.symbol("out1");
                    Symbol out2 = p.symbol("out2");

                    UnionNode u1 = p.union(
                            ImmutableListMultimap.of(u1Out, a1, u1Out, b1),
                            ImmutableList.of(p.values(1, a1), p.values(1, b1)));
                    UnionNode u2 = p.union(
                            ImmutableListMultimap.of(u2Out, u1Out, u2Out, c1),
                            ImmutableList.of(u1, p.values(1, c1)));
                    // Both out1 and out2 reference u2Out from the left branch
                    return p.union(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .putAll(out1, u2Out, d1)
                                    .putAll(out2, u2Out, d2)
                                    .build(),
                            ImmutableList.of(u2, p.values(1, d1, d2)));
                })
                .matches(
                        union(values("a1"), values("b1"), values("c1"), values("d1", "d2"))
                                .with(UnionNode.class, node -> node.getSymbolMapping().equals(
                                        ImmutableListMultimap.<Symbol, Symbol>builder()
                                                .putAll(new Symbol(BIGINT, "out1"), new Symbol(BIGINT, "a1"), new Symbol(BIGINT, "b1"), new Symbol(BIGINT, "c1"), new Symbol(BIGINT, "d1"))
                                                .putAll(new Symbol(BIGINT, "out2"), new Symbol(BIGINT, "a1"), new Symbol(BIGINT, "b1"), new Symbol(BIGINT, "c1"), new Symbol(BIGINT, "d2"))
                                                .build())));
    }

    @Test
    public void testFlatteningThroughReorderedIdentityProjection()
    {
        tester().assertThat(new MergeUnion())
                .on(p -> {
                    Symbol a1 = p.symbol("a1");
                    Symbol a2 = p.symbol("a2");
                    Symbol b1 = p.symbol("b1");
                    Symbol b2 = p.symbol("b2");
                    Symbol c1 = p.symbol("c1");
                    Symbol c2 = p.symbol("c2");
                    Symbol u1Out1 = p.symbol("u1_out1");
                    Symbol u1Out2 = p.symbol("u1_out2");
                    Symbol out1 = p.symbol("out1");
                    Symbol out2 = p.symbol("out2");

                    UnionNode inner = p.union(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .putAll(u1Out1, a1, b1)
                                    .putAll(u1Out2, a2, b2)
                                    .build(),
                            ImmutableList.of(p.values(1, a1, a2), p.values(1, b1, b2)));
                    // Reordered redundant identity projection
                    ProjectNode identityProject = p.project(Assignments.identity(u1Out2, u1Out1), inner);
                    // Non-merged leaf also wrapped in identity projection should remain intact
                    ProjectNode leafProject = p.project(Assignments.identity(c1, c2), p.values(1, c1, c2));

                    return p.union(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .putAll(out1, u1Out2, c1)
                                    .putAll(out2, u1Out1, c2)
                                    .build(),
                            ImmutableList.of(identityProject, leafProject));
                })
                .matches(
                        union(
                                values("a1", "a2"),
                                values("b1", "b2"),
                                project(values("c1", "c2")))
                                .with(UnionNode.class, node -> node.getSymbolMapping().equals(
                                        ImmutableListMultimap.<Symbol, Symbol>builder()
                                                .putAll(new Symbol(BIGINT, "out1"), new Symbol(BIGINT, "a2"), new Symbol(BIGINT, "b2"), new Symbol(BIGINT, "c1"))
                                                .putAll(new Symbol(BIGINT, "out2"), new Symbol(BIGINT, "a1"), new Symbol(BIGINT, "b1"), new Symbol(BIGINT, "c2"))
                                                .build())));
    }

    @Test
    public void testDoesNotFlattenThroughNonIdentityOrPruningProjection()
    {
        tester().assertThat(new MergeUnion())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    Symbol c = p.symbol("c");
                    Symbol renamed = p.symbol("renamed");
                    Symbol d = p.symbol("d");
                    Symbol e = p.symbol("e");
                    UnionNode inner = p.union(
                            ImmutableListMultimap.of(c, a, c, b),
                            ImmutableList.of(p.values(1, a), p.values(1, b)));
                    ProjectNode renamingProject = p.project(Assignments.of(renamed, c.toSymbolReference()), inner);
                    return p.union(
                            ImmutableListMultimap.of(e, renamed, e, d),
                            ImmutableList.of(renamingProject, p.values(1, d)));
                })
                .doesNotFire();

        tester().assertThat(new MergeUnion())
                .on(p -> {
                    Symbol a1 = p.symbol("a1");
                    Symbol a2 = p.symbol("a2");
                    Symbol b1 = p.symbol("b1");
                    Symbol b2 = p.symbol("b2");
                    Symbol c1 = p.symbol("c1");
                    Symbol c2 = p.symbol("c2");
                    Symbol d = p.symbol("d");
                    Symbol e = p.symbol("e");
                    UnionNode inner = p.union(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .putAll(c1, a1, b1)
                                    .putAll(c2, a2, b2)
                                    .build(),
                            ImmutableList.of(p.values(1, a1, a2), p.values(1, b1, b2)));
                    // Drops c2
                    ProjectNode pruningProject = p.project(Assignments.identity(c1), inner);
                    return p.union(
                            ImmutableListMultimap.of(e, c1, e, d),
                            ImmutableList.of(pruningProject, p.values(1, d)));
                })
                .doesNotFire();

        tester().assertThat(new MergeUnion())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    Symbol c = p.symbol("c");
                    Symbol d = p.symbol("d");
                    Symbol e = p.symbol("e");
                    UnionNode inner = p.union(
                            ImmutableListMultimap.of(c, a, c, b),
                            ImmutableList.of(p.values(1, a), p.values(1, b)));
                    ProjectNode constantProject = p.project(Assignments.of(c, new Constant(BIGINT, 42L)), inner);
                    return p.union(
                            ImmutableListMultimap.of(e, c, e, d),
                            ImmutableList.of(constantProject, p.values(1, d)));
                })
                .doesNotFire();
    }

    @Test
    public void testFlatteningWithZeroOutputColumns()
    {
        tester().assertThat(new MergeUnion())
                .on(p -> {
                    UnionNode inner = p.union(
                            ImmutableListMultimap.of(),
                            ImmutableList.of(p.values(1), p.values(2)));
                    return p.union(
                            ImmutableListMultimap.of(),
                            ImmutableList.of(inner, p.values(3)));
                })
                .matches(
                        union(
                                values(1),
                                values(2),
                                values(3)));
    }

    @Test
    public void testFlattensLeftDeepUnionInOneApplication()
    {
        int branchCount = 2000;
        int columnCount = 3;
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();

        List<ValuesNode> expectedLeaves = new ArrayList<>(branchCount);

        ValuesNode first = createValues(idAllocator, 0, columnCount);
        expectedLeaves.add(first);
        PlanNode current = first;
        for (int i = 1; i < branchCount; i++) {
            ValuesNode right = createValues(idAllocator, i, columnCount);
            expectedLeaves.add(right);
            List<Symbol> leftOutputs = current.getOutputSymbols();
            List<Symbol> rightOutputs = right.getOutputSymbols();
            List<Symbol> outputs = new ArrayList<>(columnCount);
            ImmutableListMultimap.Builder<Symbol, Symbol> mapping = ImmutableListMultimap.builder();
            for (int column = 0; column < columnCount; column++) {
                Symbol output = new Symbol(BIGINT, "u" + i + "_c" + column);
                outputs.add(output);
                mapping.put(output, leftOutputs.get(column));
                mapping.put(output, rightOutputs.get(column));
            }
            current = new UnionNode(idAllocator.getNextId(), ImmutableList.of(current, right), mapping.build(), outputs);
        }

        UnionNode root = (UnionNode) current;
        SetOperationNode merged = SetOperationMerge.merge(root, Lookup.noLookup()).orElseThrow();
        assertThat(merged.getSources()).containsExactlyElementsOf(expectedLeaves);
        for (int column = 0; column < columnCount; column++) {
            int columnIndex = column;
            assertThat(merged.getSymbolMapping().get(root.getOutputSymbols().get(column)))
                    .containsExactlyElementsOf(expectedLeaves.stream()
                            .map(leaf -> leaf.getOutputSymbols().get(columnIndex))
                            .toList());
        }
    }

    private static ValuesNode createValues(PlanNodeIdAllocator idAllocator, int branchIndex, int columnCount)
    {
        ImmutableList.Builder<Symbol> symbols = ImmutableList.builder();
        for (int column = 0; column < columnCount; column++) {
            symbols.add(new Symbol(BIGINT, "b" + branchIndex + "_c" + column));
        }
        return new ValuesNode(idAllocator.getNextId(), symbols.build());
    }

    @Test
    public void testFlattensRightDeepUnionAndReusesGroupReferences()
    {
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
        PlanBuilder builder = new PlanBuilder(idAllocator, tester().getPlannerContext(), tester().getSession());
        Symbol a = builder.symbol("a", BIGINT);
        Symbol b = builder.symbol("b", BIGINT);
        Symbol c = builder.symbol("c", BIGINT);
        Symbol d = builder.symbol("d", BIGINT);
        Symbol inner = builder.symbol("inner", BIGINT);
        Symbol middle = builder.symbol("middle", BIGINT);
        Symbol output = builder.symbol("output", BIGINT);

        UnionNode innerUnion = builder.union(
                ImmutableListMultimap.of(inner, c, inner, d),
                ImmutableList.of(builder.values(c), builder.values(d)));
        UnionNode middleUnion = builder.union(
                ImmutableListMultimap.of(middle, b, middle, inner),
                ImmutableList.of(builder.values(b), innerUnion));
        UnionNode root = builder.union(
                ImmutableListMultimap.of(output, a, output, middle),
                ImmutableList.of(builder.values(a), middleUnion));

        Memo memo = new Memo(idAllocator, root);
        Lookup lookup = Lookup.from(node -> Stream.of(memo.resolve(node)));
        UnionNode memoRoot = (UnionNode) memo.getNode(memo.getRootGroup());
        PlanNode memoMiddle = lookup.resolve(memoRoot.getSources().getLast());
        PlanNode memoInner = lookup.resolve(memoMiddle.getSources().getLast());

        SetOperationNode merged = SetOperationMerge.merge(memoRoot, lookup).orElseThrow();
        assertThat(merged.getSources()).containsExactly(
                memoRoot.getSources().getFirst(),
                memoMiddle.getSources().getFirst(),
                memoInner.getSources().getFirst(),
                memoInner.getSources().getLast());
        assertThat(merged.getSymbolMapping().get(output)).containsExactly(a, b, c, d);
    }
}
