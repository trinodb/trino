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
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.ExceptNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.assertions.PlanMatchPattern.except;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;

public class TestMergeExcept
        extends BaseRuleTest
{
    @Test
    public void testFlattening()
    {
        tester().assertThat(new MergeExcept())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    Symbol c = p.symbol("c");
                    Symbol d = p.symbol("d");
                    Symbol e = p.symbol("e");
                    ExceptNode u1 = p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(c, a)
                                    .put(c, b)
                                    .build(),
                            ImmutableList.of(
                                    p.values(1, a),
                                    p.values(1, b)));
                    ExceptNode u2 = p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(d, a)
                                    .put(d, b)
                                    .build(),
                            ImmutableList.of(
                                    p.values(1, a),
                                    p.values(1, b)));
                    return p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(e, c)
                                    .put(e, d)
                                    .build(),
                            ImmutableList.of(u1, u2));
                })
                .matches(
                        except(values("a"), values("b"), except(values("a"), values("b"))));
    }

    @Test
    public void testNotFlattening()
    {
        tester().assertThat(new MergeExcept())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    Symbol c = p.symbol("c");
                    Symbol d = p.symbol("d");
                    Symbol e = p.symbol("e");
                    ExceptNode u2 = p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(d, a)
                                    .put(d, b)
                                    .build(),
                            ImmutableList.of(
                                    p.values(1, a),
                                    p.values(1, b)));
                    return p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(e, c)
                                    .put(e, d)
                                    .build(),
                            ImmutableList.of(p.values(1, c), u2));
                })
                .doesNotFire();
    }

    @Test
    public void testQuantifiers()
    {
        tester().assertThat(new MergeExcept())
                .on(p -> buildNestedExcept(p, true, true))
                .matches(except(true, values("v_1"), values("v_2"), values("b")));

        tester().assertThat(new MergeExcept())
                .on(p -> buildNestedExcept(p, true, false))
                .matches(except(true, values("v_1"), values("v_2"), values("b")));

        tester().assertThat(new MergeExcept())
                .on(p -> buildNestedExcept(p, false, true))
                .doesNotFire();

        tester().assertThat(new MergeExcept())
                .on(p -> buildNestedExcept(p, false, false))
                .matches(except(false, values("v_1"), values("v_2"), values("b")));
    }

    @Test
    public void testFlattensOnlyFirstSourceAtEachLevel()
    {
        tester().assertThat(new MergeExcept())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    Symbol c = p.symbol("c");
                    Symbol d = p.symbol("d");
                    Symbol e = p.symbol("e");
                    Symbol f = p.symbol("f");
                    Symbol g = p.symbol("g", BIGINT);
                    Symbol innerLeftOut = p.symbol("inner_left");
                    Symbol rightMidOut = p.symbol("right_mid");
                    Symbol midOut = p.symbol("mid");
                    Symbol rightTopOut = p.symbol("right_top");
                    Symbol topOut = p.symbol("top");

                    ExceptNode innerLeft = p.except(
                            ImmutableListMultimap.of(innerLeftOut, a, innerLeftOut, b),
                            ImmutableList.of(p.values(1, a), p.values(1, b)),
                            false);
                    ExceptNode rightMid = p.except(
                            ImmutableListMultimap.of(rightMidOut, c, rightMidOut, d),
                            ImmutableList.of(p.values(1, c), p.values(1, d)),
                            false);
                    ExceptNode mid = p.except(
                            ImmutableListMultimap.of(midOut, innerLeftOut, midOut, rightMidOut, midOut, g),
                            ImmutableList.of(innerLeft, rightMid, p.values(1, g)),
                            false);
                    ExceptNode rightTop = p.except(
                            ImmutableListMultimap.of(rightTopOut, e, rightTopOut, f),
                            ImmutableList.of(p.values(1, e), p.values(1, f)),
                            false);
                    return p.except(
                            ImmutableListMultimap.of(topOut, midOut, topOut, rightTopOut),
                            ImmutableList.of(mid, rightTop),
                            false);
                })
                .matches(
                        except(
                                false,
                                values("a"),
                                values("b"),
                                except(false, values("c"), values("d")),
                                values("g"),
                                except(false, values("e"), values("f"))));
    }

    @Test
    public void testThreeLevelQuantifierBoundaries()
    {
        tester().assertThat(new MergeExcept())
                .on(p -> buildThreeLevelExcept(p, true, false))
                .matches(except(true, values("v_1"), values("v_2"), values("v_3"), values("v_4")));

        // Keep the inner EXCEPT ALL as the first source of the flattened EXCEPT DISTINCT.
        tester().assertThat(new MergeExcept())
                .on(p -> buildThreeLevelExcept(p, false, true))
                .matches(except(true, except(false, values("v_1"), values("v_2")), values("v_3"), values("v_4")));
    }

    @Test
    public void testDoesNotFlattenThroughPruningProjection()
    {
        tester().assertThat(new MergeExcept())
                .on(p -> {
                    Symbol a1 = p.symbol("a1");
                    Symbol a2 = p.symbol("a2");
                    Symbol b1 = p.symbol("b1");
                    Symbol b2 = p.symbol("b2");
                    Symbol c1 = p.symbol("c1");
                    Symbol c2 = p.symbol("c2");
                    Symbol d = p.symbol("d");
                    Symbol e = p.symbol("e");

                    ExceptNode inner = p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .putAll(c1, a1, b1)
                                    .putAll(c2, a2, b2)
                                    .build(),
                            ImmutableList.of(p.values(1, a1, a2), p.values(1, b1, b2)),
                            true);
                    // Dropping c2 changes EXCEPT tuple semantics; must not merge
                    ProjectNode pruningProject = p.project(Assignments.identity(c1), inner);
                    return p.except(
                            ImmutableListMultimap.of(e, c1, e, d),
                            ImmutableList.of(pruningProject, p.values(1, d)),
                            true);
                })
                .doesNotFire();
    }

    @Test
    public void testFlatteningThroughReorderedIdentityProjection()
    {
        tester().assertThat(new MergeExcept())
                .on(p -> {
                    Symbol a1 = p.symbol("a1");
                    Symbol a2 = p.symbol("a2");
                    Symbol b1 = p.symbol("b1");
                    Symbol b2 = p.symbol("b2");
                    Symbol c1 = p.symbol("c1");
                    Symbol c2 = p.symbol("c2");
                    Symbol inner1 = p.symbol("inner1");
                    Symbol inner2 = p.symbol("inner2");
                    Symbol out1 = p.symbol("out1");
                    Symbol out2 = p.symbol("out2");

                    ExceptNode inner = p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .putAll(inner1, a1, b1)
                                    .putAll(inner2, a2, b2)
                                    .build(),
                            ImmutableList.of(p.values(1, a1, a2), p.values(1, b1, b2)),
                            false);
                    ProjectNode reorderedIdentity = p.project(Assignments.identity(inner2, inner1), inner);
                    return p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .putAll(out1, inner2, c1)
                                    .putAll(out2, inner1, c2)
                                    .build(),
                            ImmutableList.of(reorderedIdentity, p.values(1, c1, c2)),
                            false);
                })
                .matches(
                        except(false, values("a1", "a2"), values("b1", "b2"), values("c1", "c2"))
                                .with(ExceptNode.class, node -> node.getSymbolMapping().equals(
                                        ImmutableListMultimap.<Symbol, Symbol>builder()
                                                .putAll(new Symbol(BIGINT, "out1"), new Symbol(BIGINT, "a2"), new Symbol(BIGINT, "b2"), new Symbol(BIGINT, "c1"))
                                                .putAll(new Symbol(BIGINT, "out2"), new Symbol(BIGINT, "a1"), new Symbol(BIGINT, "b1"), new Symbol(BIGINT, "c2"))
                                                .build())));
    }

    private PlanNode buildNestedExcept(PlanBuilder builder, boolean sourceDistinct, boolean parentDistinct)
    {
        Symbol v1 = builder.symbol("v_1");
        Symbol v2 = builder.symbol("v_2");
        Symbol a = builder.symbol("a");
        Symbol b = builder.symbol("b");
        Symbol c = builder.symbol("c");

        ExceptNode child1 = builder.except(
                ImmutableListMultimap.of(a, v1, a, v2),
                ImmutableList.of(builder.values(v1), builder.values(v2)),
                sourceDistinct);

        ValuesNode child2 = builder.values(b);

        return builder.except(
                ImmutableListMultimap.of(c, a, c, b),
                ImmutableList.of(child1, child2),
                parentDistinct);
    }

    private PlanNode buildThreeLevelExcept(PlanBuilder builder, boolean innerDistinct, boolean middleDistinct)
    {
        Symbol v1 = builder.symbol("v_1");
        Symbol v2 = builder.symbol("v_2");
        Symbol v3 = builder.symbol("v_3");
        Symbol v4 = builder.symbol("v_4");
        Symbol a = builder.symbol("a");
        Symbol b = builder.symbol("b");
        Symbol c = builder.symbol("c");

        ExceptNode inner = builder.except(
                ImmutableListMultimap.of(a, v1, a, v2),
                ImmutableList.of(builder.values(v1), builder.values(v2)),
                innerDistinct);

        ExceptNode middle = builder.except(
                ImmutableListMultimap.of(b, a, b, v3),
                ImmutableList.of(inner, builder.values(v3)),
                middleDistinct);

        return builder.except(
                ImmutableListMultimap.of(c, b, c, v4),
                ImmutableList.of(middle, builder.values(v4)),
                false);
    }
}
