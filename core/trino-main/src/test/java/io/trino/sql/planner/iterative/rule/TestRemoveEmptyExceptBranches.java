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
import com.google.common.collect.ImmutableMap;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.ExceptNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.except;
import static io.trino.sql.planner.assertions.PlanMatchPattern.expression;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.singleGroupingSet;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;

public class TestRemoveEmptyExceptBranches
        extends BaseRuleTest
{
    @Test
    public void testDoNotEliminateNonEmptyBranches()
    {
        tester().assertThat(new RemoveEmptyExceptBranches())
                .on(p -> {
                    Symbol output = p.symbol("output");
                    Symbol input1 = p.symbol("input1");
                    Symbol input2 = p.symbol("input2");

                    return p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(output, input1)
                                    .put(output, input2)
                                    .build(),
                            ImmutableList.of(
                                    p.values(1, input1),
                                    p.values(2, input2)));
                })
                .doesNotFire();
    }

    @Test
    public void testRemoveEmptyBranches()
    {
        tester().assertThat(new RemoveEmptyExceptBranches())
                .on(p -> {
                    Symbol output = p.symbol("output", BIGINT);
                    Symbol input1 = p.symbol("input1", BIGINT);
                    Symbol input2 = p.symbol("input2", BIGINT);
                    Symbol input3 = p.symbol("input3", BIGINT);
                    Symbol input4 = p.symbol("input4", BIGINT);

                    return p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(output, input1)
                                    .put(output, input2)
                                    .put(output, input3)
                                    .put(output, input4)
                                    .build(),
                            ImmutableList.of(
                                    p.values(1, input1),
                                    p.values(0, input2),
                                    p.values(2, input3),
                                    p.values(0, input4)));
                })
                .matches(
                        except(
                                values(List.of("input1"), List.of(List.of(new Constant(BIGINT, null)))),
                                values(List.of("input3"), List.of(List.of(new Constant(BIGINT, null)), List.of(new Constant(BIGINT, null))))));
    }

    @Test
    public void testReplaceRedundantExceptAll()
    {
        tester().assertThat(new RemoveEmptyExceptBranches())
                .on(p -> {
                    Symbol output = p.symbol("output", BIGINT);
                    Symbol input1 = p.symbol("input1", BIGINT);
                    Symbol input2 = p.symbol("input2", BIGINT);

                    return p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(output, input1)
                                    .put(output, input2)
                                    .build(),
                            ImmutableList.of(
                                    p.values(1, input1),
                                    p.values(0, input2)),
                            false);
                })
                .matches(
                        project(
                                ImmutableMap.of("output", expression(new Reference(BIGINT, "input1"))),
                                values(ImmutableList.of("input1"), ImmutableList.of(ImmutableList.of(new Constant(BIGINT, null))))));
    }

    @Test
    public void testReplaceRedundantExceptDistinct()
    {
        tester().assertThat(new RemoveEmptyExceptBranches())
                .on(p -> {
                    Symbol output = p.symbol("output", BIGINT);
                    Symbol input1 = p.symbol("input1", BIGINT);
                    Symbol input2 = p.symbol("input2", BIGINT);

                    return p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(output, input1)
                                    .put(output, input2)
                                    .build(),
                            ImmutableList.of(
                                    p.values(1, input1),
                                    p.values(0, input2)),
                            true);
                })
                .matches(
                        aggregation(
                                singleGroupingSet("output"),
                                ImmutableMap.of(),
                                Optional.empty(),
                                Step.SINGLE,
                                project(
                                        ImmutableMap.of("output", expression(new Reference(BIGINT, "input1"))),
                                        values(ImmutableList.of("input1"), ImmutableList.of(ImmutableList.of(new Constant(BIGINT, null)))))));
    }

    @Test
    public void testRemoveEmptyBranchesMultiColumn()
    {
        tester().assertThat(new RemoveEmptyExceptBranches())
                .on(p -> {
                    Symbol outA = p.symbol("out_a", BIGINT);
                    Symbol outB = p.symbol("out_b", BIGINT);
                    Symbol a1 = p.symbol("a1", BIGINT);
                    Symbol b1 = p.symbol("b1", BIGINT);
                    Symbol a2 = p.symbol("a2", BIGINT);
                    Symbol b2 = p.symbol("b2", BIGINT);
                    Symbol a3 = p.symbol("a3", BIGINT);
                    Symbol b3 = p.symbol("b3", BIGINT);
                    Symbol a4 = p.symbol("a4", BIGINT);
                    Symbol b4 = p.symbol("b4", BIGINT);

                    return p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .putAll(outA, a1, a2, a3, a4)
                                    .putAll(outB, b1, b2, b3, b4)
                                    .build(),
                            ImmutableList.of(
                                    p.values(1, a1, b1),
                                    p.values(1, a2, b2),
                                    p.values(0, a3, b3),
                                    p.values(2, a4, b4)),
                            false);
                })
                .matches(
                        except(
                                false,
                                values(List.of("a1", "b1"), List.of(List.of(new Constant(BIGINT, null), new Constant(BIGINT, null)))),
                                values(List.of("a2", "b2"), List.of(List.of(new Constant(BIGINT, null), new Constant(BIGINT, null)))),
                                values(List.of("a4", "b4"), List.of(
                                        List.of(new Constant(BIGINT, null), new Constant(BIGINT, null)),
                                        List.of(new Constant(BIGINT, null), new Constant(BIGINT, null)))))
                                .with(ExceptNode.class, node -> node.getSymbolMapping().equals(
                                        ImmutableListMultimap.<Symbol, Symbol>builder()
                                                .putAll(new Symbol(BIGINT, "out_a"), new Symbol(BIGINT, "a1"), new Symbol(BIGINT, "a2"), new Symbol(BIGINT, "a4"))
                                                .putAll(new Symbol(BIGINT, "out_b"), new Symbol(BIGINT, "b1"), new Symbol(BIGINT, "b2"), new Symbol(BIGINT, "b4"))
                                                .build())));
    }

    @Test
    public void testRemoveExceptWhenSetEmpty()
    {
        tester().assertThat(new RemoveEmptyExceptBranches())
                .on(p -> {
                    Symbol output = p.symbol("output");
                    Symbol input1 = p.symbol("input1");
                    Symbol input2 = p.symbol("input2");
                    Symbol input3 = p.symbol("input3");
                    Symbol input4 = p.symbol("input4");

                    return p.except(
                            ImmutableListMultimap.<Symbol, Symbol>builder()
                                    .put(output, input1)
                                    .put(output, input2)
                                    .put(output, input3)
                                    .put(output, input4)
                                    .build(),
                            ImmutableList.of(
                                    p.values(0, input1),
                                    p.values(1, input2),
                                    p.values(2, input3),
                                    p.values(0, input4)));
                })
                .matches(values("output"));
    }
}
