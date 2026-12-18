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
import com.google.common.collect.ImmutableMap;
import io.trino.spi.block.SqlMap;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.RuleAssert;
import io.trino.sql.planner.plan.UnnestNode.Mapping;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SystemSessionProperties.PUSH_UNNEST_INTO_VALUES_MAX_ROW_COUNT;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.RowType.anonymousRow;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.util.StructuralTestUtil.arrayBlockOf;
import static io.trino.util.StructuralTestUtil.mapType;
import static io.trino.util.StructuralTestUtil.sqlRowOf;

class TestPushUnnestIntoValues
        extends BaseRuleTest
{
    private static final ArrayType BIGINT_ARRAY = new ArrayType(BIGINT);

    @Test
    public void testUnnestWithOrdinalityOfArraysOfDifferentLengthPadsWithNulls()
    {
        tester().assertThat(new PushUnnestIntoValues())
                .on(p -> {
                    Symbol id = p.symbol("id", BIGINT);
                    Symbol first = p.symbol("first", BIGINT_ARRAY);
                    Symbol second = p.symbol("second", BIGINT_ARRAY);
                    return p.unnest(
                            ImmutableList.of(id),
                            ImmutableList.of(
                                    new Mapping(first, ImmutableList.of(p.symbol("first_element", BIGINT))),
                                    new Mapping(second, ImmutableList.of(p.symbol("second_element", BIGINT)))),
                            Optional.of(p.symbol("ordinality", BIGINT)),
                            INNER,
                            p.values(
                                    ImmutableList.of(id, first, second),
                                    ImmutableList.of(
                                            ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT_ARRAY, createLongsBlock(10L, 11L)), new Constant(BIGINT_ARRAY, createLongsBlock(20L))),
                                            ImmutableList.of(new Constant(BIGINT, 2L), new Constant(BIGINT_ARRAY, createLongsBlock(12L)), new Constant(BIGINT_ARRAY, null)))));
                })
                .matches(values(
                        ImmutableList.of("id", "first_element", "second_element", "ordinality"),
                        ImmutableList.of(
                                ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 10L), new Constant(BIGINT, 20L), new Constant(BIGINT, 1L)),
                                ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 11L), new Constant(BIGINT, null), new Constant(BIGINT, 2L)),
                                ImmutableList.of(new Constant(BIGINT, 2L), new Constant(BIGINT, 12L), new Constant(BIGINT, null), new Constant(BIGINT, 1L)))));
    }

    @Test
    public void testInnerUnnestOfNullAndEmptyArraysOutputsNoRows()
    {
        tester().assertThat(new PushUnnestIntoValues())
                .on(p -> {
                    Symbol array = p.symbol("array", BIGINT_ARRAY);
                    return p.unnest(
                            ImmutableList.of(),
                            ImmutableList.of(new Mapping(array, ImmutableList.of(p.symbol("element", BIGINT)))),
                            p.values(
                                    ImmutableList.of(array),
                                    ImmutableList.of(
                                            ImmutableList.of(new Constant(BIGINT_ARRAY, null)),
                                            ImmutableList.of(new Constant(BIGINT_ARRAY, createLongsBlock(ImmutableList.of()))))));
                })
                .matches(values(
                        ImmutableList.of("element"),
                        ImmutableList.of()));
    }

    @Test
    public void testLeftUnnestOfNullAndEmptyArraysOutputsNullRow()
    {
        tester().assertThat(new PushUnnestIntoValues())
                .on(p -> {
                    Symbol array = p.symbol("array", BIGINT_ARRAY);
                    return p.unnest(
                            ImmutableList.of(),
                            ImmutableList.of(new Mapping(array, ImmutableList.of(p.symbol("element", BIGINT)))),
                            Optional.of(p.symbol("ordinality", BIGINT)),
                            LEFT,
                            p.values(
                                    ImmutableList.of(array),
                                    ImmutableList.of(
                                            ImmutableList.of(new Constant(BIGINT_ARRAY, createLongsBlock(7L))),
                                            ImmutableList.of(new Constant(BIGINT_ARRAY, createLongsBlock(ImmutableList.of()))),
                                            ImmutableList.of(new Constant(BIGINT_ARRAY, null)))));
                })
                .matches(values(
                        ImmutableList.of("element", "ordinality"),
                        ImmutableList.of(
                                ImmutableList.of(new Constant(BIGINT, 7L), new Constant(BIGINT, 1L)),
                                ImmutableList.of(new Constant(BIGINT, null), new Constant(BIGINT, null)),
                                ImmutableList.of(new Constant(BIGINT, null), new Constant(BIGINT, null)))));
    }

    @Test
    public void testUnnestOfRowConstant()
    {
        RowType rowType = anonymousRow(BIGINT, BIGINT_ARRAY);
        tester().assertThat(new PushUnnestIntoValues())
                .on(p -> {
                    Symbol id = p.symbol("id", BIGINT);
                    Symbol array = p.symbol("array", BIGINT_ARRAY);
                    return p.unnest(
                            ImmutableList.of(id),
                            ImmutableList.of(new Mapping(array, ImmutableList.of(p.symbol("element", BIGINT)))),
                            p.valuesOfExpressions(
                                    ImmutableList.of(id, array),
                                    ImmutableList.of(new Constant(rowType, sqlRowOf(rowType, 1L, ImmutableList.of(10L, 11L))))));
                })
                .matches(values(
                        ImmutableList.of("id", "element"),
                        ImmutableList.of(
                                ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 10L)),
                                ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 11L)))));
    }

    @Test
    public void testDoesNotFireForNonConstantRow()
    {
        tester().assertThat(new PushUnnestIntoValues())
                .on(p -> {
                    Symbol array = p.symbol("array", BIGINT_ARRAY);
                    return p.unnest(
                            ImmutableList.of(),
                            ImmutableList.of(new Mapping(array, ImmutableList.of(p.symbol("element", BIGINT)))),
                            p.values(
                                    ImmutableList.of(array),
                                    ImmutableList.of(ImmutableList.of(new Reference(BIGINT_ARRAY, "correlated")))));
                })
                .doesNotFire();
    }

    @Test
    public void testUnnestOfArrayOfRowsOutputsFields()
    {
        RowType rowType = anonymousRow(BIGINT, BIGINT);
        ArrayType rowArray = new ArrayType(rowType);
        tester().assertThat(new PushUnnestIntoValues())
                .on(p -> {
                    Symbol array = p.symbol("array", rowArray);
                    return p.unnest(
                            ImmutableList.of(),
                            ImmutableList.of(new Mapping(array, ImmutableList.of(p.symbol("first", BIGINT), p.symbol("second", BIGINT)))),
                            p.values(
                                    ImmutableList.of(array),
                                    ImmutableList.of(ImmutableList.of(new Constant(rowArray, arrayBlockOf(rowType, sqlRowOf(rowType, 1L, 2L), null))))));
                })
                .matches(values(
                        ImmutableList.of("first", "second"),
                        ImmutableList.of(
                                ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 2L)),
                                ImmutableList.of(new Constant(BIGINT, null), new Constant(BIGINT, null)))));
    }

    @Test
    public void testUnnestOfMapShorterThanArrayPadsKeyAndValueWithNulls()
    {
        MapType mapType = mapType(BIGINT, BIGINT);
        // the second map of a block starts at a non-zero offset in the key and value blocks
        SqlMap secondMap = mapType.getObject(arrayBlockOf(mapType, ImmutableMap.of(0L, 0L), ImmutableMap.of(1L, 10L)), 1);
        tester().assertThat(new PushUnnestIntoValues())
                .on(p -> {
                    Symbol map = p.symbol("map", mapType);
                    Symbol array = p.symbol("array", BIGINT_ARRAY);
                    return p.unnest(
                            ImmutableList.of(),
                            ImmutableList.of(
                                    new Mapping(map, ImmutableList.of(p.symbol("key", BIGINT), p.symbol("value", BIGINT))),
                                    new Mapping(array, ImmutableList.of(p.symbol("element", BIGINT)))),
                            p.values(
                                    ImmutableList.of(map, array),
                                    ImmutableList.of(ImmutableList.of(
                                            new Constant(mapType, secondMap),
                                            new Constant(BIGINT_ARRAY, createLongsBlock(5L, 6L))))));
                })
                .matches(values(
                        ImmutableList.of("key", "value", "element"),
                        ImmutableList.of(
                                ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 10L), new Constant(BIGINT, 5L)),
                                ImmutableList.of(new Constant(BIGINT, null), new Constant(BIGINT, null), new Constant(BIGINT, 6L)))));
    }

    @Test
    public void testDoesNotFireForFullUnnest()
    {
        tester().assertThat(new PushUnnestIntoValues())
                .on(p -> {
                    Symbol array = p.symbol("array", BIGINT_ARRAY);
                    return p.unnest(
                            ImmutableList.of(),
                            ImmutableList.of(new Mapping(array, ImmutableList.of(p.symbol("element", BIGINT)))),
                            Optional.empty(),
                            FULL,
                            p.values(
                                    ImmutableList.of(array),
                                    ImmutableList.of(ImmutableList.of(new Constant(BIGINT_ARRAY, createLongsBlock(0L, 1L))))));
                })
                .doesNotFire();
    }

    @Test
    public void testMaxRowCount()
    {
        unnestOfThreeElementsInTwoRows(3)
                .matches(values(
                        ImmutableList.of("element"),
                        ImmutableList.of(
                                ImmutableList.of(new Constant(BIGINT, 0L)),
                                ImmutableList.of(new Constant(BIGINT, 1L)),
                                ImmutableList.of(new Constant(BIGINT, 2L)))));

        unnestOfThreeElementsInTwoRows(2)
                .doesNotFire();
    }

    private RuleAssert unnestOfThreeElementsInTwoRows(int maxRowCount)
    {
        return tester().assertThat(new PushUnnestIntoValues())
                .setSystemProperty(PUSH_UNNEST_INTO_VALUES_MAX_ROW_COUNT, String.valueOf(maxRowCount))
                .on(p -> {
                    Symbol array = p.symbol("array", BIGINT_ARRAY);
                    return p.unnest(
                            ImmutableList.of(),
                            ImmutableList.of(new Mapping(array, ImmutableList.of(p.symbol("element", BIGINT)))),
                            p.values(
                                    ImmutableList.of(array),
                                    ImmutableList.of(
                                            ImmutableList.of(new Constant(BIGINT_ARRAY, createLongsBlock(0L, 1L))),
                                            ImmutableList.of(new Constant(BIGINT_ARRAY, createLongsBlock(2L))))));
                });
    }
}
