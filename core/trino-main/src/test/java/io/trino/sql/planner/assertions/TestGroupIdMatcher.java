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
package io.trino.sql.planner.assertions;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static org.assertj.core.api.Assertions.assertThat;

public class TestGroupIdMatcher
{
    @Test
    public void testRenamedGroupingColumnMatchesRegardlessOfOrder()
    {
        Symbol a = new Symbol(BIGINT, "input_a");
        Symbol d = new Symbol(BIGINT, "input_d");
        Symbol groupingKey = new Symbol(BIGINT, "input_grouping_key");
        Symbol aNonDistinct = new Symbol(BIGINT, "gid_a");
        Symbol dNonDistinct = new Symbol(BIGINT, "gid_d");
        Symbol groupId = new Symbol(BIGINT, "group_id");

        ValuesNode source = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(a, d, groupingKey));
        // Columns within the grouping set appear in a different order
        GroupIdNode node = new GroupIdNode(
                new PlanNodeId("groupId"),
                source,
                ImmutableList.of(ImmutableList.of(dNonDistinct, groupingKey, aNonDistinct)),
                ImmutableMap.of(
                        groupingKey, groupingKey,
                        aNonDistinct, a,
                        dNonDistinct, d),
                ImmutableList.of(),
                groupId);

        GroupIdMatcher matcher = new GroupIdMatcher(
                ImmutableList.of(ImmutableList.of("groupingKey", "a-non-distinct", "d-non-distinct")),
                ImmutableMap.of(
                        "a-non-distinct", "a",
                        "d-non-distinct", "d"),
                ImmutableList.of(),
                "group_id");

        SymbolAliases aliases = SymbolAliases.builder()
                .put("a", a.toSymbolReference())
                .put("d", d.toSymbolReference())
                .put("groupingKey", groupingKey.toSymbolReference())
                .build();

        MatchResult result = matcher.detailMatches(node, matchContext(aliases));
        assertThat(result.isMatch()).isTrue();
        assertThat(result.getAliases().getSymbol("a-non-distinct")).isEqualTo(aNonDistinct);
        assertThat(result.getAliases().getSymbol("d-non-distinct")).isEqualTo(dNonDistinct);
        assertThat(result.getAliases().getSymbol("group_id")).isEqualTo(groupId);
    }

    @Test
    public void testUnrenamedActualColumnDoesNotMatchExpectedRename()
    {
        Symbol a = new Symbol(BIGINT, "input_a");
        Symbol groupingKey = new Symbol(BIGINT, "input_grouping_key");
        Symbol groupId = new Symbol(BIGINT, "group_id");

        ValuesNode source = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(a, groupingKey));
        GroupIdNode node = new GroupIdNode(
                new PlanNodeId("groupId"),
                source,
                ImmutableList.of(ImmutableList.of(groupingKey, a)),
                ImmutableMap.of(
                        groupingKey, groupingKey,
                        a, a),
                ImmutableList.of(),
                groupId);

        GroupIdMatcher matcher = new GroupIdMatcher(
                ImmutableList.of(ImmutableList.of("groupingKey", "a-non-distinct")),
                ImmutableMap.of("a-non-distinct", "a"),
                ImmutableList.of(),
                "group_id");

        SymbolAliases aliases = SymbolAliases.builder()
                .put("a", a.toSymbolReference())
                .put("groupingKey", groupingKey.toSymbolReference())
                .build();

        MatchResult result = matcher.detailMatches(node, matchContext(aliases));
        assertThat(result.isMatch()).isFalse();
    }

    @Test
    public void testUnexpectedExtraColumnDoesNotMatchWhenInputsOverlap()
    {
        Symbol a = new Symbol(BIGINT, "input_a");
        Symbol b = new Symbol(BIGINT, "input_b");
        Symbol gidA = new Symbol(BIGINT, "gid_a");
        Symbol groupId = new Symbol(BIGINT, "group_id");

        ValuesNode source = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(a, b));
        GroupIdNode node = new GroupIdNode(
                new PlanNodeId("groupId"),
                source,
                ImmutableList.of(ImmutableList.of(b, gidA)),
                ImmutableMap.of(
                        b, b,
                        gidA, a),
                ImmutableList.of(),
                groupId);

        GroupIdMatcher matcher = new GroupIdMatcher(
                ImmutableList.of(ImmutableList.of("copy", "a")),
                ImmutableMap.of("copy", "a"),
                ImmutableList.of(),
                "group_id");

        SymbolAliases aliases = SymbolAliases.builder()
                .put("a", a.toSymbolReference())
                .put("b", b.toSymbolReference())
                .build();

        MatchResult result = matcher.detailMatches(node, matchContext(aliases));
        assertThat(result.isMatch()).isFalse();
    }

    @Test
    public void testRenamedColumnBindingPersistsAcrossGroupingSets()
    {
        Symbol a = new Symbol(BIGINT, "input_a");
        Symbol b = new Symbol(BIGINT, "input_b");
        Symbol gidA1 = new Symbol(BIGINT, "gid_a_1");
        Symbol gidA2 = new Symbol(BIGINT, "gid_a_2");
        Symbol groupId = new Symbol(BIGINT, "group_id");

        ValuesNode source = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(a, b));
        SymbolAliases aliases = SymbolAliases.builder()
                .put("a", a.toSymbolReference())
                .put("b", b.toSymbolReference())
                .build();

        GroupIdMatcher sameRenameMatcher = new GroupIdMatcher(
                ImmutableList.of(
                        ImmutableList.of("a_copy", "b"),
                        ImmutableList.of("a_copy")),
                ImmutableMap.of("a_copy", "a"),
                ImmutableList.of(),
                "group_id");

        GroupIdNode consistentNode = new GroupIdNode(
                new PlanNodeId("groupId"),
                source,
                ImmutableList.of(
                        ImmutableList.of(b, gidA1),
                        ImmutableList.of(gidA1)),
                ImmutableMap.of(
                        b, b,
                        gidA1, a),
                ImmutableList.of(),
                groupId);

        MatchResult consistentResult = sameRenameMatcher.detailMatches(consistentNode, matchContext(aliases));
        assertThat(consistentResult.isMatch()).isTrue();
        assertThat(consistentResult.getAliases().getSymbol("a_copy")).isEqualTo(gidA1);

        GroupIdNode inconsistentNode = new GroupIdNode(
                new PlanNodeId("groupId"),
                source,
                ImmutableList.of(
                        ImmutableList.of(b, gidA1),
                        ImmutableList.of(gidA2)),
                ImmutableMap.of(
                        b, b,
                        gidA1, a,
                        gidA2, a),
                ImmutableList.of(),
                groupId);

        assertThat(sameRenameMatcher.detailMatches(inconsistentNode, matchContext(aliases)).isMatch()).isFalse();

        // Two renames of the same input: the second set lists the new rename before the already-bound one
        GroupIdMatcher twoRenamesMatcher = new GroupIdMatcher(
                ImmutableList.of(
                        ImmutableList.of("a_copy_1"),
                        ImmutableList.of("a_copy_2", "a_copy_1")),
                ImmutableMap.of(
                        "a_copy_1", "a",
                        "a_copy_2", "a"),
                ImmutableList.of(),
                "group_id");

        GroupIdNode twoRenamesNode = new GroupIdNode(
                new PlanNodeId("groupId"),
                source,
                ImmutableList.of(
                        ImmutableList.of(gidA1),
                        ImmutableList.of(gidA1, gidA2)),
                ImmutableMap.of(
                        gidA1, a,
                        gidA2, a),
                ImmutableList.of(),
                groupId);

        MatchResult twoRenamesResult = twoRenamesMatcher.detailMatches(twoRenamesNode, matchContext(aliases));
        assertThat(twoRenamesResult.isMatch()).isTrue();
        assertThat(twoRenamesResult.getAliases().getSymbol("a_copy_1")).isEqualTo(gidA1);
        assertThat(twoRenamesResult.getAliases().getSymbol("a_copy_2")).isEqualTo(gidA2);
    }

    private static MatchContext matchContext(SymbolAliases aliases)
    {
        return new MatchContext(
                _ -> PlanNodeStatsEstimate.unknown(),
                TEST_SESSION,
                PLANNER_CONTEXT.getMetadata(),
                aliases,
                new MatchingDynamicFilters());
    }
}
