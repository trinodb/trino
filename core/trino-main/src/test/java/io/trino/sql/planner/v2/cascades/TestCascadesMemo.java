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
package io.trino.sql.planner.v2.cascades;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.v2.cascades.operator.LogicalFilter;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableScan;
import io.trino.sql.planner.v2.cascades.operator.PhysicalFilter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Distributed;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.LogicalProperties;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import io.trino.sql.planner.v2.cascades.property.PropertyPool;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import io.trino.sql.planner.v2.cascades.property.RowEstimate;
import io.trino.sql.planner.v2.cascades.property.StatsConfidence;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.ESTIMATED;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.EXACT;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.HEURISTIC_DEFAULT;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestCascadesMemo
{
    private static final SymbolSet OUTPUT = SymbolSet.of(0, 1);

    @Test
    void testEqualExpressionsShareGroup()
    {
        CascadesMemo memo = new CascadesMemo();
        int left = group(memo, "left");
        int right = group(memo, "right");
        assertThat(group(memo, "left")).isEqualTo(left);
        assertThat(right).isNotEqualTo(left);

        int join = group(memo, "join", left, right);
        assertThat(group(memo, "join", left, right)).isEqualTo(join);
        assertThat(group(memo, "join", right, left)).isNotEqualTo(join);
        assertThat(group(memo, "other join", left, right)).isNotEqualTo(join);
        assertThat(memo.groupCount()).isEqualTo(5);
    }

    @Test
    void testPropertiesAreComputedOncePerGroup()
    {
        CascadesMemo memo = new CascadesMemo();
        int group = memo.findOrCreateGroup(logical("scan"), () -> properties(EXACT, 5));
        int again = memo.findOrCreateGroup(logical("scan"), () -> {
            throw new AssertionError("properties computed again");
        });
        assertThat(again).isEqualTo(group);
    }

    @Test
    void testManyExpressions()
    {
        // grow every array and the hash table a few times
        CascadesMemo memo = new CascadesMemo();
        for (int i = 0; i < 1_000; i++) {
            assertThat(group(memo, "leaf" + i)).isEqualTo(i);
        }
        for (int i = 0; i < 1_000; i++) {
            assertThat(group(memo, "leaf" + i)).isEqualTo(i);
        }
        assertThat(memo.expressionCount()).isEqualTo(1_000);
    }

    @Test
    void testAddExpressions()
    {
        CascadesMemo memo = new CascadesMemo();
        int left = scan(memo, "left");
        int right = scan(memo, "right");
        int join = group(memo, "join", left, right);

        int commuted = memo.addLogicalExpression(logical("join"), join, right, left).orElseThrow();
        assertThat(memo.addLogicalExpression(logical("join"), join, right, left)).isEmpty();
        assertThat(memo.groupOf(commuted)).isEqualTo(join);

        int physical = memo.addPhysicalExpression(physical("hash join"), join, left, right).orElseThrow();
        assertThat(memo.addPhysicalExpression(physical("hash join"), join, left, right)).isEmpty();

        assertThat(memo.group(join).logicalExpressions().toIntArray()).containsExactly(2, commuted);
        assertThat(memo.group(join).physicalExpressions().toIntArray()).containsExactly(physical);
    }

    @Test
    void testMergeCombinesProperties()
    {
        CascadesMemo memo = new CascadesMemo();
        int guess = memo.findOrCreateGroup(logical("guess"), () -> properties(HEURISTIC_DEFAULT, 1_000));
        int estimate = memo.findOrCreateGroup(logical("estimate"), () -> properties(ESTIMATED, 10));

        // a rule finds that both groups contain the same expression
        assertThat(memo.addLogicalExpression(logical("estimate"), guess)).isEmpty();

        assertThat(memo.canonicalGroup(estimate)).isEqualTo(guess);
        assertThat(memo.group(estimate)).isSameAs(memo.group(guess));
        assertThat(memo.group(guess).logicalExpressions().toIntArray()).hasSize(2);
        assertThat(memo.group(guess).properties().confidence()).isEqualTo(ESTIMATED);
        assertThat(memo.group(guess).properties().outputRowCount()).isEqualTo(10);
    }

    @Test
    void testMergeReachesParents()
    {
        CascadesMemo memo = new CascadesMemo();
        int first = scan(memo, "first");
        int second = scan(memo, "second");
        int firstFilter = group(memo, "filter", first);
        int secondFilter = group(memo, "filter", second);
        int firstLimit = group(memo, "limit", firstFilter);
        int secondLimit = group(memo, "limit", secondFilter);

        memo.merge(first, second);

        // the parents have become equal expressions, all the way up
        assertThat(memo.canonicalGroup(secondFilter)).isEqualTo(firstFilter);
        assertThat(memo.canonicalGroup(secondLimit)).isEqualTo(firstLimit);
        assertThat(memo.group(firstFilter).logicalExpressions().toIntArray()).hasSize(1);
        assertThat(memo.group(firstLimit).logicalExpressions().toIntArray()).hasSize(1);
        assertThat(group(memo, "filter", second)).isEqualTo(firstFilter);
    }

    @Test
    void testMergeReconcilesWinners()
    {
        PropertyPool pool = new PropertyPool();
        OptimizationGoal single = pool.goal(pool.properties(new Single()));
        OptimizationGoal distributed = pool.goal(pool.properties(new Distributed()));

        CascadesMemo memo = new CascadesMemo();
        int first = scan(memo, "first");
        int second = scan(memo, "second");
        int parent = group(memo, "filter", second);
        offerOptimal(memo.group(first), single, winner("first", 10, pool));
        offerOptimal(memo.group(second), single, winner("second", 7, pool));
        offerOptimal(memo.group(second), distributed, winner("second", 3, pool));
        offerOptimal(memo.group(parent), single, winner("parent", 20, pool));
        memo.group(first).setExplored();
        memo.group(second).setExplored();

        int merged = memo.merge(first, second);

        assertThat(memo.group(merged).winners().cost(single)).isEqualTo(7);
        assertThat(memo.group(merged).winners().cost(distributed)).isEqualTo(3);
        // the combined groups have plans that were not part of either search
        assertThat(memo.group(merged).isExplored()).isFalse();
        assertThat(memo.group(merged).winners().isOptimal(single)).isFalse();
        assertThat(memo.group(parent).winners().isOptimal(single)).isFalse();
        assertThat(memo.group(parent).winners().cost(single)).isEqualTo(20);
    }

    @Test
    void testRedundantOperatorDoesNotCreateCycle()
    {
        CascadesMemo memo = new CascadesMemo();
        int scan = scan(memo, "scan");
        int project = group(memo, "project", scan);
        int filter = group(memo, "filter", project);
        int limit = group(memo, "limit", filter);

        // a rule finds that the filter and the project together change nothing
        int merged = memo.merge(filter, scan);

        assertThat(memo.group(merged).logicalExpressions().toIntArray()).hasSize(1);
        assertThat(memo.expression(memo.group(merged).logicalExpressions().getInt(0)).operator()).isInstanceOf(LogicalTableScan.class);
        assertThat(memo.expression(memo.group(limit).logicalExpressions().getInt(0)).inputGroups().toIntArray()).containsExactly(merged);

        // the same fact found in a different way is recognized as useless
        assertThat(memo.addLogicalExpression(logical("sort"), merged, project)).isEmpty();
        assertThat(memo.group(merged).logicalExpressions().toIntArray()).hasSize(1);
    }

    @Test
    void testRedundantJoin()
    {
        CascadesMemo memo = new CascadesMemo();
        int fact = scan(memo, "fact");
        int dimension = scan(memo, "dimension");
        int other = scan(memo, "other");
        int filter = group(memo, "filter", fact);
        int join = group(memo, "join", filter, dimension);
        int parent = group(memo, "join", other, fact);

        // a rule finds that the filter keeps every row, and that the join finds one match for each of them
        int merged = memo.merge(join, fact);

        // the filter still has a plan, but the group no longer reads itself
        assertThat(memo.group(merged).logicalExpressions().toIntArray()).hasSize(1);
        assertThat(memo.group(filter).logicalExpressions().toIntArray()).hasSize(1);
        assertThat(memo.expression(memo.group(filter).logicalExpressions().getInt(0)).inputGroups().toIntArray()).containsExactly(merged);
        // the combined group can also be used where only one of the two was known
        assertThat(memo.addLogicalExpression(logical("commuted join"), parent, merged, other)).isPresent();
    }

    @Test
    void testMergeRemovesDuplicatePhysicalExpressions()
    {
        CascadesMemo memo = new CascadesMemo();
        int first = scan(memo, "first");
        int second = scan(memo, "second");
        int filter = group(memo, "filter", first);
        memo.addPhysicalExpression(physical("filter"), filter, first);
        memo.addPhysicalExpression(physical("filter"), filter, second);

        memo.merge(first, second);

        assertThat(memo.group(filter).physicalExpressions().toIntArray()).hasSize(1);
    }

    @Test
    void testAlternativeWithMoreTables()
    {
        CascadesMemo memo = new CascadesMemo();
        int table = scan(memo, "table");
        int materializedView = scan(memo, "materialized view");
        int aggregation = group(memo, "aggregation", table);
        int limit = group(memo, "limit", aggregation);

        assertThat(memo.addLogicalExpression(logical("project"), aggregation, materializedView)).isPresent();

        assertThat(memo.group(aggregation).baseTables()).isEqualTo(0b11);
        assertThat(memo.group(limit).baseTables()).isEqualTo(0b11);
    }

    @Test
    void testRemoveUnusedGroups()
    {
        CascadesMemo memo = new CascadesMemo();
        int table = scan(memo, "table");
        int oldFilter = group(memo, "old", table);
        int groupsBefore = memo.groupCount();
        int unused = group(memo, "unused", table);
        int alternativeOfOldGroup = group(memo, "alternative", table);
        memo.addLogicalExpression(logical("limit"), oldFilter, alternativeOfOldGroup);
        int input = group(memo, "input", table);
        int root = group(memo, "root", input);

        memo.removeUnusedGroups(groupsBefore, root);

        assertThat(memo.groups().stream().map(Group::id)).containsExactly(table, oldFilter, alternativeOfOldGroup, input, root);
        assertThatThrownBy(() -> memo.group(unused)).hasMessage("group has been removed: " + unused);
        // The operator is not found anymore, and gets a new id
        assertThat(group(memo, "unused", table)).isGreaterThan(root);
        assertThat(group(memo, "root", input)).isEqualTo(root);
    }

    private static void offerOptimal(Group group, OptimizationGoal goal, Winner winner)
    {
        group.winners().offer(goal, winner);
        group.winners().raiseLowerBound(goal, winner.cost());
    }

    private static Winner winner(String name, double cost, PropertyPool pool)
    {
        return new Winner(physical(name), ImmutableList.of(), pool.properties(new Single()), cost);
    }

    private static int scan(CascadesMemo memo, String table)
    {
        TableScanNode node = new TableScanNode(new PlanNodeId(table), TEST_TABLE_HANDLE, ImmutableList.of(), ImmutableMap.of(), TupleDomain.all(), Optional.empty(), false, Optional.empty());
        return memo.findOrCreateGroup(new LogicalTableScan(node), () -> properties(EXACT, 100));
    }

    private static int group(CascadesMemo memo, String operator, int... inputs)
    {
        return memo.findOrCreateGroup(logical(operator), () -> properties(ESTIMATED, 100), inputs);
    }

    private static GroupProperties properties(StatsConfidence confidence, double rowCount)
    {
        return new GroupProperties(
                new LogicalProperties(OUTPUT, RowConstraints.none(), false),
                new RowEstimate(new PlanNodeStatsEstimate(rowCount, ImmutableMap.of()), confidence, 1, rowCount * 8));
    }

    /**
     * The memo does not look at what an operator means, so a filter with a name can stand for any of them,
     * except for a table scan.
     */
    private static LogicalOperator logical(String name)
    {
        return new LogicalFilter(new Reference(BOOLEAN, name));
    }

    private static PhysicalOperator physical(String name)
    {
        return new PhysicalFilter(new LogicalFilter(new Reference(BOOLEAN, name)));
    }
}
