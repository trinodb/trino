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

import com.google.common.collect.ImmutableMap;
import io.trino.spi.predicate.Domain;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.assertions.BasePlanTest;
import org.junit.jupiter.api.Test;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.assertions.PlanMatchPattern.any;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.strictConstrainedTableScan;

final class TestBooleanPredicatePushdown
        extends BasePlanTest
{
    private static final Expression STATUS_FILTER = comparison(EQUAL, new Reference(createVarcharType(1), "orderstatus"), new Constant(createVarcharType(1), utf8Slice("F")));

    @Test
    void testConditionalPredicate()
    {
        Expression condition = comparison(GREATER_THAN, new Reference(BIGINT, "orderkey"), new Constant(BIGINT, 5L));
        // TPC-H enforces the orderstatus constraint and returns the orderkey constraint to Trino.
        assertPlan(
                "SELECT orderkey, orderstatus FROM orders WHERE IF(orderkey > 5, orderstatus = 'F', false)",
                any(filter(
                        and(condition, ifExpression(condition, STATUS_FILTER, FALSE)),
                        strictConstrainedTableScan(
                                "orders",
                                ImmutableMap.of("orderkey", "orderkey", "orderstatus", "orderstatus"),
                                ImmutableMap.of("orderstatus", Domain.singleValue(createVarcharType(1), utf8Slice("F")))))));
    }

    @Test
    void testCoalesce()
    {
        assertPlan(
                "SELECT orderstatus FROM orders WHERE COALESCE(orderstatus = 'F', false)",
                any(filter(
                        new Coalesce(STATUS_FILTER, FALSE),
                        strictConstrainedTableScan(
                                "orders",
                                ImmutableMap.of("orderstatus", "orderstatus"),
                                ImmutableMap.of("orderstatus", Domain.singleValue(createVarcharType(1), utf8Slice("F")))))));
    }
}
