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
import io.airlift.slice.Slices;
import io.trino.connector.CatalogHandle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.plugin.tpch.TpchColumnHandle;
import io.trino.plugin.tpch.TpchTableHandle;
import io.trino.plugin.tpch.TpchTransactionHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.function.OperatorType;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrExpressionEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.plan.FilterNode;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.BuiltinFunctionCallBuilder.resolve;
import static io.trino.sql.planner.assertions.PlanMatchPattern.constrainedTableScanWithTableLayout;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRemoveRedundantPredicateAboveTableScan
        extends BaseRuleTest
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction MODULO_BIGINT = FUNCTIONS.resolveOperator(OperatorType.MODULO, ImmutableList.of(BIGINT, BIGINT));
    private static final ResolvedFunction MODULO_INTEGER = FUNCTIONS.resolveOperator(OperatorType.MODULO, ImmutableList.of(INTEGER, INTEGER));

    private RemoveRedundantPredicateAboveTableScan removeRedundantPredicateAboveTableScan;
    private TableHandle nationTableHandle;
    private TableHandle ordersTableHandle;

    @BeforeAll
    public void setUpBeforeClass()
    {
        removeRedundantPredicateAboveTableScan = new RemoveRedundantPredicateAboveTableScan(tester().getPlannerContext());
        CatalogHandle catalogHandle = tester().getCurrentCatalogHandle();
        TpchTableHandle nation = new TpchTableHandle("sf1", "nation", 1.0);
        nationTableHandle = new TableHandle(
                catalogHandle,
                nation,
                new TpchTransactionHandle());

        TpchTableHandle orders = new TpchTableHandle("sf1", "orders", 1.0);
        ordersTableHandle = new TableHandle(
                catalogHandle,
                orders,
                new TpchTransactionHandle());
    }

    @Test
    public void doesNotFireIfNoTableScan()
    {
        tester().assertThat(removeRedundantPredicateAboveTableScan)
                .on(p -> p.values(p.symbol("a", BIGINT)))
                .doesNotFire();
    }

    @Test
    public void consumesDeterministicPredicateIfNewDomainIsSame()
    {
        ColumnHandle columnHandle = new TpchColumnHandle("nationkey", BIGINT);
        tester().assertThat(removeRedundantPredicateAboveTableScan)
                .on(p -> p.filter(
                        comparison(EQUAL, new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 44L)),
                        p.tableScan(
                                nationTableHandle,
                                ImmutableList.of(p.symbol("nationkey", BIGINT)),
                                ImmutableMap.of(p.symbol("nationkey", BIGINT), columnHandle),
                                TupleDomain.fromFixedValues(ImmutableMap.of(
                                        columnHandle, NullableValue.of(BIGINT, (long) 44))))))
                .matches(constrainedTableScanWithTableLayout(
                        "nation",
                        ImmutableMap.of("nationkey", singleValue(BIGINT, (long) 44)),
                        ImmutableMap.of("nationkey", "nationkey")));
    }

    @Test
    public void consumesDeterministicPredicateIfNewDomainIsWider()
    {
        ColumnHandle columnHandle = new TpchColumnHandle("nationkey", BIGINT);
        tester().assertThat(removeRedundantPredicateAboveTableScan)
                .on(p -> p.filter(
                        new Logical(OR, ImmutableList.of(
                                comparison(EQUAL, new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 44L)),
                                comparison(EQUAL, new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 45L)))),
                        p.tableScan(
                                nationTableHandle,
                                ImmutableList.of(p.symbol("nationkey", BIGINT)),
                                ImmutableMap.of(p.symbol("nationkey", BIGINT), columnHandle),
                                TupleDomain.fromFixedValues(ImmutableMap.of(
                                        columnHandle, NullableValue.of(BIGINT, (long) 44))))))
                .matches(constrainedTableScanWithTableLayout(
                        "nation",
                        ImmutableMap.of("nationkey", singleValue(BIGINT, (long) 44)),
                        ImmutableMap.of("nationkey", "nationkey")));
    }

    @Test
    public void testPartiallyEnforcedConjunctIsKept()
    {
        ColumnHandle column = new TpchColumnHandle("nationkey", BIGINT);
        // The intersection is {44, 45}, but the scan still admits 46.
        tester().assertThat(removeRedundantPredicateAboveTableScan)
                .on(p -> {
                    var key = p.symbol("nationkey", BIGINT);
                    return p.filter(
                            new Logical(OR, ImmutableList.of(
                                    comparison(EQUAL, key.toSymbolReference(), new Constant(BIGINT, 44L)),
                                    comparison(EQUAL, key.toSymbolReference(), new Constant(BIGINT, 45L)),
                                    comparison(EQUAL, key.toSymbolReference(), new Constant(BIGINT, 47L)))),
                            p.tableScan(
                                    nationTableHandle,
                                    ImmutableList.of(key),
                                    ImmutableMap.of(key, column),
                                    TupleDomain.withColumnDomains(ImmutableMap.of(column, Domain.multipleValues(BIGINT, ImmutableList.of(44L, 45L, 46L))))));
                })
                .doesNotFire();
    }

    @Test
    public void testContradictionWithEnforcedConstraint()
    {
        ColumnHandle column = new TpchColumnHandle("nationkey", BIGINT);
        tester().assertThat(removeRedundantPredicateAboveTableScan)
                .on(p -> {
                    var key = p.symbol("nationkey", BIGINT);
                    return p.filter(
                            comparison(EQUAL, key.toSymbolReference(), new Constant(BIGINT, 1L)),
                            p.tableScan(
                                    nationTableHandle,
                                    ImmutableList.of(key),
                                    ImmutableMap.of(key, column),
                                    TupleDomain.withColumnDomains(ImmutableMap.of(column, singleValue(BIGINT, 2L)))));
                })
                .matches(values("nationkey"));
    }

    @Test
    public void doesNotConsumeRemainingPredicateIfNewDomainIsWider()
    {
        ColumnHandle columnHandle = new TpchColumnHandle("nationkey", BIGINT);
        tester().assertThat(removeRedundantPredicateAboveTableScan)
                .on(p -> p.filter(
                        new Logical(
                                AND,
                                ImmutableList.of(
                                        comparison(
                                                EQUAL,
                                                resolve(tester().getMetadata(), getCharVarcharCoercion(tester().getSession()))
                                                        .setName("rand")
                                                        .build(),
                                                new Constant(DOUBLE, 42.0)),
                                        comparison(
                                                EQUAL,
                                                new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 17L))),
                                                new Constant(BIGINT, 44L)),
                                        Logical.or(
                                                comparison(EQUAL, new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 44L)),
                                                comparison(EQUAL, new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 45L))))),
                        p.tableScan(
                                nationTableHandle,
                                ImmutableList.of(p.symbol("nationkey", BIGINT)),
                                ImmutableMap.of(p.symbol("nationkey", BIGINT), columnHandle),
                                TupleDomain.fromFixedValues(ImmutableMap.of(
                                        columnHandle, NullableValue.of(BIGINT, (long) 44))))))
                .matches(
                        filter(
                                Logical.and(
                                        comparison(
                                                EQUAL,
                                                resolve(tester().getMetadata(), getCharVarcharCoercion(tester().getSession()))
                                                        .setName("rand")
                                                        .build(),
                                                new Constant(DOUBLE, 42.0)),
                                        comparison(
                                                EQUAL,
                                                new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 17L))),
                                                new Constant(BIGINT, 44L))),
                                constrainedTableScanWithTableLayout(
                                        "nation",
                                        ImmutableMap.of("nationkey", singleValue(BIGINT, (long) 44)),
                                        ImmutableMap.of("nationkey", "nationkey"))));
    }

    @Test
    public void doesNotFireOnNonDeterministicPredicate()
    {
        ColumnHandle columnHandle = new TpchColumnHandle("nationkey", BIGINT);
        tester().assertThat(removeRedundantPredicateAboveTableScan)
                .on(p -> p.filter(
                        comparison(
                                EQUAL,
                                resolve(tester().getMetadata(), getCharVarcharCoercion(tester().getSession()))
                                        .setName("rand")
                                        .build(),
                                new Constant(DOUBLE, 42.0)),
                        p.tableScan(
                                nationTableHandle,
                                ImmutableList.of(p.symbol("nationkey", BIGINT)),
                                ImmutableMap.of(p.symbol("nationkey", BIGINT), columnHandle),
                                TupleDomain.all())))
                .doesNotFire();
    }

    @Test
    public void doesNotFireIfRuleNotChangePlan()
    {
        tester().assertThat(removeRedundantPredicateAboveTableScan)
                .on(p -> p.filter(
                        new Logical(AND, ImmutableList.of(comparison(EQUAL, new Call(MODULO_INTEGER, ImmutableList.of(new Reference(INTEGER, "nationkey"), new Constant(INTEGER, 17L))), new Constant(INTEGER, 44L)), comparison(EQUAL, new Call(MODULO_INTEGER, ImmutableList.of(new Reference(INTEGER, "nationkey"), new Constant(INTEGER, 15L))), new Constant(INTEGER, 43L)))),
                        p.tableScan(
                                nationTableHandle,
                                ImmutableList.of(p.symbol("nationkey", BIGINT)),
                                ImmutableMap.of(p.symbol("nationkey", BIGINT), new TpchColumnHandle("nationkey", BIGINT)),
                                TupleDomain.all())))
                .doesNotFire();
    }

    @Test
    public void doesNotAddTableLayoutToFilterTableScan()
    {
        tester().assertThat(removeRedundantPredicateAboveTableScan)
                .on(p -> p.filter(
                        comparison(EQUAL, new Reference(VARCHAR, "orderstatus"), new Constant(VARCHAR, Slices.utf8Slice("F"))),
                        p.tableScan(
                                ordersTableHandle,
                                ImmutableList.of(p.symbol("orderstatus", createVarcharType(1))),
                                ImmutableMap.of(p.symbol("orderstatus", createVarcharType(1)), new TpchColumnHandle("orderstatus", createVarcharType(1))))))
                .doesNotFire();
    }

    @Test
    public void doesNotFireOnNoTableScanPredicate()
    {
        ColumnHandle columnHandle = new TpchColumnHandle("nationkey", BIGINT);
        tester().assertThat(removeRedundantPredicateAboveTableScan)
                .on(p -> p.filter(
                        new Logical(AND, ImmutableList.of(new Logical(OR, ImmutableList.of(comparison(GREATER_THAN, new Reference(INTEGER, "nationkey"), new Constant(INTEGER, 3L)), comparison(GREATER_THAN, new Reference(INTEGER, "nationkey"), new Constant(INTEGER, 0L)))), new Logical(OR, ImmutableList.of(comparison(GREATER_THAN, new Reference(INTEGER, "nationkey"), new Constant(INTEGER, 3L)), comparison(LESS_THAN, new Reference(INTEGER, "nationkey"), new Constant(INTEGER, 1L)))))),
                        p.tableScan(
                                nationTableHandle,
                                ImmutableList.of(p.symbol("nationkey", BIGINT)),
                                ImmutableMap.of(p.symbol("nationkey", BIGINT), columnHandle),
                                TupleDomain.all())))
                .doesNotFire();
    }

    @Test
    public void skipNotFullyExtractedConjunct()
    {
        ColumnHandle textColumnHandle = new TpchColumnHandle("name", VARCHAR);
        ColumnHandle nationKeyColumnHandle = new TpchColumnHandle("nationkey", BIGINT);
        tester().assertThat(removeRedundantPredicateAboveTableScan)
                .on(p -> p.filter(
                        new Logical(AND, ImmutableList.of(
                                ifExpression(comparison(EQUAL, new Reference(VARCHAR, "name"), new Constant(VARCHAR, Slices.utf8Slice("x"))), TRUE, FALSE),
                                comparison(EQUAL, new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 44L)))),
                        p.tableScan(
                                nationTableHandle,
                                ImmutableList.of(
                                        p.symbol("name", VARCHAR),
                                        p.symbol("nationkey", BIGINT)),
                                ImmutableMap.of(
                                        p.symbol("name", VARCHAR), textColumnHandle,
                                        p.symbol("nationkey", BIGINT), nationKeyColumnHandle),
                                TupleDomain.fromFixedValues(ImmutableMap.of(
                                        textColumnHandle, NullableValue.of(VARCHAR, Slices.utf8Slice("value")),
                                        nationKeyColumnHandle, NullableValue.of(BIGINT, (long) 44))))))
                .matches(
                        filter(
                                comparison(IDENTICAL, comparison(EQUAL, new Reference(VARCHAR, "name"), new Constant(VARCHAR, Slices.utf8Slice("x"))), TRUE),
                                constrainedTableScanWithTableLayout(
                                        "nation",
                                        ImmutableMap.of(
                                                "nationkey", Domain.singleValue(BIGINT, 44L),
                                                "name", Domain.singleValue(VARCHAR, Slices.utf8Slice("value"))),
                                        ImmutableMap.of(
                                                "nationkey", "nationkey",
                                                "name", "name"))));
    }

    @Test
    public void retainsPartiallyExtractedConjunct()
    {
        TableHandle lineitemTableHandle = new TableHandle(tester().getCurrentCatalogHandle(), new TpchTableHandle("sf1", "lineitem", 1.0), new TpchTransactionHandle());
        ColumnHandle partKeyColumnHandle = new TpchColumnHandle("partkey", BIGINT);
        Reference orderKeyReference = new Reference(BIGINT, "orderkey");
        Reference supplierKeyReference = new Reference(BIGINT, "suppkey");
        Expression mixedNotIn = not(
                tester().getMetadata(),
                getCharVarcharCoercion(tester().getSession()),
                new In(orderKeyReference, ImmutableList.of(new Constant(BIGINT, 1L), supplierKeyReference)));
        Expression common = comparison(LESS_THAN, orderKeyReference, supplierKeyReference);
        Expression disjunction = Logical.or(
                Logical.and(comparison(EQUAL, orderKeyReference, new Constant(BIGINT, 2L)), common),
                Logical.and(comparison(EQUAL, orderKeyReference, new Constant(BIGINT, 4L)), common));

        IrExpressionEvaluator evaluator = new IrExpressionEvaluator(tester().getPlannerContext());
        for (Expression conjunct : ImmutableList.of(mixedNotIn, disjunction)) {
            tester().assertThat(removeRedundantPredicateAboveTableScan)
                    .on(p -> {
                        Symbol partKey = p.symbol("partkey", BIGINT);
                        Symbol orderKey = p.symbol("orderkey", BIGINT);
                        Symbol supplierKey = p.symbol("suppkey", BIGINT);
                        return p.filter(
                                Logical.and(comparison(EQUAL, partKey.toSymbolReference(), new Constant(BIGINT, 42L)), conjunct),
                                p.tableScan(
                                        lineitemTableHandle,
                                        ImmutableList.of(partKey, orderKey, supplierKey),
                                        ImmutableMap.of(
                                                partKey, partKeyColumnHandle,
                                                orderKey, new TpchColumnHandle("orderkey", BIGINT),
                                                supplierKey, new TpchColumnHandle("suppkey", BIGINT)),
                                        TupleDomain.withColumnDomains(ImmutableMap.of(partKeyColumnHandle, singleValue(BIGINT, 42L)))));
                    })
                    .matches(node(FilterNode.class, constrainedTableScanWithTableLayout(
                            "lineitem",
                            ImmutableMap.of("partkey", singleValue(BIGINT, 42L)),
                            ImmutableMap.of("partkey", "partkey", "orderkey", "orderkey", "suppkey", "suppkey")))
                            .with(FilterNode.class, filter -> {
                                // The remainder alone accepts orderkey = 1 in both cases.
                                assertThat(evaluator.evaluate(filter.getPredicate(), tester().getSession(), ImmutableMap.of("orderkey", 1L, "suppkey", 3L)))
                                        .as("conjunct %s", conjunct)
                                        .isEqualTo(false);
                                // The domain alone accepts orderkey = suppkey = 2.
                                assertThat(evaluator.evaluate(filter.getPredicate(), tester().getSession(), ImmutableMap.of("orderkey", 2L, "suppkey", 2L)))
                                        .as("conjunct %s", conjunct)
                                        .isEqualTo(false);
                                assertThat(evaluator.evaluate(filter.getPredicate(), tester().getSession(), ImmutableMap.of("orderkey", 2L, "suppkey", 3L)))
                                        .as("conjunct %s", conjunct)
                                        .isEqualTo(true);
                                assertThat(evaluator.evaluate(filter.getPredicate(), tester().getSession(), ImmutableMap.of("orderkey", 4L, "suppkey", 5L)))
                                        .as("conjunct %s", conjunct)
                                        .isEqualTo(true);
                                return true;
                            }));
        }
    }
}
