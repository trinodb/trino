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
import io.trino.Session;
import io.trino.connector.CatalogHandle;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.scalar.InHalfOpenRangesFunction;
import io.trino.plugin.base.expression.ConnectorExpressions;
import io.trino.plugin.tpch.TpchColumnHandle;
import io.trino.plugin.tpch.TpchTableHandle;
import io.trino.plugin.tpch.TpchTransactionHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTablePartitioning;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.FunctionName;
import io.trino.spi.expression.Variable;
import io.trino.spi.function.OperatorType;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.ir.optimizer.IrExpressionEvaluator;
import io.trino.sql.planner.DomainTranslator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.PushPredicateIntoTableScan.PushPredicateIntoTableScanWithoutProject;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.testing.TestingTransactionHandle;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.constrainedTableScanWithTableLayout;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static java.util.concurrent.TimeUnit.DAYS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPushPredicateIntoTableScan
        extends BaseRuleTest
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction MODULO_BIGINT = FUNCTIONS.resolveOperator(OperatorType.MODULO, ImmutableList.of(BIGINT, BIGINT));
    private static final ArrayType BIGINT_ARRAY = new ArrayType(BIGINT);
    private static final FunctionType BIGINT_TO_BOOLEAN = new FunctionType(ImmutableList.of(BIGINT), BOOLEAN);
    private static final ResolvedFunction ANY_MATCH_BIGINT = FUNCTIONS.resolveFunction("any_match", fromTypes(BIGINT_ARRAY, BIGINT_TO_BOOLEAN));

    private static final String MOCK_CATALOG = "mock_catalog";
    private static final ConnectorTableHandle CONNECTOR_PARTITIONED_TABLE_HANDLE =
            new MockConnectorTableHandle(new SchemaTableName("schema", "partitioned"));
    private static final ConnectorTableHandle CONNECTOR_PARTITIONED_TABLE_HANDLE_TO_UNPARTITIONED =
            new MockConnectorTableHandle(new SchemaTableName("schema", "partitioned_to_unpartitioned"));
    private static final ConnectorTableHandle CONNECTOR_UNPARTITIONED_TABLE_HANDLE =
            new MockConnectorTableHandle(new SchemaTableName("schema", "unpartitioned"));
    private static final ConnectorTableHandle CONNECTOR_LAMBDA_TABLE_HANDLE =
            new MockConnectorTableHandle(new SchemaTableName("schema", "lambda"));
    private static final ConnectorTableHandle ENFORCED = new MockConnectorTableHandle(new SchemaTableName("schema", "enforced"));
    private static final ConnectorTableHandle UNENFORCED = new MockConnectorTableHandle(new SchemaTableName("schema", "unenforced"));
    private static final ConnectorTableHandle PARTIAL_EXPRESSION = new MockConnectorTableHandle(new SchemaTableName("schema", "partial_expression"));
    private static final ConnectorTableHandle NARROWED = new MockConnectorTableHandle(new SchemaTableName("schema", "narrowed"));
    private static final ConnectorTableHandle FILTERED = new MockConnectorTableHandle(new SchemaTableName("schema", "filtered"));
    private static final ConnectorTableHandle NAN_TABLE = new MockConnectorTableHandle(new SchemaTableName("schema", "nan_values"));
    private static final ConnectorTableHandle EXACT_NAN_TABLE = new MockConnectorTableHandle(new SchemaTableName("schema", "exact_nan_values"));
    private static final ConnectorTableHandle FILTERED_NAN_TABLE = new MockConnectorTableHandle(new SchemaTableName("schema", "filtered_nan_values"));
    private static final ColumnHandle NAN_COLUMN = new MockConnectorColumnHandle("x", DOUBLE);
    private static final ConnectorPartitioningHandle PARTITIONING_HANDLE = new ConnectorPartitioningHandle() {};
    private static final ColumnHandle MOCK_COLUMN_HANDLE = new MockConnectorColumnHandle("col", VARCHAR);

    private PushPredicateIntoTableScanWithoutProject pushPredicateIntoTableScan;
    private CatalogHandle mockCatalogHandle;
    private TableHandle nationTableHandle;
    private TableHandle ordersTableHandle;
    private final TestingFunctionResolution functionResolution = new TestingFunctionResolution();

    @BeforeAll
    public void setUpBeforeClass()
    {
        pushPredicateIntoTableScan = new PushPredicateIntoTableScanWithoutProject(tester().getPlannerContext(), false);

        CatalogHandle catalogHandle = tester().getCurrentCatalogHandle();
        tester().getPlanTester().createCatalog(MOCK_CATALOG, createMockFactory(), ImmutableMap.of());
        mockCatalogHandle = tester().getPlanTester().getCatalogHandle(MOCK_CATALOG);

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
    public void testConservativeDomainAndPartialExpressionPushdown()
    {
        Session session = Session.builder(tester().getSession()).setCatalog(MOCK_CATALOG).build();
        Expression excluded = excludedDates(session);
        for (ConnectorTableHandle table : List.of(ENFORCED, UNENFORCED)) {
            tester().assertThat(pushPredicateIntoTableScan)
                    .withSession(session)
                    .on(p -> {
                        Symbol col = p.symbol("col", VARCHAR);
                        return p.filter(excluded, p.tableScan(mockTableHandle(table), ImmutableList.of(col), ImmutableMap.of(col, MOCK_COLUMN_HANDLE)));
                    })
                    .matches(node(FilterNode.class, tableScan("filtered"))
                            .with(FilterNode.class, filter -> table.equals(ENFORCED) ? filter.getPredicate().equals(excluded) : hasGuardedPredicate(filter, excluded)));
        }

        // The connector consumes lower(region) and returns the second expression unchanged.
        Expression region = comparison(
                EQUAL,
                new Call(FUNCTIONS.resolveFunction("lower", fromTypes(VARCHAR)), ImmutableList.of(new Reference(VARCHAR, "region"))),
                new Constant(VARCHAR, utf8Slice("us")));
        tester().assertThat(pushPredicateIntoTableScan)
                .withSession(session)
                .on(p -> {
                    Symbol col = p.symbol("col", VARCHAR);
                    Symbol regionSymbol = p.symbol("region", VARCHAR);
                    return p.filter(
                            Logical.and(region, excluded),
                            p.tableScan(mockTableHandle(PARTIAL_EXPRESSION),
                                    ImmutableList.of(col, regionSymbol),
                                    ImmutableMap.of(col, MOCK_COLUMN_HANDLE, regionSymbol, new MockConnectorColumnHandle("region", VARCHAR))));
                })
                .matches(node(FilterNode.class, tableScan("filtered"))
                        .with(FilterNode.class, filter -> hasGuardedPredicate(filter, excluded)));
    }

    @Test
    public void testPreviouslyEnforcedAndConnectorNarrowedDomains()
    {
        Session session = Session.builder(tester().getSession()).setCatalog(MOCK_CATALOG).build();
        Expression excluded = excludedDates(session);
        Domain previous = Domain.create(ValueSet.ofRanges(Range.lessThan(VARCHAR, utf8Slice("2030-01-01"))), false);
        IrExpressionEvaluator evaluator = new IrExpressionEvaluator(tester().getPlannerContext());

        for (ConnectorTableHandle table : List.of(UNENFORCED, NARROWED)) {
            tester().assertThat(pushPredicateIntoTableScan)
                    .withSession(session)
                    .on(p -> {
                        Symbol col = p.symbol("col", VARCHAR);
                        return p.filter(
                                excluded,
                                p.tableScan(mockTableHandle(table),
                                        ImmutableList.of(col),
                                        ImmutableMap.of(col, MOCK_COLUMN_HANDLE),
                                        TupleDomain.withColumnDomains(ImmutableMap.of(MOCK_COLUMN_HANDLE, previous))));
                    })
                    .matches(node(FilterNode.class, tableScan("filtered"))
                            .with(FilterNode.class, filter -> {
                                assertThat(evaluator.evaluate(filter.getPredicate(), session, ImmutableMap.of("col", utf8Slice("2025-01-02")))).isEqualTo(true);
                                assertThat(evaluator.evaluate(filter.getPredicate(), session, ImmutableMap.of("col", utf8Slice("2031-01-01")))).isEqualTo(false);
                                assertThat(evaluator.evaluate(filter.getPredicate(), session, ImmutableMap.of("col", utf8Slice("2024-12-31")))).isEqualTo(table.equals(UNENFORCED));
                                return true;
                            }));
        }
    }

    @Test
    public void testExactDomainAndNonDeterministicPredicate()
    {
        Session session = Session.builder(tester().getSession()).setCatalog(MOCK_CATALOG).build();
        ColumnHandle timestamp = new MockConnectorColumnHandle("ts", TIMESTAMP_MILLIS);
        Expression truncated = new Call(
                FUNCTIONS.resolveFunction("date_trunc", fromTypes(VARCHAR, TIMESTAMP_MILLIS)),
                ImmutableList.of(new Constant(VARCHAR, utf8Slice("day")), new Reference(TIMESTAMP_MILLIS, "ts")));
        Expression dates = new In(truncated, IntStream.range(0, 12)
                .mapToObj(index -> (Expression) new Constant(TIMESTAMP_MILLIS, DAYS.toMicros(2L * index)))
                .collect(toImmutableList()));
        Expression random = comparison(ComparisonOperator.LESS_THAN, FUNCTIONS.functionCallBuilder("random").build(), new Constant(DOUBLE, 0.5));
        for (ConnectorTableHandle table : List.of(ENFORCED, UNENFORCED)) {
            tester().assertThat(pushPredicateIntoTableScan)
                    .withSession(session)
                    .on(p -> {
                        Symbol ts = p.symbol("ts", TIMESTAMP_MILLIS);
                        return p.filter(Logical.and(dates, random), p.tableScan(mockTableHandle(table), ImmutableList.of(ts), ImmutableMap.of(ts, timestamp)));
                    })
                    .matches(node(FilterNode.class, tableScan("filtered"))
                            .with(FilterNode.class, filter -> table.equals(ENFORCED) ? filter.getPredicate().equals(random) : hasGuardedPredicate(filter, random)));
        }
    }

    private static boolean hasGuardedPredicate(FilterNode filter, Expression predicate)
    {
        List<Expression> conjuncts = extractConjuncts(filter.getPredicate());
        return conjuncts.size() == 2 &&
                conjuncts.getFirst() instanceof Call guard &&
                guard.function().name().functionName().equals(InHalfOpenRangesFunction.NAME) &&
                conjuncts.getLast().equals(predicate);
    }

    private Expression excludedDates(Session session)
    {
        LocalDate start = LocalDate.of(2025, 1, 1);
        return not(tester().getMetadata(), getCharVarcharCoercion(session), new In(
                new Cast(new Reference(VARCHAR, "col"), DATE),
                IntStream.range(0, 400)
                        .mapToObj(index -> (Expression) new Constant(DATE, start.plusDays(2L * index).toEpochDay()))
                        .collect(toImmutableList())));
    }

    @Test
    public void testConnectorEnforcesNaNConstraint()
    {
        tester().assertThat(pushPredicateIntoTableScan)
                .withSession(Session.builder(tester().getSession()).setCatalog(MOCK_CATALOG).build())
                .on(p -> {
                    Symbol x = p.symbol("x", DOUBLE);
                    return p.filter(
                            comparison(ComparisonOperator.NOT_EQUAL, x.toSymbolReference(), new Constant(DOUBLE, 1.0)),
                            p.tableScan(mockTableHandle(EXACT_NAN_TABLE), ImmutableList.of(x), ImmutableMap.of(x, NAN_COLUMN)));
                })
                .matches(tableScan("filtered_nan_values"));
    }

    @Test
    public void testNaNConstraintRemainsAfterConnectorPushdown()
    {
        Session session = Session.builder(tester().getSession()).setCatalog(MOCK_CATALOG).build();
        tester().assertThat(pushPredicateIntoTableScan)
                .withSession(session)
                .on(p -> {
                    Symbol x = p.symbol("x", DOUBLE);
                    return p.filter(
                            comparison(ComparisonOperator.NOT_EQUAL, x.toSymbolReference(), new Constant(DOUBLE, 1.0)),
                            p.tableScan(mockTableHandle(NAN_TABLE), ImmutableList.of(x), ImmutableMap.of(x, NAN_COLUMN)));
                })
                .matches(node(FilterNode.class, tableScan("filtered_nan_values"))
                        .with(FilterNode.class, filter -> {
                            DomainTranslator.ExtractionResult result = DomainTranslator.getExtractionResult(tester().getPlannerContext(), session, filter.getPredicate());
                            Domain residual = result.tupleDomain().getDomains().orElseThrow().get(new Symbol(DOUBLE, "x"));
                            return result.remainingExpression().equals(TRUE) && residual.includesNullableValue(Double.NaN)
                                    && residual.includesNullableValue(2.0) && !residual.includesNullableValue(1.0) && !residual.includesNullableValue(null);
                        }));
    }

    @Test
    public void testDoesNotFireIfNoTableScan()
    {
        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.values(p.symbol("a", BIGINT)))
                .doesNotFire();
    }

    @Test
    public void testEliminateTableScanWhenNoLayoutExist()
    {
        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        comparison(EQUAL, new Reference(createVarcharType(1), "orderstatus"), new Constant(createVarcharType(1), utf8Slice("G"))),
                        p.tableScan(
                                ordersTableHandle,
                                ImmutableList.of(p.symbol("orderstatus", createVarcharType(1))),
                                ImmutableMap.of(p.symbol("orderstatus", createVarcharType(1)), new TpchColumnHandle("orderstatus", createVarcharType(1))))))
                .matches(values("A"));
    }

    @Test
    public void testReplaceWithExistsWhenNoLayoutExist()
    {
        ColumnHandle columnHandle = new TpchColumnHandle("nationkey", BIGINT);
        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        comparison(EQUAL, new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 44L)),
                        p.tableScan(
                                nationTableHandle,
                                ImmutableList.of(p.symbol("nationkey", BIGINT)),
                                ImmutableMap.of(p.symbol("nationkey", BIGINT), columnHandle),
                                TupleDomain.fromFixedValues(ImmutableMap.of(
                                        columnHandle, NullableValue.of(BIGINT, (long) 45))))))
                .matches(values("A"));
    }

    @Test
    public void testConsumesDeterministicPredicateIfNewDomainIsSame()
    {
        ColumnHandle columnHandle = new TpchColumnHandle("nationkey", BIGINT);
        tester().assertThat(pushPredicateIntoTableScan)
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
    public void testConsumesDeterministicPredicateIfNewDomainIsWider()
    {
        ColumnHandle columnHandle = new TpchColumnHandle("nationkey", BIGINT);
        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        new Logical(OR, ImmutableList.of(comparison(EQUAL, new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 44L)), comparison(EQUAL, new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 45L)))),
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
    public void testConsumesDeterministicPredicateIfNewDomainIsNarrower()
    {
        Type orderStatusType = createVarcharType(1);
        ColumnHandle columnHandle = new TpchColumnHandle("orderstatus", orderStatusType);
        Map<String, Domain> filterConstraint = ImmutableMap.of("orderstatus", singleValue(orderStatusType, utf8Slice("O")));
        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        new Logical(OR, ImmutableList.of(comparison(EQUAL, new Reference(createVarcharType(1), "orderstatus"), new Constant(createVarcharType(1), utf8Slice("O"))), comparison(EQUAL, new Reference(createVarcharType(1), "orderstatus"), new Constant(createVarcharType(1), utf8Slice("F"))))),
                        p.tableScan(
                                ordersTableHandle,
                                ImmutableList.of(p.symbol("orderstatus", orderStatusType)),
                                ImmutableMap.of(p.symbol("orderstatus", orderStatusType), new TpchColumnHandle("orderstatus", orderStatusType)),
                                TupleDomain.withColumnDomains(ImmutableMap.of(
                                        columnHandle, Domain.multipleValues(orderStatusType, ImmutableList.of(Slices.utf8Slice("O"), Slices.utf8Slice("P"))))))))
                .matches(
                        constrainedTableScanWithTableLayout("orders", filterConstraint, ImmutableMap.of("orderstatus", "orderstatus")));
    }

    @Test
    public void testDoesNotConsumeRemainingPredicateIfNewDomainIsWider()
    {
        ColumnHandle columnHandle = new TpchColumnHandle("nationkey", BIGINT);
        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        new Logical(
                                AND,
                                ImmutableList.of(
                                        comparison(
                                                EQUAL,
                                                functionResolution
                                                        .functionCallBuilder("rand")
                                                        .build(),
                                                new Constant(DOUBLE, 42.0)),
                                        // non-translatable to connector expression
                                        new Case(
                                                ImmutableList.of(new WhenClause(
                                                        TRUE,
                                                        comparison(
                                                                EQUAL,
                                                                new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 17L))),
                                                                new Constant(BIGINT, 44L)))),
                                                FALSE),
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
                                                functionResolution
                                                        .functionCallBuilder("rand")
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
    public void testDoesNotFireOnNonDeterministicPredicate()
    {
        ColumnHandle columnHandle = new TpchColumnHandle("nationkey", BIGINT);
        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        comparison(
                                EQUAL,
                                functionResolution
                                        .functionCallBuilder("rand")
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
    public void testDoesNotFireIfRuleNotChangePlan()
    {
        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        new Logical(AND, ImmutableList.of(comparison(EQUAL, new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 17L))), new Constant(BIGINT, 44L)), comparison(EQUAL, new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 15L))), new Constant(BIGINT, 43L)))),
                        p.tableScan(
                                nationTableHandle,
                                ImmutableList.of(p.symbol("nationkey", BIGINT)),
                                ImmutableMap.of(p.symbol("nationkey", BIGINT), new TpchColumnHandle("nationkey", BIGINT)),
                                TupleDomain.all())))
                .doesNotFire();
    }

    @Test
    public void testRuleAddedTableLayoutToFilterTableScan()
    {
        Map<String, Domain> filterConstraint = ImmutableMap.of("orderstatus", singleValue(createVarcharType(1), utf8Slice("F")));
        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        comparison(EQUAL, new Reference(createVarcharType(1), "orderstatus"), new Constant(createVarcharType(1), utf8Slice("F"))),
                        p.tableScan(
                                ordersTableHandle,
                                ImmutableList.of(p.symbol("orderstatus", createVarcharType(1))),
                                ImmutableMap.of(p.symbol("orderstatus", createVarcharType(1)), new TpchColumnHandle("orderstatus", createVarcharType(1))))))
                .matches(
                        constrainedTableScanWithTableLayout("orders", filterConstraint, ImmutableMap.of("orderstatus", "orderstatus")));
    }

    @Test
    public void testNonDeterministicPredicate()
    {
        Type orderStatusType = createVarcharType(1);
        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        Logical.and(
                                comparison(EQUAL, new Reference(createVarcharType(1), "orderstatus"), new Constant(createVarcharType(1), utf8Slice("O"))),
                                comparison(
                                        EQUAL,
                                        functionResolution
                                                .functionCallBuilder("rand")
                                                .build(),
                                        new Constant(DOUBLE, 0.0))),
                        p.tableScan(
                                ordersTableHandle,
                                ImmutableList.of(p.symbol("orderstatus", orderStatusType)),
                                ImmutableMap.of(p.symbol("orderstatus", orderStatusType), new TpchColumnHandle("orderstatus", orderStatusType)))))
                .matches(
                        filter(
                                comparison(
                                        EQUAL,
                                        functionResolution
                                                .functionCallBuilder("rand")
                                                .build(),
                                        new Constant(DOUBLE, 0.0)),
                                constrainedTableScanWithTableLayout(
                                        "orders",
                                        ImmutableMap.of("orderstatus", singleValue(orderStatusType, utf8Slice("O"))),
                                        ImmutableMap.of("orderstatus", "orderstatus"))));
    }

    @Test
    public void testPushPredicateWithRemainingLambda()
    {
        Session session = Session.builder(tester().getSession())
                .setCatalog(MOCK_CATALOG)
                .build();
        ColumnHandle arrayColumn = new MockConnectorColumnHandle("array_col", BIGINT_ARRAY);
        ColumnHandle captureColumn = new MockConnectorColumnHandle("capture_col", BIGINT);

        tester().assertThat(pushPredicateIntoTableScan)
                .withSession(session)
                .on(p -> {
                    Symbol array = p.symbol("array_col", BIGINT_ARRAY);
                    Symbol capture = p.symbol("capture_col", BIGINT);
                    return p.filter(
                            anyMatch(ComparisonOperator.GREATER_THAN_OR_EQUAL),
                            p.tableScan(
                                    mockTableHandle(CONNECTOR_LAMBDA_TABLE_HANDLE),
                                    ImmutableList.of(array, capture),
                                    ImmutableMap.of(array, arrayColumn, capture, captureColumn)));
                })
                .matches(node(FilterNode.class, tableScan("lambda"))
                        .with(FilterNode.class, filter -> filter.getPredicate().equals(desugaredAnyMatch(ComparisonOperator.GREATER_THAN))));
    }

    @Test
    public void testPartitioningChanged()
    {
        Session session = Session.builder(tester().getSession())
                .setCatalog(MOCK_CATALOG)
                .build();
        assertThatThrownBy(() -> tester().assertThat(pushPredicateIntoTableScan)
                .withSession(session)
                .on(p -> p.filter(
                        comparison(EQUAL, new Reference(VARCHAR, "col"), new Constant(VARCHAR, utf8Slice("G"))),
                        p.tableScan(
                                mockTableHandle(CONNECTOR_PARTITIONED_TABLE_HANDLE_TO_UNPARTITIONED),
                                ImmutableList.of(p.symbol("col", VARCHAR)),
                                ImmutableMap.of(p.symbol("col", VARCHAR), MOCK_COLUMN_HANDLE),
                                Optional.of(true))))
                .matches(anyTree()))
                .hasMessage("Partitioning must not change after predicate is pushed down");

        tester().assertThat(pushPredicateIntoTableScan)
                .withSession(session)
                .on(p -> p.filter(
                        comparison(EQUAL, new Reference(VARCHAR, "col"), new Constant(VARCHAR, utf8Slice("G"))),
                        p.tableScan(
                                mockTableHandle(CONNECTOR_PARTITIONED_TABLE_HANDLE),
                                ImmutableList.of(p.symbol("col", VARCHAR)),
                                ImmutableMap.of(p.symbol("col", VARCHAR), MOCK_COLUMN_HANDLE),
                                Optional.of(true))))
                .matches(tableScan("partitioned"));
    }

    @Test
    public void testEliminateTableScanWhenPredicateIsNull()
    {
        ColumnHandle nationKeyColumn = new TpchColumnHandle("nationkey", BIGINT);

        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        new Constant(BOOLEAN, null),
                        p.tableScan(
                                ordersTableHandle,
                                ImmutableList.of(p.symbol("nationkey", BIGINT)),
                                ImmutableMap.of(p.symbol("nationkey", BIGINT), nationKeyColumn))))
                .matches(values(ImmutableList.of("A"), ImmutableList.of()));

        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        comparison(EQUAL, new Reference(BIGINT, "nationkey"), new Constant(BIGINT, null)),
                        p.tableScan(
                                ordersTableHandle,
                                ImmutableList.of(p.symbol("nationkey", BIGINT)),
                                ImmutableMap.of(p.symbol("nationkey", BIGINT), nationKeyColumn))))
                .matches(values(ImmutableList.of("A"), ImmutableList.of()));

        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        new Logical(AND, ImmutableList.of(comparison(EQUAL, new Reference(BIGINT, "nationkey"), new Constant(BIGINT, 44L)), new Constant(BOOLEAN, null))),
                        p.tableScan(
                                ordersTableHandle,
                                ImmutableList.of(p.symbol("nationkey", BIGINT)),
                                ImmutableMap.of(p.symbol("nationkey", BIGINT), nationKeyColumn))))
                .matches(values(ImmutableList.of("A"), ImmutableList.of()));
    }

    private static Expression anyMatch(ComparisonOperator operator)
    {
        Symbol lambdaCapture = new Symbol(BIGINT, "capture");
        Symbol lambdaArgument = new Symbol(BIGINT, "x");
        return new Call(
                ANY_MATCH_BIGINT,
                ImmutableList.of(
                        new Reference(BIGINT_ARRAY, "array_col"),
                        new Bind(
                                ImmutableList.of(new Reference(BIGINT, "capture_col")),
                                new io.trino.sql.ir.Lambda(
                                        ImmutableList.of(lambdaCapture, lambdaArgument),
                                        comparison(operator, lambdaArgument.toSymbolReference(), lambdaCapture.toSymbolReference())))));
    }

    private static Expression desugaredAnyMatch(ComparisonOperator operator)
    {
        Symbol lambdaCapture = new Symbol(BIGINT, "capture_col_0");
        Symbol lambdaArgument = new Symbol(BIGINT, "x");
        return new Call(
                ANY_MATCH_BIGINT,
                ImmutableList.of(
                        new Reference(BIGINT_ARRAY, "array_col"),
                        new Bind(
                                ImmutableList.of(new Reference(BIGINT, "capture_col")),
                                new io.trino.sql.ir.Lambda(
                                        ImmutableList.of(lambdaCapture, lambdaArgument),
                                        comparison(operator, lambdaArgument.toSymbolReference(), lambdaCapture.toSymbolReference())))));
    }

    private static ConnectorExpression connectorAnyMatch(FunctionName comparison)
    {
        // Comparisons are canonicalized so that greater-than forms become less-than forms with flipped operands.
        ImmutableList<ConnectorExpression> arguments =
                comparison.equals(LESS_THAN_OPERATOR_FUNCTION_NAME) || comparison.equals(LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME)
                        ? ImmutableList.of(new Variable("capture_col", BIGINT), new Variable("x", BIGINT))
                        : ImmutableList.of(new Variable("x", BIGINT), new Variable("capture_col", BIGINT));
        ConnectorExpression lambdaBody = new io.trino.spi.expression.Call(
                BOOLEAN,
                comparison,
                arguments);
        return new io.trino.spi.expression.Call(
                BOOLEAN,
                new FunctionName("any_match"),
                ImmutableList.of(
                        new Variable("array_col", BIGINT_ARRAY),
                        new io.trino.spi.expression.Lambda(BIGINT_TO_BOOLEAN, ImmutableList.of(new Variable("x", BIGINT)), lambdaBody)));
    }

    public static MockConnectorFactory createMockFactory()
    {
        MockConnectorFactory.Builder builder = MockConnectorFactory.builder();
        builder
                .withApplyFilter((_, tableHandle, constraint) -> {
                    if (tableHandle.equals(ENFORCED) || tableHandle.equals(UNENFORCED)) {
                        Domain domain = getOnlyElement(constraint.getSummary().getDomains().orElseThrow().values());
                        if (domain.getType().equals(TIMESTAMP_MILLIS)) {
                            assertThat(domain.getValues().getRanges().getRangeCount()).isEqualTo(12);
                            assertThat(constraint.getExpression()).isEqualTo(io.trino.spi.expression.Constant.TRUE);
                        }
                        else {
                            assertThat(domain.includesNullableValue(utf8Slice("2025-01-01"))).isFalse();
                            assertThat(domain.includesNullableValue(utf8Slice(" 2025-01-01 "))).isTrue();
                        }
                        return Optional.of(new ConstraintApplicationResult<>(
                                FILTERED, tableHandle.equals(ENFORCED) ? TupleDomain.all() : constraint.getSummary(), constraint.getExpression(), false));
                    }
                    if (tableHandle.equals(PARTIAL_EXPRESSION)) {
                        List<ConnectorExpression> conjuncts = ConnectorExpressions.extractConjuncts(constraint.getExpression());
                        assertThat(conjuncts).hasSize(2);
                        return Optional.of(new ConstraintApplicationResult<>(FILTERED, constraint.getSummary(), conjuncts.getLast(), false));
                    }
                    if (tableHandle.equals(NARROWED)) {
                        TupleDomain<ColumnHandle> narrowed = TupleDomain.withColumnDomains(ImmutableMap.of(
                                MOCK_COLUMN_HANDLE, singleValue(VARCHAR, utf8Slice("2025-01-02"))));
                        return Optional.of(new ConstraintApplicationResult<>(FILTERED, narrowed, constraint.getExpression(), false));
                    }
                    if (tableHandle.equals(NAN_TABLE) || tableHandle.equals(EXACT_NAN_TABLE)) {
                        assertThat(constraint.getSummary()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                                NAN_COLUMN, Domain.create(ValueSet.of(DOUBLE, 1.0).complement(), false))));
                        return Optional.of(new ConstraintApplicationResult<>(FILTERED_NAN_TABLE, tableHandle.equals(EXACT_NAN_TABLE) ? TupleDomain.all() : constraint.getSummary(), io.trino.spi.expression.Constant.TRUE, false));
                    }
                    if (tableHandle.equals(CONNECTOR_LAMBDA_TABLE_HANDLE)) {
                        assertThat(constraint.getExpression()).isEqualTo(connectorAnyMatch(LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME));
                        return Optional.of(new ConstraintApplicationResult<>(
                                CONNECTOR_LAMBDA_TABLE_HANDLE,
                                TupleDomain.all(),
                                connectorAnyMatch(GREATER_THAN_OPERATOR_FUNCTION_NAME),
                                false));
                    }
                    if (tableHandle.equals(CONNECTOR_PARTITIONED_TABLE_HANDLE_TO_UNPARTITIONED)) {
                        return Optional.of(new ConstraintApplicationResult<>(CONNECTOR_UNPARTITIONED_TABLE_HANDLE, TupleDomain.all(), constraint.getExpression(), false));
                    }
                    if (tableHandle.equals(CONNECTOR_PARTITIONED_TABLE_HANDLE)) {
                        return Optional.of(new ConstraintApplicationResult<>(CONNECTOR_PARTITIONED_TABLE_HANDLE, TupleDomain.all(), constraint.getExpression(), false));
                    }
                    return Optional.empty();
                })
                .withGetTableProperties((_, tableHandle) -> {
                    if (tableHandle.equals(CONNECTOR_PARTITIONED_TABLE_HANDLE) || tableHandle.equals(CONNECTOR_PARTITIONED_TABLE_HANDLE_TO_UNPARTITIONED)) {
                        return new ConnectorTableProperties(
                                TupleDomain.all(),
                                Optional.of(new ConnectorTablePartitioning(PARTITIONING_HANDLE, ImmutableList.of(MOCK_COLUMN_HANDLE))),
                                Optional.empty(),
                                ImmutableList.of());
                    }
                    return new ConnectorTableProperties();
                });
        return builder.build();
    }

    private TableHandle mockTableHandle(ConnectorTableHandle connectorTableHandle)
    {
        return new TableHandle(
                mockCatalogHandle,
                connectorTableHandle,
                TestingTransactionHandle.create());
    }
}
