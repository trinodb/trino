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
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.SensitiveExpression;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.DomainTranslator;
import io.trino.sql.planner.EngineExpressions;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.PushPredicateIntoTableScan.PushPredicateIntoTableScanWithoutProject;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.testing.TestingTransactionHandle;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.base.expression.ConnectorExpressions.and;
import static io.trino.plugin.base.expression.ConnectorExpressions.extractConjuncts;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.constrainedTableScanWithTableLayout;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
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
    private static final ConnectorTableHandle NAN_TABLE = new MockConnectorTableHandle(new SchemaTableName("schema", "nan_values"));
    private static final ConnectorTableHandle EXACT_NAN_TABLE = new MockConnectorTableHandle(new SchemaTableName("schema", "exact_nan_values"));
    private static final ConnectorTableHandle FILTERED_NAN_TABLE = new MockConnectorTableHandle(new SchemaTableName("schema", "filtered_nan_values"));
    private static final ColumnHandle NAN_COLUMN = new MockConnectorColumnHandle("x", DOUBLE);
    private static final ConnectorTableHandle CONNECTOR_PARTIAL_PREDICATE_TABLE_HANDLE =
            new MockConnectorTableHandle(new SchemaTableName("schema", "partial_predicate"));
    private static final ConnectorTableHandle CONNECTOR_CONSUMED_CONJUNCT_TABLE_HANDLE =
            new MockConnectorTableHandle(new SchemaTableName("schema", "consumed_conjunct"));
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
    public void testSensitivePredicateDerivesDomainAndStaysInFilter()
    {
        Type orderStatusType = createVarcharType(1);
        Reference orderStatus = new Reference(orderStatusType, "orderstatus");
        SensitiveExpression sensitive = new SensitiveExpression(comparison(EQUAL, orderStatus, new Constant(orderStatusType, utf8Slice("O"))));
        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        sensitive,
                        p.tableScan(
                                ordersTableHandle,
                                ImmutableList.of(p.symbol("orderstatus", orderStatusType)),
                                ImmutableMap.of(p.symbol("orderstatus", orderStatusType), new TpchColumnHandle("orderstatus", orderStatusType)),
                                TupleDomain.all())))
                .matches(
                        // the connector enforces the derived domain, but the sensitive predicate is still evaluated by the engine
                        filter(
                                sensitive,
                                constrainedTableScanWithTableLayout(
                                        "orders",
                                        ImmutableMap.of("orderstatus", singleValue(orderStatusType, utf8Slice("O"))),
                                        ImmutableMap.of("orderstatus", "orderstatus"))));
    }

    @Test
    public void testSensitiveUnenforcedDomainIsNotRebuiltInClearText()
    {
        Type orderStatusType = createVarcharType(1);
        Reference orderStatus = new Reference(orderStatusType, "orderstatus");
        Reference custKey = new Reference(BIGINT, "custkey");
        Expression custKeyAboveFive = comparison(GREATER_THAN, custKey, new Constant(BIGINT, 5L));
        SensitiveExpression sensitive = new SensitiveExpression(Logical.and(
                new In(orderStatus, ImmutableList.of(new Constant(orderStatusType, utf8Slice("O")), new Constant(orderStatusType, utf8Slice("F")))),
                custKeyAboveFive));
        tester().assertThat(pushPredicateIntoTableScan)
                .on(p -> p.filter(
                        Logical.and(sensitive, comparison(EQUAL, orderStatus, new Constant(orderStatusType, utf8Slice("O")))),
                        p.tableScan(
                                ordersTableHandle,
                                ImmutableList.of(p.symbol("orderstatus", orderStatusType), p.symbol("custkey", BIGINT)),
                                ImmutableMap.of(
                                        p.symbol("orderstatus", orderStatusType), new TpchColumnHandle("orderstatus", orderStatusType),
                                        p.symbol("custkey", BIGINT), new TpchColumnHandle("custkey", BIGINT)),
                                TupleDomain.all())))
                .matches(
                        // orderstatus is enforced by the connector; the unenforced custkey domain comes back wrapped, not in clear text
                        filter(
                                Logical.and(new SensitiveExpression(custKeyAboveFive), sensitive),
                                constrainedTableScanWithTableLayout(
                                        "orders",
                                        ImmutableMap.of("orderstatus", singleValue(orderStatusType, utf8Slice("O"))),
                                        ImmutableMap.of("orderstatus", "orderstatus", "custkey", "custkey"))));
    }

    @Test
    public void testPartiallyConsumedEngineExpressionKeepsSensitiveDomainsRedacted()
    {
        Session session = Session.builder(tester().getSession())
                .setCatalog(MOCK_CATALOG)
                .build();
        Reference value = new Reference(BIGINT, "value");
        SensitiveExpression sensitive = new SensitiveExpression(comparison(LESS_THAN_OR_EQUAL, value, new Constant(BIGINT, 987654321L)));
        Expression publicPredicate = comparison(EQUAL, new Call(MODULO_BIGINT, ImmutableList.of(value, new Constant(BIGINT, 2L))), new Constant(BIGINT, 0L));
        tester().assertThat(new PushPredicateIntoTableScanWithoutProject(tester().getPlannerContext(), true))
                .withSession(session)
                .on(p -> p.filter(
                        Logical.and(sensitive, publicPredicate),
                        p.tableScan(
                                mockTableHandle(CONNECTOR_PARTIAL_PREDICATE_TABLE_HANDLE),
                                ImmutableList.of(p.symbol("value", BIGINT)),
                                ImmutableMap.of(p.symbol("value", BIGINT), new MockConnectorColumnHandle("value", BIGINT)),
                                TupleDomain.all())))
                .matches(node(FilterNode.class, tableScan("partial_predicate"))
                        .with(FilterNode.class, filter -> filter.getPredicate().equals(Logical.and(sensitive, publicPredicate))));
    }

    @Test
    public void testTermsStayBehindSensitivePredicate()
    {
        Session session = Session.builder(tester().getSession())
                .setCatalog(MOCK_CATALOG)
                .build();
        Expression nonDeterministic = comparison(LESS_THAN, functionResolution.functionCallBuilder("rand").build(), new Constant(DOUBLE, 0.5));
        // The policy of a view can depend on the filter of the view
        Expression viewFilter = isMultipleOf(2);
        Expression sensitive = new SensitiveExpression(isMultipleOf(3));
        Expression nonDeterministicSensitive = new SensitiveExpression(nonDeterministic);
        Expression consumed = isMultipleOf(5);
        Expression returned = isMultipleOf(7);
        tester().assertThat(pushPredicateIntoTableScan)
                .withSession(session)
                .on(p -> p.filter(
                        new Logical(AND, ImmutableList.of(viewFilter, sensitive, nonDeterministicSensitive, nonDeterministic, consumed, returned)),
                        p.tableScan(
                                mockTableHandle(CONNECTOR_CONSUMED_CONJUNCT_TABLE_HANDLE),
                                ImmutableList.of(p.symbol("value", BIGINT)),
                                ImmutableMap.of(p.symbol("value", BIGINT), new MockConnectorColumnHandle("value", BIGINT)),
                                TupleDomain.all())))
                .matches(node(FilterNode.class, tableScan("consumed_conjunct"))
                        .with(FilterNode.class, filter -> filter.getPredicate().equals(new Logical(AND, ImmutableList.of(viewFilter, sensitive, nonDeterministicSensitive, nonDeterministic, returned)))));
    }

    private static Expression isMultipleOf(long divisor)
    {
        return comparison(EQUAL, new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "value"), new Constant(BIGINT, divisor))), new Constant(BIGINT, 0L));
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
                    if (tableHandle.equals(NAN_TABLE) || tableHandle.equals(EXACT_NAN_TABLE)) {
                        assertThat(constraint.getSummary()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                                NAN_COLUMN, Domain.create(ValueSet.of(DOUBLE, 1.0).complement(), false))));
                        return Optional.of(new ConstraintApplicationResult<>(FILTERED_NAN_TABLE, tableHandle.equals(EXACT_NAN_TABLE) ? TupleDomain.all() : constraint.getSummary(), io.trino.spi.expression.Constant.TRUE, false));
                    }
                    if (tableHandle.equals(CONNECTOR_PARTIAL_PREDICATE_TABLE_HANDLE)) {
                        ConnectorExpression engine = extractConjuncts(constraint.getExpression()).stream()
                                .filter(EngineExpressions::containsEngineExpression)
                                .collect(onlyElement());
                        // Consume the translated public conjunct and return only the engine payload.
                        assertThat(engine).isNotEqualTo(constraint.getExpression());
                        assertThat(constraint.getSummary().isAll()).isFalse();
                        return Optional.of(new ConstraintApplicationResult<>(
                                CONNECTOR_PARTIAL_PREDICATE_TABLE_HANDLE,
                                TupleDomain.all(),
                                engine,
                                false));
                    }
                    if (tableHandle.equals(CONNECTOR_CONSUMED_CONJUNCT_TABLE_HANDLE)) {
                        // Consume all conjuncts but the first and the last
                        List<ConnectorExpression> conjuncts = extractConjuncts(constraint.getExpression());
                        return Optional.of(new ConstraintApplicationResult<>(
                                CONNECTOR_CONSUMED_CONJUNCT_TABLE_HANDLE,
                                TupleDomain.all(),
                                and(conjuncts.getFirst(), conjuncts.getLast()),
                                false));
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
