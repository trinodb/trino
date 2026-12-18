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
import com.google.common.collect.ImmutableSet;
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
import io.trino.spi.connector.ConnectorCapabilities;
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
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.DomainTranslator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.PushPredicateIntoTableScan.PushPredicateIntoTableScanWithoutProject;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.testing.TestingTransactionHandle;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.connector.ConnectorCapabilities.COLLATED_OPERATIONS;
import static io.trino.spi.expression.StandardFunctions.AND_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.CAST_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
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
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.IrUtils.and;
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
import static io.trino.type.collation.CollationRegistry.collationRegistry;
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
    private static final ConnectorPartitioningHandle PARTITIONING_HANDLE = new ConnectorPartitioningHandle() {};
    private static final ColumnHandle MOCK_COLUMN_HANDLE = new MockConnectorColumnHandle("col", VARCHAR);

    private static final String COLLATED_OPERATIONS_CATALOG = "collated_operations_catalog";
    private static final String PLAIN_PREDICATES_CATALOG = "plain_predicates_catalog";
    private static final String ACCEPTING_CATALOG = "accepting_collated_predicates_catalog";
    private static final String BETWEEN_CATALOG = "between_collated_predicates_catalog";
    private static final ConnectorTableHandle ACCEPTED_TABLE_HANDLE = new MockConnectorTableHandle(new SchemaTableName("schema", "accepted"));
    private static final ConnectorTableHandle COLLATED_TABLE_HANDLE = new MockConnectorTableHandle(new SchemaTableName("schema", "collated"));
    private static final VarcharType UNICODE_CI = VARCHAR.withCollation(collationRegistry().getCollation("unicode_ci"));

    private final AtomicReference<ConnectorExpression> collatedPredicatesExpression = new AtomicReference<>();
    private final AtomicReference<ConnectorExpression> plainPredicatesExpression = new AtomicReference<>();
    // what the accepting connector returns as the remaining expression, given the one it receives
    private final AtomicReference<UnaryOperator<ConnectorExpression>> remainingExpression = new AtomicReference<>(UnaryOperator.identity());
    private final AtomicReference<ConnectorExpression> acceptedExpression = new AtomicReference<>();
    // each test records into its own connector, as tests run concurrently
    private final AtomicReference<ConnectorExpression> betweenExpression = new AtomicReference<>();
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
        tester().getPlanTester().createCatalog(COLLATED_OPERATIONS_CATALOG, recordingFilterFactory("recording_collated", ImmutableSet.of(COLLATED_OPERATIONS), collatedPredicatesExpression), ImmutableMap.of());
        tester().getPlanTester().createCatalog(PLAIN_PREDICATES_CATALOG, recordingFilterFactory("recording_plain", ImmutableSet.of(), plainPredicatesExpression), ImmutableMap.of());
        tester().getPlanTester().createCatalog(BETWEEN_CATALOG, recordingFilterFactory("recording_between", ImmutableSet.of(COLLATED_OPERATIONS), betweenExpression), ImmutableMap.of());
        tester().getPlanTester().createCatalog(ACCEPTING_CATALOG, MockConnectorFactory.builder()
                .withName("accepting")
                .withCapabilities(() -> ImmutableSet.of(COLLATED_OPERATIONS))
                .withApplyFilter((_, handle, constraint) -> {
                    if (handle.equals(ACCEPTED_TABLE_HANDLE)) {
                        return Optional.empty();
                    }
                    acceptedExpression.set(constraint.getExpression());
                    return Optional.of(new ConstraintApplicationResult<>(ACCEPTED_TABLE_HANDLE, TupleDomain.all(), remainingExpression.get().apply(constraint.getExpression()), false));
                })
                .build(), ImmutableMap.of());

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
    public void testCollatedPredicatesReachOnlyOptedInConnectors()
    {
        // a comparison of collated strings reaches applyFilter only for a connector with
        // COLLATED_OPERATIONS, with the operands' collated type
        ColumnHandle column = new MockConnectorColumnHandle("col", VARCHAR);
        for (String catalog : ImmutableList.of(COLLATED_OPERATIONS_CATALOG, PLAIN_PREDICATES_CATALOG)) {
            TableHandle table = new TableHandle(tester().getPlanTester().getCatalogHandle(catalog), COLLATED_TABLE_HANDLE, TestingTransactionHandle.create());
            tester().assertThat(pushPredicateIntoTableScan)
                    .withSession(Session.builder(tester().getSession()).setCatalog(catalog).build())
                    .on(p -> {
                        Symbol symbol = p.symbol("col", VARCHAR);
                        return p.filter(
                                comparison(EQUAL, new Cast(new Reference(VARCHAR, "col"), UNICODE_CI), new Constant(UNICODE_CI, utf8Slice("a"))),
                                p.tableScan(table, ImmutableList.of(symbol), ImmutableMap.of(symbol, column)));
                    })
                    .doesNotFire();
        }
        assertThat(collatedPredicatesExpression.get()).isEqualTo(new io.trino.spi.expression.Call(BOOLEAN, EQUAL_OPERATOR_FUNCTION_NAME, ImmutableList.of(
                new io.trino.spi.expression.Call(UNICODE_CI, CAST_FUNCTION_NAME, ImmutableList.of(new Variable("col", VARCHAR))),
                new io.trino.spi.expression.Constant(utf8Slice("a"), UNICODE_CI))));
        // without the capability, the connector receives no expression for it, if it is called at all
        assertThat(plainPredicatesExpression.get()).isIn(null, io.trino.spi.expression.Constant.TRUE);
    }

    @Test
    public void testConnectorAcceptingCollatedPredicates()
    {
        // what a connector returns as remaining decides what Trino still filters: an unchanged or
        // rewritten residual is evaluated by the engine, and an empty one is enforced by the connector
        ColumnHandle column = new MockConnectorColumnHandle("name", UNICODE_CI);
        ColumnHandle id = new MockConnectorColumnHandle("id", BIGINT);
        Expression collated = comparison(EQUAL, new Reference(UNICODE_CI, "name"), new Constant(UNICODE_CI, utf8Slice("alice")));
        Expression numeric = comparison(GREATER_THAN, new Reference(BIGINT, "id"), new Constant(BIGINT, 1L));
        Expression computation = comparison(EQUAL, new Cast(new Call(FUNCTIONS.resolveFunction("upper", fromTypes(VARCHAR)), ImmutableList.of(new Cast(new Reference(UNICODE_CI, "name"), VARCHAR))), UNICODE_CI), new Constant(UNICODE_CI, utf8Slice("ALICE")));
        Session session = Session.builder(tester().getSession()).setCatalog(ACCEPTING_CATALOG).build();
        TableHandle table = new TableHandle(tester().getPlanTester().getCatalogHandle(ACCEPTING_CATALOG), COLLATED_TABLE_HANDLE, TestingTransactionHandle.create());

        for (String mode : ImmutableList.of("unchanged", "rewritten", "enforced")) {
            remainingExpression.set(switch (mode) {
                case "unchanged" -> UnaryOperator.identity();
                // a connector may return a residual of its own, which the engine evaluates
                case "rewritten" -> _ -> new io.trino.spi.expression.Call(BOOLEAN, EQUAL_OPERATOR_FUNCTION_NAME, ImmutableList.of(new Variable("name", UNICODE_CI), new io.trino.spi.expression.Constant(utf8Slice("ALICE"), UNICODE_CI)));
                default -> _ -> io.trino.spi.expression.Constant.TRUE;
            });
            Optional<Expression> expectedFilter = switch (mode) {
                case "unchanged" -> Optional.of(and(collated, computation));
                case "rewritten" -> Optional.of(comparison(EQUAL, new Reference(UNICODE_CI, "name"), new Constant(UNICODE_CI, utf8Slice("ALICE"))));
                default -> Optional.empty();
            };
            tester().assertThat(pushPredicateIntoTableScan)
                    .withSession(session)
                    .on(p -> {
                        Symbol name = p.symbol("name", UNICODE_CI);
                        Symbol idSymbol = p.symbol("id", BIGINT);
                        return p.filter(
                                and(collated, numeric, computation),
                                p.tableScan(table, ImmutableList.of(name, idSymbol), ImmutableMap.of(name, column, idSymbol, id)));
                    })
                    .matches(expectedFilter
                            .map(expected -> node(FilterNode.class, tableScan("accepted"))
                                    .with(FilterNode.class, filter -> extractConjuncts(filter.getPredicate()).containsAll(extractConjuncts(expected))
                                            && extractConjuncts(expected).containsAll(extractConjuncts(filter.getPredicate()))))
                            .orElseGet(() -> tableScan("accepted")));
            // the numeric condition travels as a domain, and the computation over the collated column is
            // offered with the comparison
            assertThat(acceptedExpression.get()).as(mode).isInstanceOfSatisfying(io.trino.spi.expression.Call.class, call -> {
                assertThat(call.getFunctionName()).isEqualTo(AND_FUNCTION_NAME);
                assertThat(call.getArguments()).hasSize(2).first().isEqualTo(new io.trino.spi.expression.Call(BOOLEAN, EQUAL_OPERATOR_FUNCTION_NAME, ImmutableList.of(
                        new Variable("name", UNICODE_CI),
                        new io.trino.spi.expression.Constant(utf8Slice("alice"), UNICODE_CI))));
            });
        }
    }

    @Test
    public void testBetweenBoundsKeepTheirCollations()
    {
        // each bound of BETWEEN is a comparison of its own, so the translated comparisons keep
        // their own collations
        ColumnHandle column = new MockConnectorColumnHandle("col", VARCHAR);
        TableHandle table = new TableHandle(tester().getPlanTester().getCatalogHandle(BETWEEN_CATALOG), COLLATED_TABLE_HANDLE, TestingTransactionHandle.create());
        tester().assertThat(pushPredicateIntoTableScan)
                .withSession(Session.builder(tester().getSession()).setCatalog(BETWEEN_CATALOG).build())
                .on(p -> {
                    Symbol symbol = p.symbol("col", VARCHAR);
                    return p.filter(
                            and(
                                    comparison(GREATER_THAN_OR_EQUAL, new Cast(new Reference(VARCHAR, "col"), UNICODE_CI), new Constant(UNICODE_CI, utf8Slice("a"))),
                                    comparison(LESS_THAN_OR_EQUAL, new Reference(VARCHAR, "col"), new Constant(VARCHAR, utf8Slice("B")))),
                            p.tableScan(table, ImmutableList.of(symbol), ImmutableMap.of(symbol, column)));
                })
                .doesNotFire();
        // the bound under the default collation is a domain on the column; the collated bound is
        // translated with its own collation, in either operand order
        ConnectorExpression cast = new io.trino.spi.expression.Call(UNICODE_CI, CAST_FUNCTION_NAME, ImmutableList.of(new Variable("col", VARCHAR)));
        ConnectorExpression bound = new io.trino.spi.expression.Constant(utf8Slice("a"), UNICODE_CI);
        assertThat(betweenExpression.get()).isIn(
                new io.trino.spi.expression.Call(BOOLEAN, GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, ImmutableList.of(cast, bound)),
                new io.trino.spi.expression.Call(BOOLEAN, LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, ImmutableList.of(bound, cast)));
    }

    private static MockConnectorFactory recordingFilterFactory(String name, Set<ConnectorCapabilities> capabilities, AtomicReference<ConnectorExpression> expression)
    {
        return MockConnectorFactory.builder()
                .withName(name)
                .withCapabilities(() -> capabilities)
                .withApplyFilter((_, _, constraint) -> {
                    expression.set(constraint.getExpression());
                    return Optional.empty();
                })
                .build();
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
