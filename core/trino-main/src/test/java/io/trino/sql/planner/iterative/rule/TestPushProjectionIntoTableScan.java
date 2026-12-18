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
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.ScalarStatsCalculator;
import io.trino.cost.SymbolStatsEstimate;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.plugin.tpch.TpchColumnHandle;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorCapabilities;
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTablePartitioning;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.FieldDereference;
import io.trino.spi.expression.FunctionName;
import io.trino.spi.expression.Lambda;
import io.trino.spi.expression.Variable;
import io.trino.spi.function.OperatorType;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.RuleTester;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.transaction.TransactionId;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.operator.scalar.ArrayTransformFunction.ARRAY_TRANSFORM_NAME;
import static io.trino.spi.connector.ConnectorCapabilities.COLLATED_COLUMNS;
import static io.trino.spi.connector.ConnectorCapabilities.COLLATED_OPERATIONS;
import static io.trino.spi.expression.StandardFunctions.ADD_FUNCTION_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.ConnectorExpressionTranslator.translate;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.expression;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.type.collation.CollationRegistry.collationRegistry;
import static java.util.Arrays.asList;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPushProjectionIntoTableScan
{
    private static final String TEST_SCHEMA = "test_schema";
    private static final String TEST_TABLE = "test_table";
    private static final Type ROW_TYPE = RowType.from(asList(field("a", BIGINT), field("b", BIGINT)));
    private static final ArrayType BIGINT_ARRAY = new ArrayType(BIGINT);
    private static final FunctionType BIGINT_TO_BIGINT = new FunctionType(ImmutableList.of(BIGINT), BIGINT);
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction ADD_BIGINT = FUNCTIONS.resolveOperator(OperatorType.ADD, ImmutableList.of(BIGINT, BIGINT));
    private static final ResolvedFunction TRANSFORM_BIGINT = FUNCTIONS.resolveFunction(ARRAY_TRANSFORM_NAME, fromTypes(BIGINT_ARRAY, BIGINT_TO_BIGINT));

    private static final ConnectorPartitioningHandle PARTITIONING_HANDLE = new ConnectorPartitioningHandle() {};

    private static final Session MOCK_SESSION = testSessionBuilder().setCatalog(TEST_CATALOG_NAME).setSchema(TEST_SCHEMA).build();

    @Test
    public void testDoesNotFire()
    {
        String columnName = "input_column";
        Type columnType = ROW_TYPE;
        ColumnHandle inputColumnHandle = column(columnName, columnType);

        MockConnectorFactory factory = createMockFactory(ImmutableMap.of(columnName, inputColumnHandle), Optional.empty());
        try (RuleTester ruleTester = RuleTester.builder().withDefaultCatalogConnectorFactory(factory).build()) {
            PushProjectionIntoTableScan optimizer = createRule(ruleTester);

            ruleTester.assertThat(optimizer)
                    .withSession(MOCK_SESSION)
                    .on(p -> {
                        Symbol symbol = p.symbol(columnName, columnType);
                        return p.project(
                                Assignments.of(p.symbol("symbol_dereference", BIGINT), new FieldReference(symbol.toSymbolReference(), 0)),
                                p.tableScan(
                                        ruleTester.getCurrentCatalogTableHandle(TEST_SCHEMA, TEST_TABLE),
                                        ImmutableList.of(symbol),
                                        ImmutableMap.of(symbol, inputColumnHandle)));
                    })
                    .doesNotFire();
        }
    }

    @Test
    public void testPushProjection()
    {
        // Building context for input
        String columnName = "col0";
        Type columnType = ROW_TYPE;
        Symbol baseColumn = new Symbol(columnType, columnName);
        ColumnHandle columnHandle = new TpchColumnHandle(columnName, columnType);

        // Create catalog with applyProjection enabled
        MockConnectorFactory factory = createMockFactory(ImmutableMap.of(columnName, columnHandle), Optional.of(this::mockApplyProjection));
        try (RuleTester ruleTester = RuleTester.builder().withDefaultCatalogConnectorFactory(factory).build()) {
            // Prepare project node symbols and types
            Symbol identity = new Symbol(ROW_TYPE, "symbol_identity");
            Symbol dereference = new Symbol(BIGINT, "symbol_dereference");
            Symbol constant = new Symbol(BIGINT, "symbol_constant");
            Map<Symbol, Type> types = ImmutableMap.of(
                    baseColumn, ROW_TYPE,
                    identity, ROW_TYPE,
                    dereference, BIGINT,
                    constant, BIGINT);

            // Prepare project node assignments
            Assignments inputProjections = Assignments.builder()
                    .put(identity, baseColumn.toSymbolReference())
                    .put(dereference, new FieldReference(baseColumn.toSymbolReference(), 0))
                    .put(constant, new Constant(BIGINT, 5L))
                    .build();

            // Compute expected symbols after applyProjection
            TransactionId transactionId = ruleTester.getPlanTester().getTransactionManager().beginTransaction(false);
            Session session = MOCK_SESSION.beginTransactionId(transactionId, ruleTester.getPlanTester().getTransactionManager(), ruleTester.getPlanTester().getAccessControl());
            Map<Symbol, String> connectorNames = inputProjections.entrySet().stream()
                    .collect(toImmutableMap(Map.Entry::getKey, e -> translate(session, e.getValue()).get().toString()));
            Map<Symbol, String> newNames = ImmutableMap.of(
                    identity, "projected_variable_" + connectorNames.get(identity),
                    dereference, "projected_dereference_" + connectorNames.get(dereference));
            Map<Symbol, Expression> constants = ImmutableMap.of(
                    constant, requireNonNull(inputProjections.get(constant)));
            Map<String, ColumnHandle> expectedColumns = newNames.entrySet().stream()
                    .collect(toImmutableMap(
                            Map.Entry::getValue,
                            e -> column(e.getValue(), types.get(e.getKey()))));

            ruleTester.assertThat(createRule(ruleTester))
                    .withSession(MOCK_SESSION)
                    .on(p -> {
                        // Register symbols
                        types.forEach((symbol, type) -> p.symbol(symbol.name(), type));

                        return p.project(
                                inputProjections,
                                p.tableScan(tableScan -> tableScan
                                        .setTableHandle(ruleTester.getCurrentCatalogTableHandle(TEST_SCHEMA, TEST_TABLE))
                                        .setSymbols(ImmutableList.copyOf(types.keySet()))
                                        .setAssignments(types.keySet().stream()
                                                .collect(Collectors.toMap(Function.identity(), _ -> columnHandle)))
                                        .setStatistics(Optional.of(PlanNodeStatsEstimate.builder()
                                                .setOutputRowCount(42)
                                                .addSymbolStatistics(baseColumn, SymbolStatsEstimate.builder().setNullsFraction(0).setDistinctValuesCount(33).build())
                                                .build()))));
                    })
                    .matches(project(
                            Stream.concat(newNames.entrySet().stream(), constants.entrySet().stream())
                                    .collect(toImmutableMap(
                                            e -> e.getKey().name(),
                                            e -> {
                                                if (e.getValue() instanceof String value) {
                                                    return expression(new Reference(BIGINT, value));
                                                }
                                                if (e.getValue() instanceof Expression value) {
                                                    return expression(value);
                                                }
                                                throw new IllegalArgumentException("Unexpected value type: " + e.getValue().getClass().getName());
                                            })),
                            tableScan(
                                    new MockConnectorTableHandle(
                                            new SchemaTableName(TEST_SCHEMA, "projected_" + TEST_TABLE),
                                            TupleDomain.all(),
                                            Optional.of(ImmutableList.copyOf(expectedColumns.values())))::equals,
                                    TupleDomain.all(),
                                    expectedColumns.entrySet().stream()
                                            .collect(toImmutableMap(Map.Entry::getKey, e -> e.getValue()::equals)))));
        }
    }

    @Test
    public void testPushProjectionWithLambda()
    {
        Symbol array = new Symbol(BIGINT_ARRAY, "array_col");
        Symbol capture = new Symbol(BIGINT, "capture_col");
        Symbol lambdaCapture = new Symbol(BIGINT, "capture");
        Symbol lambdaArgument = new Symbol(BIGINT, "x");
        Symbol output = new Symbol(BIGINT_ARRAY, "lambda_projection");

        Expression lambdaProjection = new io.trino.sql.ir.Call(
                TRANSFORM_BIGINT,
                ImmutableList.of(
                        array.toSymbolReference(),
                        new Bind(
                                ImmutableList.of(capture.toSymbolReference()),
                                new io.trino.sql.ir.Lambda(
                                        ImmutableList.of(lambdaCapture, lambdaArgument),
                                        new io.trino.sql.ir.Call(
                                                ADD_BIGINT,
                                                ImmutableList.of(lambdaArgument.toSymbolReference(), lambdaCapture.toSymbolReference()))))));
        ConnectorExpression expectedProjection = new Call(
                BIGINT_ARRAY,
                new FunctionName(ARRAY_TRANSFORM_NAME),
                ImmutableList.of(
                        new Variable("array_col", BIGINT_ARRAY),
                        new Lambda(
                                BIGINT_TO_BIGINT,
                                ImmutableList.of(new Variable("x", BIGINT)),
                                new Call(
                                        BIGINT,
                                        ADD_FUNCTION_NAME,
                                        ImmutableList.of(new Variable("x", BIGINT), new Variable("capture_col", BIGINT))))));
        ConnectorExpression returnedProjection = new Call(
                BIGINT_ARRAY,
                new FunctionName(ARRAY_TRANSFORM_NAME),
                ImmutableList.of(
                        new Variable("projected_array", BIGINT_ARRAY),
                        new Lambda(
                                BIGINT_TO_BIGINT,
                                ImmutableList.of(new Variable("x", BIGINT)),
                                new Call(
                                        BIGINT,
                                        ADD_FUNCTION_NAME,
                                        ImmutableList.of(new Variable("x", BIGINT), new Variable("projected_capture", BIGINT))))));

        ColumnHandle arrayColumn = column(array.name(), BIGINT_ARRAY);
        ColumnHandle captureColumn = column(capture.name(), BIGINT);
        ColumnHandle projectedArrayColumn = column("projected_array", BIGINT_ARRAY);
        ColumnHandle projectedCaptureColumn = column("projected_capture", BIGINT);
        Expression expectedOutput = new io.trino.sql.ir.Call(
                TRANSFORM_BIGINT,
                ImmutableList.of(
                        new Reference(BIGINT_ARRAY, "projected_array"),
                        new Bind(
                                ImmutableList.of(new Reference(BIGINT, "projected_capture")),
                                new io.trino.sql.ir.Lambda(
                                        ImmutableList.of(new Symbol(BIGINT, "projected_capture_0"), lambdaArgument),
                                        new io.trino.sql.ir.Call(
                                                ADD_BIGINT,
                                                ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "projected_capture_0")))))));
        MockConnectorFactory factory = createMockFactory(
                ImmutableMap.of(array.name(), arrayColumn, capture.name(), captureColumn),
                Optional.of((_, tableHandle, projections, assignments) -> {
                    assertThat(projections).containsExactly(expectedProjection);
                    assertThat(assignments).containsOnlyKeys(array.name(), capture.name());

                    SchemaTableName inputSchemaTableName = ((MockConnectorTableHandle) tableHandle).getTableName();
                    return Optional.of(new ProjectionApplicationResult<>(
                            new MockConnectorTableHandle(
                                    new SchemaTableName(inputSchemaTableName.getSchemaName(), "projected_" + inputSchemaTableName.getTableName()),
                                    TupleDomain.all(),
                                    Optional.of(ImmutableList.of(projectedArrayColumn, projectedCaptureColumn))),
                            ImmutableList.of(returnedProjection),
                            ImmutableList.of(
                                    new Assignment("projected_array", projectedArrayColumn, BIGINT_ARRAY),
                                    new Assignment("projected_capture", projectedCaptureColumn, BIGINT)),
                            false));
                }));

        try (RuleTester ruleTester = RuleTester.builder().withDefaultCatalogConnectorFactory(factory).build()) {
            ruleTester.assertThat(createRule(ruleTester))
                    .withSession(MOCK_SESSION)
                    .on(p -> p.project(
                            Assignments.of(output, lambdaProjection),
                            p.tableScan(
                                    ruleTester.getCurrentCatalogTableHandle(TEST_SCHEMA, TEST_TABLE),
                                    ImmutableList.of(array, capture),
                                    ImmutableMap.of(array, arrayColumn, capture, captureColumn))))
                    .matches(node(
                            ProjectNode.class,
                            tableScan(
                                    new MockConnectorTableHandle(
                                            new SchemaTableName(TEST_SCHEMA, "projected_" + TEST_TABLE),
                                            TupleDomain.all(),
                                            Optional.of(ImmutableList.of(projectedArrayColumn, projectedCaptureColumn)))::equals,
                                    TupleDomain.all(),
                                    ImmutableMap.of(
                                            "projected_array", projectedArrayColumn::equals,
                                            "projected_capture", projectedCaptureColumn::equals)))
                            .with(ProjectNode.class, project -> project.getAssignments().get(output).equals(expectedOutput)));
        }
    }

    @Test
    public void testPushProjectionWithLet()
    {
        Symbol input = new Symbol(ROW_TYPE, "input");
        ColumnHandle inputColumn = column(input.name(), input.type());
        Symbol local = new Symbol(BIGINT, "let");
        Symbol output = new Symbol(BIGINT, "output");
        Expression firstField = new FieldReference(input.toSymbolReference(), 0);
        Expression secondField = new FieldReference(input.toSymbolReference(), 1);
        Expression projection = new Let(local, firstField, new io.trino.sql.ir.Call(ADD_BIGINT, ImmutableList.of(local.toSymbolReference(), secondField)));
        ConnectorExpression firstProjection = new FieldDereference(BIGINT, new Variable(input.name(), ROW_TYPE), 0);
        ConnectorExpression secondProjection = new FieldDereference(BIGINT, new Variable(input.name(), ROW_TYPE), 1);
        Map<ColumnHandle, Expression> projectedFields = ImmutableMap.of(
                column("projected_dereference_" + firstProjection, BIGINT), firstField,
                column("projected_dereference_" + secondProjection, BIGINT), secondField);
        MockConnectorFactory factory = createMockFactory(
                ImmutableMap.of(input.name(), inputColumn),
                Optional.of((session, table, projections, assignments) -> {
                    assertThat(projections).containsExactlyInAnyOrder(firstProjection, secondProjection);
                    assertThat(assignments).containsExactlyEntriesOf(ImmutableMap.of(input.name(), inputColumn));
                    return mockApplyProjection(session, table, projections, assignments);
                }));

        try (RuleTester ruleTester = RuleTester.builder().withDefaultCatalogConnectorFactory(factory).build()) {
            ruleTester.assertThat(createRule(ruleTester))
                    .withSession(MOCK_SESSION)
                    .on(p -> p.project(
                            Assignments.of(output, projection),
                            p.tableScan(
                                    ruleTester.getCurrentCatalogTableHandle(TEST_SCHEMA, TEST_TABLE),
                                    ImmutableList.of(input),
                                    ImmutableMap.of(input, inputColumn))))
                    .matches(node(ProjectNode.class, node(TableScanNode.class))
                            .with(ProjectNode.class, project -> {
                                TableScanNode scan = (TableScanNode) project.getSource();
                                assertEqualsIgnoreOrder(scan.getAssignments().values(), projectedFields.keySet());
                                // Expanding the projected columns must recover the original expression, including its local binding.
                                return inlineSymbols(symbol -> projectedFields.get(scan.getAssignments().get(symbol)), project.getAssignments().get(output)).equals(projection);
                            }));
        }
    }

    @Test
    public void testPartitioningChanged()
    {
        String columnName = "col0";
        ColumnHandle columnHandle = new TpchColumnHandle(columnName, VARCHAR);

        // Create catalog with applyProjection enabled
        MockConnectorFactory factory = createMockFactory(ImmutableMap.of(columnName, columnHandle), Optional.of(this::mockApplyProjection));
        try (RuleTester ruleTester = RuleTester.builder().withDefaultCatalogConnectorFactory(factory).build()) {
            assertThatThrownBy(() -> ruleTester.assertThat(createRule(ruleTester))
                    .withSession(MOCK_SESSION)
                    // projection pushdown results in different table handle without partitioning
                    .on(p -> p.project(
                            Assignments.of(),
                            p.tableScan(
                                    ruleTester.getCurrentCatalogTableHandle(TEST_SCHEMA, TEST_TABLE),
                                    ImmutableList.of(p.symbol("col", VARCHAR)),
                                    ImmutableMap.of(p.symbol("col", VARCHAR), columnHandle),
                                    Optional.of(true))))
                    .matches(anyTree()))
                    .hasMessage("Partitioning must not change after projection is pushed down");
        }
    }

    @Test
    public void testCollatedComparisonRequestsItsColumn()
    {
        // the engine evaluates a collated comparison, so the connector supplies the column it reads,
        // while a comparison of plain strings is offered to the connector as a whole
        Type collated = VARCHAR.withCollation(collationRegistry().getCollation("unicode_ci"));
        assertThat(projectionsOffered(collated, name -> comparison(EQUAL, name, new Constant(collated, utf8Slice("alice")))))
                .containsExactly(new Variable("name", collated));
        assertThat(projectionsOffered(VARCHAR, name -> comparison(EQUAL, name, new Constant(VARCHAR, utf8Slice("alice")))))
                .singleElement().isInstanceOf(Call.class);
    }

    @Test
    public void testFieldsOfCollatedRows()
    {
        // selecting the collated field of a row is evaluated by the engine, so only the row is
        // offered, while a field without a collated string is offered as of any other row
        Type collatedRow = RowType.from(ImmutableList.of(field("label", VARCHAR.withCollation(collationRegistry().getCollation("unicode_ci"))), field("id", BIGINT)));
        assertThat(projectionsOffered(collatedRow, row -> new FieldReference(row, 0)))
                .containsExactly(new Variable("name", collatedRow));
        assertThat(projectionsOffered(collatedRow, row -> new FieldReference(row, 1)))
                .singleElement().isInstanceOf(FieldDereference.class);
        Type plainRow = RowType.from(ImmutableList.of(field("label", VARCHAR), field("id", BIGINT)));
        assertThat(projectionsOffered(plainRow, row -> new FieldReference(row, 1)))
                .singleElement().isInstanceOf(FieldDereference.class);
        // a connector that applies collations is offered the collated field too
        assertThat(projectionsOffered(collatedRow, row -> new FieldReference(row, 0), ImmutableSet.of(COLLATED_COLUMNS, COLLATED_OPERATIONS)))
                .singleElement().isInstanceOf(FieldDereference.class);
    }

    // the expressions the connector receives for a projection of an expression over the column name
    private List<ConnectorExpression> projectionsOffered(Type columnType, Function<Reference, Expression> projection)
    {
        return projectionsOffered(columnType, projection, ImmutableSet.of());
    }

    private List<ConnectorExpression> projectionsOffered(Type columnType, Function<Reference, Expression> projection, Set<ConnectorCapabilities> capabilities)
    {
        AtomicReference<List<ConnectorExpression>> offered = new AtomicReference<>();
        ColumnHandle columnHandle = new TpchColumnHandle("name", columnType);
        MockConnectorFactory factory = createMockFactory(ImmutableMap.of("name", columnHandle), Optional.of((session, table, projections, assignments) -> {
            offered.set(ImmutableList.copyOf(projections));
            return mockApplyProjection(session, table, projections, assignments);
        }), capabilities);
        try (RuleTester ruleTester = RuleTester.builder().withDefaultCatalogConnectorFactory(factory).build()) {
            ruleTester.assertThat(createRule(ruleTester))
                    .withSession(MOCK_SESSION)
                    .on(p -> {
                        Symbol name = p.symbol("name", columnType);
                        Expression expression = projection.apply(name.toSymbolReference());
                        return p.project(
                                Assignments.of(p.symbol("result", expression.type()), expression),
                                p.tableScan(ruleTester.getCurrentCatalogTableHandle(TEST_SCHEMA, TEST_TABLE), ImmutableList.of(name), ImmutableMap.of(name, columnHandle)));
                    })
                    .matches(project(node(TableScanNode.class)));
        }
        return offered.get();
    }

    private MockConnectorFactory createMockFactory(Map<String, ColumnHandle> assignments, Optional<MockConnectorFactory.ApplyProjection> applyProjection)
    {
        return createMockFactory(assignments, applyProjection, ImmutableSet.of());
    }

    private MockConnectorFactory createMockFactory(Map<String, ColumnHandle> assignments, Optional<MockConnectorFactory.ApplyProjection> applyProjection, Set<ConnectorCapabilities> capabilities)
    {
        List<ColumnMetadata> metadata = assignments.entrySet().stream()
                .map(entry -> new ColumnMetadata(entry.getKey(), ((TpchColumnHandle) entry.getValue()).type()))
                .collect(toImmutableList());

        MockConnectorFactory.Builder builder = MockConnectorFactory.builder()
                .withListSchemaNames(_ -> ImmutableList.of(TEST_SCHEMA))
                .withListTables((_, schema) -> TEST_SCHEMA.equals(schema) ? ImmutableList.of(TEST_TABLE) : ImmutableList.of())
                .withGetColumns(_ -> metadata)
                .withGetTableProperties((_, tableHandle) -> {
                    MockConnectorTableHandle mockTableHandle = (MockConnectorTableHandle) tableHandle;
                    if (mockTableHandle.getTableName().getTableName().equals(TEST_TABLE)) {
                        return new ConnectorTableProperties(
                                TupleDomain.all(),
                                Optional.of(new ConnectorTablePartitioning(PARTITIONING_HANDLE, ImmutableList.of(column("col", VARCHAR)))),
                                Optional.empty(),
                                ImmutableList.of());
                    }

                    return new ConnectorTableProperties();
                });

        if (applyProjection.isPresent()) {
            builder = builder.withApplyProjection(applyProjection.get());
        }

        return builder.withCapabilities(() -> capabilities).build();
    }

    private Optional<ProjectionApplicationResult<ConnectorTableHandle>> mockApplyProjection(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            List<ConnectorExpression> projections,
            Map<String, ColumnHandle> assignments)
    {
        // Prepare new table handle
        SchemaTableName inputSchemaTableName = ((MockConnectorTableHandle) tableHandle).getTableName();
        SchemaTableName projectedTableName = new SchemaTableName(
                inputSchemaTableName.getSchemaName(),
                "projected_" + inputSchemaTableName.getTableName());

        // Prepare new column handles
        ImmutableList.Builder<ConnectorExpression> outputExpressions = ImmutableList.builder();
        ImmutableList.Builder<Assignment> outputAssignments = ImmutableList.builder();
        ImmutableList.Builder<ColumnHandle> projectedColumnsBuilder = ImmutableList.builder();

        for (ConnectorExpression projection : projections) {
            String variablePrefix;
            if (projection instanceof Variable) {
                variablePrefix = "projected_variable_";
            }
            else if (projection instanceof FieldDereference) {
                variablePrefix = "projected_dereference_";
            }
            else if (projection instanceof Call) {
                variablePrefix = "projected_call_";
            }
            else if (projection instanceof io.trino.spi.expression.Constant) {
                throw new UnsupportedOperationException("constant expression should not be pushed to the connector");
            }
            else {
                throw new UnsupportedOperationException();
            }

            String newVariableName = variablePrefix + projection.toString();
            Variable newVariable = new Variable(newVariableName, projection.getType());
            ColumnHandle newColumnHandle = new TpchColumnHandle(newVariableName, projection.getType());
            outputExpressions.add(newVariable);
            outputAssignments.add(new Assignment(newVariableName, newColumnHandle, projection.getType()));
            projectedColumnsBuilder.add(newColumnHandle);
        }

        return Optional.of(new ProjectionApplicationResult<>(
                new MockConnectorTableHandle(projectedTableName, TupleDomain.all(), Optional.of(projectedColumnsBuilder.build())),
                outputExpressions.build(),
                outputAssignments.build(),
                false));
    }

    private static PushProjectionIntoTableScan createRule(RuleTester tester)
    {
        PlannerContext plannerContext = tester.getPlannerContext();
        return new PushProjectionIntoTableScan(
                plannerContext,
                new ScalarStatsCalculator(plannerContext));
    }

    private static ColumnHandle column(String name, Type type)
    {
        return new TpchColumnHandle(name, type);
    }
}
