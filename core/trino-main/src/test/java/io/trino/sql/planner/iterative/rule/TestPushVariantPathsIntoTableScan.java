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
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorFactory.ApplyProjection;
import io.trino.cost.ScalarStatsCalculator;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.plugin.tpch.TpchColumnHandle;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Logical;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.assertions.PlanMatchPattern;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.iterative.rule.test.RuleAssert;
import io.trino.sql.planner.iterative.rule.test.RuleTester;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SystemSessionProperties.COMPLEX_EXPRESSION_PUSHDOWN;
import static io.trino.operator.scalar.ArrayTransformFunction.ARRAY_TRANSFORM_NAME;
import static io.trino.spi.expression.StandardFunctions.SUBSCRIPT_FUNCTION_NAME;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.SUBSCRIPT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.variant.VariantExpressionTesting.field;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.iterative.rule.PushVariantPathsIntoTableScan.inlineCaptures;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.util.function.Function.identity;

public class TestPushVariantPathsIntoTableScan
{
    private static final SchemaTableName TABLE = new SchemaTableName("test_schema", "test_table");
    private static final Session SESSION = testSessionBuilder().setCatalog(TEST_CATALOG_NAME).setSchema(TABLE.getSchemaName()).build();
    private static final ArrayType BIGINT_ARRAY = new ArrayType(BIGINT);
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction DIVIDE_BIGINT = FUNCTIONS.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT));
    private static final ResolvedFunction VARIANT_ELEMENT = FUNCTIONS.resolveOperator(SUBSCRIPT, ImmutableList.of(VARIANT, BIGINT));
    private static final ResolvedFunction BIGINT_ELEMENT = FUNCTIONS.resolveOperator(SUBSCRIPT, ImmutableList.of(BIGINT_ARRAY, BIGINT));
    private static final ResolvedFunction TRANSFORM_BIGINT = FUNCTIONS.resolveFunction(ARRAY_TRANSFORM_NAME, fromTypes(BIGINT_ARRAY, new FunctionType(ImmutableList.of(BIGINT), BIGINT)));

    private static final Symbol FIELDS_USED = new Symbol(VARIANT, "fields_used");
    private static final Symbol WHOLE_USED = new Symbol(VARIANT, "whole_used");
    private static final Symbol NUMBER = new Symbol(BIGINT, "number");
    private static final Symbol CAPTURE = new Symbol(VARIANT, "capture");
    private static final Symbol NUMBERS = new Symbol(BIGINT_ARRAY, "numbers");

    private static final List<Symbol> COLUMNS = ImmutableList.of(FIELDS_USED, WHOLE_USED, NUMBER, NUMBERS);

    @Test
    public void testPushVariantPaths()
    {
        Expression nestedLambda = transform(new Symbol(BIGINT, "x"), call(
                BIGINT_ELEMENT,
                transform(new Symbol(BIGINT, "y"), new Cast(field(FIELDS_USED.toSymbolReference(), "d"), BIGINT)),
                bigint(1)));
        Assignments projections = Assignments.builder()
                .put(new Symbol(VARIANT, "element"), call(VARIANT_ELEMENT, field(field(FIELDS_USED.toSymbolReference(), "a"), "c"), bigint(1)))
                .put(new Symbol(BIGINT_ARRAY, "nested_lambda"), nestedLambda)
                .put(new Symbol(BIGINT_ARRAY, "captured_field"), call(
                        TRANSFORM_BIGINT,
                        NUMBERS.toSymbolReference(),
                        new Bind(
                                ImmutableList.of(field(FIELDS_USED.toSymbolReference(), "e")),
                                new Lambda(ImmutableList.of(CAPTURE, new Symbol(BIGINT, "x")), new Cast(CAPTURE.toSymbolReference(), BIGINT)))))
                .put(new Symbol(VARIANT, "field"), field(WHOLE_USED.toSymbolReference(), "a"))
                .build();
        Expression predicate = new Logical(Logical.Operator.AND, ImmutableList.of(
                comparison(EQUAL, new Cast(field(FIELDS_USED.toSymbolReference(), "b"), BIGINT), bigint(5)),
                comparison(EQUAL, new Cast(WHOLE_USED.toSymbolReference(), BIGINT), bigint(5)),
                // This fails for rows that the first condition may remove
                comparison(EQUAL, call(DIVIDE_BIGINT, bigint(1), NUMBER.toSymbolReference()), bigint(1))));
        Assignments projectionsWithPredicate = Assignments.builder()
                .putAll(projections)
                .put(new Symbol(BOOLEAN, "predicate"), predicate)
                .build();

        Variable fieldsUsed = new Variable(FIELDS_USED.name(), VARIANT);
        List<ConnectorExpression> offered = ImmutableList.of(
                connectorField(connectorField(fieldsUsed, "a"), "c"),
                connectorField(fieldsUsed, "d"),
                connectorField(fieldsUsed, "e"),
                connectorField(fieldsUsed, "b"),
                new Variable(WHOLE_USED.name(), VARIANT),
                new Variable(NUMBER.name(), BIGINT),
                new Variable(NUMBERS.name(), BIGINT_ARRAY));

        MockConnectorFactory factory = createFactory((_, tableHandle, connectorProjections, _) -> {
            assertEqualsIgnoreOrder(connectorProjections, offered);
            return Optional.of(new ProjectionApplicationResult<>(
                    tableHandle,
                    connectorProjections.stream()
                            .map(TestPushVariantPathsIntoTableScan::overProjectedColumn)
                            .collect(toImmutableList()),
                    COLUMNS.stream()
                            .map(column -> new Assignment(projectedName(column.name()), projectedColumn(column), column.type()))
                            .collect(toImmutableList()),
                    false));
        });
        try (RuleTester ruleTester = RuleTester.builder().withDefaultCatalogConnectorFactory(factory).build()) {
            PlanMatchPattern filterMatches = node(FilterNode.class, node(TableScanNode.class))
                    .with(FilterNode.class, filter -> withOriginalColumns(filter.getPredicate(), filter.getSource()).equals(predicate));
            assertRule(ruleTester, (p, scan) -> p.project(desugar(projections), p.filter(predicate, scan)))
                    .matches(node(ProjectNode.class, filterMatches)
                            .with(ProjectNode.class, project -> hasProjections(project, projections)));
            assertRule(ruleTester, (p, scan) -> p.project(desugar(projections), p.project(Assignments.identity(COLUMNS), p.filter(predicate, scan))))
                    .matches(node(ProjectNode.class, filterMatches)
                            .with(ProjectNode.class, project -> hasProjections(project, projections)));
            assertRule(ruleTester, (p, scan) -> p.project(desugar(projectionsWithPredicate), scan))
                    .matches(node(ProjectNode.class, node(TableScanNode.class))
                            .with(ProjectNode.class, project -> hasProjections(project, projectionsWithPredicate)));
        }
    }

    @Test
    public void testDoesNotFireWithoutVariantPaths()
    {
        MockConnectorFactory factory = createFactory((_, _, projections, _) -> {
            throw new AssertionError("Unexpected projections: " + projections);
        });
        try (RuleTester ruleTester = RuleTester.builder().withDefaultCatalogConnectorFactory(factory).build()) {
            Assignments field = Assignments.of(new Symbol(VARIANT, "field"), field(WHOLE_USED.toSymbolReference(), "a"));
            assertRule(ruleTester, (p, scan) -> p.project(field, p.filter(comparison(EQUAL, new Cast(WHOLE_USED.toSymbolReference(), BIGINT), bigint(5)), scan)))
                    .doesNotFire();
            assertRule(ruleTester, (p, scan) -> p.project(Assignments.of(new Symbol(BIGINT, "sum"), NUMBER.toSymbolReference()), scan))
                    .doesNotFire();
            Session disabled = Session.builder(SESSION).setSystemProperty(COMPLEX_EXPRESSION_PUSHDOWN, "false").build();
            assertRule(ruleTester, disabled, (p, scan) -> p.project(field, scan))
                    .doesNotFire();
        }
    }

    @Test
    public void testDoesNotFireIfConnectorRejectsOrEvaluatesFields()
    {
        // A field that is a column of the connector would be evaluated for the rows that the filter removes
        ApplyProjection evaluateFields = (_, tableHandle, _, _) -> Optional.of(new ProjectionApplicationResult<>(
                tableHandle,
                ImmutableList.of(new Variable("evaluated", VARIANT)),
                ImmutableList.of(new Assignment("evaluated", new TpchColumnHandle("evaluated", VARIANT), VARIANT)),
                false));
        for (ApplyProjection applyProjection : ImmutableList.<ApplyProjection>of((_, _, _, _) -> Optional.empty(), evaluateFields)) {
            try (RuleTester ruleTester = RuleTester.builder().withDefaultCatalogConnectorFactory(createFactory(applyProjection)).build()) {
                assertRule(ruleTester, (p, scan) -> p.project(Assignments.of(new Symbol(VARIANT, "field"), field(FIELDS_USED.toSymbolReference(), "a")), scan))
                        .doesNotFire();
            }
        }
    }

    private static RuleAssert assertRule(RuleTester ruleTester, BiFunction<PlanBuilder, TableScanNode, PlanNode> plan)
    {
        return assertRule(ruleTester, SESSION, plan);
    }

    private static RuleAssert assertRule(RuleTester ruleTester, Session session, BiFunction<PlanBuilder, TableScanNode, PlanNode> plan)
    {
        PlannerContext plannerContext = ruleTester.getPlannerContext();
        return ruleTester.assertThat(new PushVariantPathsIntoTableScan(plannerContext, new ScalarStatsCalculator(plannerContext)))
                .withSession(session)
                .on(p -> plan.apply(p, p.tableScan(
                        ruleTester.getCurrentCatalogTableHandle(TABLE.getSchemaName(), TABLE.getTableName()),
                        COLUMNS,
                        COLUMNS.stream()
                                .collect(toImmutableMap(identity(), column -> new TpchColumnHandle(column.name(), column.type()))))));
    }

    /// Makes lambdas capture the columns, like the planner does.
    private static Assignments desugar(Assignments projections)
    {
        SymbolAllocator symbolAllocator = new SymbolAllocator(COLUMNS);
        return projections.rewrite(expression -> LambdaCaptureDesugaringRewriter.rewrite(expression, symbolAllocator));
    }

    private static boolean hasProjections(ProjectNode project, Assignments expected)
    {
        PlanNode source = project.getSource() instanceof FilterNode filter ? filter.getSource() : project.getSource();
        return project.getAssignments().rewrite(expression -> withOriginalColumns(expression, source)).equals(expected);
    }

    /// Replaces the projected columns with the original ones, which must recover the original expression.
    private static Expression withOriginalColumns(Expression expression, PlanNode tableScan)
    {
        Map<ColumnHandle, Symbol> originalColumns = COLUMNS.stream()
                .collect(toImmutableMap(TestPushVariantPathsIntoTableScan::projectedColumn, identity()));
        Map<Symbol, ColumnHandle> columns = ((TableScanNode) tableScan).getAssignments();
        return inlineSymbols(symbol -> originalColumns.get(columns.get(symbol)).toSymbolReference(), inlineCaptures(expression));
    }

    private static MockConnectorFactory createFactory(ApplyProjection applyProjection)
    {
        return MockConnectorFactory.builder()
                .withListSchemaNames(_ -> ImmutableList.of(TABLE.getSchemaName()))
                .withListTables((_, _) -> ImmutableList.of(TABLE.getTableName()))
                .withApplyProjection(applyProjection)
                .build();
    }

    private static ConnectorExpression overProjectedColumn(ConnectorExpression projection)
    {
        if (projection instanceof Variable variable) {
            return new Variable(projectedName(variable.getName()), variable.getType());
        }
        Call call = (Call) projection;
        return new Call(call.getType(), call.getFunctionName(), ImmutableList.of(overProjectedColumn(call.getArguments().getFirst()), call.getArguments().get(1)));
    }

    private static ColumnHandle projectedColumn(Symbol column)
    {
        return new TpchColumnHandle(projectedName(column.name()), column.type());
    }

    private static String projectedName(String column)
    {
        return "projected_" + column;
    }

    private static ConnectorExpression connectorField(ConnectorExpression variant, String name)
    {
        return new Call(
                VARIANT,
                SUBSCRIPT_FUNCTION_NAME,
                ImmutableList.of(variant, new io.trino.spi.expression.Constant(utf8Slice(name), VARCHAR)));
    }

    private static Expression transform(Symbol argument, Expression body)
    {
        return call(TRANSFORM_BIGINT, NUMBERS.toSymbolReference(), new Lambda(ImmutableList.of(argument), body));
    }

    private static Constant bigint(long value)
    {
        return new Constant(BIGINT, value);
    }
}
