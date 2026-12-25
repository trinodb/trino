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
import com.google.common.collect.Maps;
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
import io.trino.spi.expression.FunctionName;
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
import io.trino.sql.planner.iterative.rule.test.RuleAssert;
import io.trino.sql.planner.iterative.rule.test.RuleTester;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.operator.scalar.ArrayTransformFunction.ARRAY_TRANSFORM_NAME;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.SUBSCRIPT;
import static io.trino.spi.type.BigintType.BIGINT;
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
    private static final ResolvedFunction TRANSFORM_BIGINT = FUNCTIONS.resolveFunction(ARRAY_TRANSFORM_NAME, fromTypes(BIGINT_ARRAY, new FunctionType(ImmutableList.of(BIGINT), BIGINT)));

    private static final Symbol FIELDS_USED = new Symbol(VARIANT, "fields_used");
    private static final Symbol WHOLE_USED = new Symbol(VARIANT, "whole_used");
    private static final Symbol NUMBER = new Symbol(BIGINT, "number");
    private static final Symbol CAPTURE = new Symbol(VARIANT, "capture");
    private static final Symbol NUMBERS = new Symbol(BIGINT_ARRAY, "numbers");

    @Test
    public void testPushVariantPaths()
    {
        Assignments projections = Assignments.builder()
                .put(new Symbol(VARIANT, "element"), call(VARIANT_ELEMENT, field(field(FIELDS_USED.toSymbolReference(), "a"), "c"), bigint(1)))
                .put(new Symbol(BIGINT_ARRAY, "lambda"), call(
                        TRANSFORM_BIGINT,
                        NUMBERS.toSymbolReference(),
                        new Bind(
                                ImmutableList.of(FIELDS_USED.toSymbolReference()),
                                new Lambda(ImmutableList.of(CAPTURE, new Symbol(BIGINT, "x")), new Cast(field(CAPTURE.toSymbolReference(), "d"), BIGINT)))))
                .put(new Symbol(VARIANT, "field"), field(WHOLE_USED.toSymbolReference(), "a"))
                .build();
        Expression predicate = new Logical(Logical.Operator.AND, ImmutableList.of(
                comparison(EQUAL, new Cast(field(FIELDS_USED.toSymbolReference(), "b"), BIGINT), bigint(5)),
                comparison(EQUAL, new Cast(WHOLE_USED.toSymbolReference(), BIGINT), bigint(5)),
                // This fails for rows that the first condition may remove
                comparison(EQUAL, call(DIVIDE_BIGINT, bigint(1), NUMBER.toSymbolReference()), bigint(1))));

        Variable fieldsUsed = new Variable(FIELDS_USED.name(), VARIANT);
        Map<ConnectorExpression, Expression> offered = ImmutableMap.<ConnectorExpression, Expression>builder()
                .put(connectorField(connectorField(fieldsUsed, "a"), "c"), field(field(FIELDS_USED.toSymbolReference(), "a"), "c"))
                .put(connectorField(fieldsUsed, "d"), field(FIELDS_USED.toSymbolReference(), "d"))
                .put(connectorField(fieldsUsed, "b"), field(FIELDS_USED.toSymbolReference(), "b"))
                .put(new Variable(WHOLE_USED.name(), VARIANT), WHOLE_USED.toSymbolReference())
                .put(new Variable(NUMBER.name(), BIGINT), NUMBER.toSymbolReference())
                .put(new Variable(NUMBERS.name(), BIGINT_ARRAY), NUMBERS.toSymbolReference())
                .buildOrThrow();
        Map<ColumnHandle, Expression> projectedColumns = offered.entrySet().stream()
                .collect(toImmutableMap(entry -> projectedColumn(entry.getKey()), Map.Entry::getValue));

        MockConnectorFactory factory = createFactory((_, tableHandle, connectorProjections, _) -> {
            assertEqualsIgnoreOrder(connectorProjections, offered.keySet());
            return Optional.of(new ProjectionApplicationResult<>(
                    tableHandle,
                    connectorProjections.stream()
                            .map(projection -> new Variable("projected_" + projection, projection.getType()))
                            .collect(toImmutableList()),
                    connectorProjections.stream()
                            .map(projection -> new Assignment("projected_" + projection, projectedColumn(projection), projection.getType()))
                            .collect(toImmutableList()),
                    false));
        });
        try (RuleTester ruleTester = RuleTester.builder().withDefaultCatalogConnectorFactory(factory).build()) {
            assertRule(ruleTester, projections, predicate)
                    .matches(node(ProjectNode.class, node(FilterNode.class, node(TableScanNode.class)))
                            .with(ProjectNode.class, project -> {
                                FilterNode filter = (FilterNode) project.getSource();
                                Map<Symbol, ColumnHandle> columns = ((TableScanNode) filter.getSource()).getAssignments();
                                // Expanding the projected columns must recover the original expressions, except that the lambda captures the field
                                Map<Symbol, Expression> expansions = ImmutableMap.copyOf(Maps.transformValues(columns, projectedColumns::get));
                                return inlineSymbols(expansions, filter.getPredicate()).equals(predicate) &&
                                        project.getAssignments().rewrite(expression -> inlineSymbols(expansions, inlineCaptures(expression))).equals(projections.rewrite(PushVariantPathsIntoTableScan::inlineCaptures));
                            }));
        }
    }

    @Test
    public void testDoesNotFireWithoutVariantPaths()
    {
        MockConnectorFactory factory = createFactory((_, _, projections, _) -> {
            throw new AssertionError("Unexpected projections: " + projections);
        });
        try (RuleTester ruleTester = RuleTester.builder().withDefaultCatalogConnectorFactory(factory).build()) {
            assertRule(
                    ruleTester,
                    Assignments.of(new Symbol(VARIANT, "field"), field(WHOLE_USED.toSymbolReference(), "a")),
                    comparison(EQUAL, new Cast(WHOLE_USED.toSymbolReference(), BIGINT), bigint(5)))
                    .doesNotFire();
        }
    }

    private static RuleAssert assertRule(RuleTester ruleTester, Assignments projections, Expression predicate)
    {
        Map<Symbol, ColumnHandle> columns = Stream.of(FIELDS_USED, WHOLE_USED, NUMBER, NUMBERS)
                .collect(toImmutableMap(identity(), symbol -> new TpchColumnHandle(symbol.name(), symbol.type())));
        PlannerContext plannerContext = ruleTester.getPlannerContext();
        return ruleTester.assertThat(new PushVariantPathsIntoTableScan(plannerContext, new ScalarStatsCalculator(plannerContext)))
                .withSession(SESSION)
                .on(p -> p.project(
                        projections,
                        p.filter(
                                predicate,
                                p.tableScan(
                                        ruleTester.getCurrentCatalogTableHandle(TABLE.getSchemaName(), TABLE.getTableName()),
                                        ImmutableList.copyOf(columns.keySet()),
                                        columns))));
    }

    private static MockConnectorFactory createFactory(ApplyProjection applyProjection)
    {
        return MockConnectorFactory.builder()
                .withListSchemaNames(_ -> ImmutableList.of(TABLE.getSchemaName()))
                .withListTables((_, _) -> ImmutableList.of(TABLE.getTableName()))
                .withApplyProjection(applyProjection)
                .build();
    }

    private static ColumnHandle projectedColumn(ConnectorExpression projection)
    {
        return new TpchColumnHandle("projected_" + projection, projection.getType());
    }

    private static ConnectorExpression connectorField(ConnectorExpression variant, String name)
    {
        return new Call(
                VARIANT,
                new FunctionName("$operator$subscript"),
                ImmutableList.of(variant, new io.trino.spi.expression.Constant(utf8Slice(name), VARCHAR)));
    }

    private static Constant bigint(long value)
    {
        return new Constant(BIGINT, value);
    }
}
