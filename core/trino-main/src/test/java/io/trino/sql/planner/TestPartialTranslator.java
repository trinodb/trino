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

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.RowType;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.NodeRef;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.SensitiveExpression;
import io.trino.transaction.TransactionId;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.operator.scalar.ArrayTransformFunction.ARRAY_TRANSFORM_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.IrExpressions.between;
import static io.trino.sql.ir.IrExpressions.nullIf;
import static io.trino.sql.planner.ConnectorExpressionTranslator.translate;
import static io.trino.sql.planner.PartialTranslator.extractPartialTranslations;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPartialTranslator
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction ADD_INTEGER = FUNCTIONS.resolveOperator(OperatorType.ADD, ImmutableList.of(INTEGER, INTEGER));
    private static final ArrayType BIGINT_ARRAY = new ArrayType(BIGINT);
    private static final FunctionType BIGINT_TO_BIGINT = new FunctionType(ImmutableList.of(BIGINT), BIGINT);
    private static final ResolvedFunction ADD_BIGINT = FUNCTIONS.resolveOperator(OperatorType.ADD, ImmutableList.of(BIGINT, BIGINT));
    private static final ResolvedFunction TRANSFORM_BIGINT = FUNCTIONS.resolveFunction(ARRAY_TRANSFORM_NAME, fromTypes(BIGINT_ARRAY, BIGINT_TO_BIGINT));

    private static final Session TEST_SESSION = testSessionBuilder()
            .setTransactionId(TransactionId.create())
            .build();

    @Test
    public void testPartialTranslator()
    {
        Expression rowSymbolReference = new Reference(RowType.anonymousRow(INTEGER, INTEGER), "row_symbol_1");
        Expression dereferenceExpression1 = new FieldReference(rowSymbolReference, 0);
        Expression dereferenceExpression2 = new FieldReference(rowSymbolReference, 1);
        Expression stringLiteral = new Constant(VARCHAR, Slices.utf8Slice("abcd"));
        Expression symbolReference1 = new Reference(INTEGER, "double_symbol_1");

        assertFullTranslation(symbolReference1);
        assertFullTranslation(dereferenceExpression1);
        assertFullTranslation(stringLiteral);
        assertFullTranslation(new Call(ADD_INTEGER, ImmutableList.of(symbolReference1, dereferenceExpression1)));

        Expression functionCallExpression = new Call(
                PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "concat", ImmutableList.of(VARCHAR, VARCHAR)),
                ImmutableList.of(stringLiteral, new Cast(dereferenceExpression2, VARCHAR)));
        assertFullTranslation(functionCallExpression);
    }

    @Test
    public void testTranslatesLambdaCallAsSingleExpression()
    {
        Symbol argument = new Symbol(BIGINT, "x");
        Expression transform = new Call(
                TRANSFORM_BIGINT,
                ImmutableList.of(
                        new Reference(BIGINT_ARRAY, "array_symbol"),
                        new Lambda(
                                ImmutableList.of(argument),
                                new Call(ADD_BIGINT, ImmutableList.of(argument.toSymbolReference(), new Constant(BIGINT, 1L))))));

        assertFullTranslation(transform);
    }

    @Test
    public void testDoesNotExtractPartialTranslationsFromLambdaBody()
    {
        Symbol argument = new Symbol(BIGINT, "x");
        Expression lambda = new Lambda(
                ImmutableList.of(argument),
                new Call(ADD_BIGINT, ImmutableList.of(argument.toSymbolReference(), new Reference(BIGINT, "capture"))));

        assertThat(extractPartialTranslations(lambda, TEST_SESSION)).isEmpty();
    }

    @Test
    public void testDoesNotExtractPartialTranslationsFromBind()
    {
        Symbol capture = new Symbol(BIGINT, "capture");
        Symbol captureArgument = new Symbol(BIGINT, "capture_0");
        Symbol argument = new Symbol(BIGINT, "x");
        Expression bind = new Bind(
                ImmutableList.of(capture.toSymbolReference()),
                new Lambda(
                        ImmutableList.of(captureArgument, argument),
                        new Call(ADD_BIGINT, ImmutableList.of(argument.toSymbolReference(), captureArgument.toSymbolReference()))));

        assertThat(extractPartialTranslations(bind, TEST_SESSION)).isEmpty();
    }

    @Test
    public void testDoesNotExtractPartialTranslationsFromLetBody()
    {
        Symbol local = new Symbol(BIGINT, "let");
        Expression value = new FieldReference(new Reference(RowType.anonymousRow(BIGINT), "row"), 0);
        Expression let = new Let(local, value, local.toSymbolReference());

        assertThat(extractPartialTranslations(let, TEST_SESSION))
                .containsExactly(Map.entry(NodeRef.of(value), translate(TEST_SESSION, value).orElseThrow()));
    }

    @Test
    public void testExtractsIndependentExpressionsFromLetBody()
    {
        Symbol local = new Symbol(BIGINT, "let");
        Expression value = new FieldReference(new Reference(RowType.anonymousRow(BIGINT), "row"), 0);
        Expression independent = new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "other"), new Constant(BIGINT, 1L)));
        Expression let = new Let(local, value, new Call(ADD_BIGINT, ImmutableList.of(local.toSymbolReference(), independent)));

        assertThat(extractPartialTranslations(let, TEST_SESSION))
                .containsOnly(
                        Map.entry(NodeRef.of(value), translate(TEST_SESSION, value).orElseThrow()),
                        Map.entry(NodeRef.of(independent), translate(TEST_SESSION, independent).orElseThrow()));
    }

    @Test
    public void testNestedLetScopes()
    {
        Symbol outer = new Symbol(BIGINT, "outer");
        Symbol inner = new Symbol(BIGINT, "inner");
        Expression value = new FieldReference(new Reference(RowType.anonymousRow(BIGINT), "row"), 0);

        // A nested binding in the body can depend on the enclosing binding.
        Expression nestedBody = new Let(outer, value, new Let(inner, outer.toSymbolReference(), inner.toSymbolReference()));
        assertThat(extractPartialTranslations(nestedBody, TEST_SESSION))
                .containsExactly(Map.entry(NodeRef.of(value), translate(TEST_SESSION, value).orElseThrow()));

        // A nested binding in the value still allows extracting its own value.
        Expression nestedValue = new Let(outer, new Let(inner, value, inner.toSymbolReference()), outer.toSymbolReference());
        assertThat(extractPartialTranslations(nestedValue, TEST_SESSION))
                .containsExactly(Map.entry(NodeRef.of(value), translate(TEST_SESSION, value).orElseThrow()));
    }

    @Test
    public void testTranslatesLetAsSingleExpression()
    {
        Expression value = new FieldReference(new Reference(RowType.anonymousRow(BIGINT), "row"), 0);
        Expression between = between(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), new SymbolAllocator(ImmutableList.of()), value, new Constant(BIGINT, 1L), new Constant(BIGINT, 10L));
        assertThat(between).isInstanceOf(Let.class);
        assertFullTranslation(between);

        Expression nullIf = nullIf(PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getTypeManager(), getCharVarcharCoercion(TEST_SESSION), new SymbolAllocator(ImmutableList.of()), value, new Constant(BIGINT, 1L));
        assertThat(nullIf).isInstanceOf(Let.class);
        assertFullTranslation(nullIf);
    }

    @Test
    public void testTranslatesOnlyInputsOfSensitiveExpression()
    {
        Expression field = new FieldReference(new Reference(RowType.anonymousRow(BIGINT, BIGINT), "row"), 1);
        Expression column = new Reference(BIGINT, "column");
        Expression policy = new Call(ADD_BIGINT, ImmutableList.of(new Call(ADD_BIGINT, ImmutableList.of(field, new Constant(BIGINT, 1L))), column));
        assertFullTranslation(policy);

        assertThat(extractPartialTranslations(new Cast(new SensitiveExpression(policy), VARCHAR), TEST_SESSION))
                .containsOnly(
                        Map.entry(NodeRef.of(field), translate(TEST_SESSION, field).orElseThrow()),
                        Map.entry(NodeRef.of(column), translate(TEST_SESSION, column).orElseThrow()));
    }

    @Test
    public void testDoesNotTranslateLocalSymbolsOfSensitiveExpression()
    {
        Symbol captureArgument = new Symbol(BIGINT, "capture_0");
        Symbol argument = new Symbol(BIGINT, "x");
        Expression array = new Reference(BIGINT_ARRAY, "array");
        Expression capture = new Reference(BIGINT, "capture");
        Lambda function = new Lambda(
                ImmutableList.of(captureArgument, argument),
                new Call(ADD_BIGINT, ImmutableList.of(argument.toSymbolReference(), captureArgument.toSymbolReference())));
        assertThat(extractPartialTranslations(new SensitiveExpression(new Call(TRANSFORM_BIGINT, ImmutableList.of(array, new Bind(ImmutableList.of(capture), function)))), TEST_SESSION))
                .containsOnly(
                        Map.entry(NodeRef.of(array), translate(TEST_SESSION, array).orElseThrow()),
                        Map.entry(NodeRef.of(capture), translate(TEST_SESSION, capture).orElseThrow()));

        Symbol local = new Symbol(BIGINT, "let");
        Expression value = new FieldReference(new Reference(RowType.anonymousRow(BIGINT), "row"), 0);
        assertThat(extractPartialTranslations(new SensitiveExpression(new Let(local, value, local.toSymbolReference())), TEST_SESSION))
                .containsExactly(Map.entry(NodeRef.of(value), translate(TEST_SESSION, value).orElseThrow()));
        assertThat(extractPartialTranslations(new Let(local, value, new SensitiveExpression(local.toSymbolReference())), TEST_SESSION))
                .containsExactly(Map.entry(NodeRef.of(value), translate(TEST_SESSION, value).orElseThrow()));
    }

    private void assertFullTranslation(Expression expression)
    {
        Map<NodeRef<Expression>, ConnectorExpression> translation = extractPartialTranslations(expression, TEST_SESSION);
        assertThat(getOnlyElement(translation.keySet())).isEqualTo(NodeRef.of(expression));
        assertThat(getOnlyElement(translation.values())).isEqualTo(translate(TEST_SESSION, expression).get());
    }
}
