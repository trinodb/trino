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
package io.trino.operator.scalar;

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.aggregation.Accumulator;
import io.trino.operator.aggregation.AccumulatorCompiler;
import io.trino.operator.aggregation.AccumulatorFactory;
import io.trino.operator.scalar.PartialEvaluationAssertions.Typed;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.AggregationImplementation;
import io.trino.spi.type.FunctionType;
import io.trino.sql.gen.LambdaBytecodeGenerator;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrExpressionOptimizer;
import io.trino.sql.planner.Symbol;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.tartarus.snowball.SnowballStemmer;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.operator.scalar.PartialEvaluationAssertions.varchar;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestWordStemFunction
{
    private QueryAssertions assertions;

    @BeforeAll
    public void init()
    {
        assertions = new QueryAssertions();
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    public void testWordStem()
    {
        assertThat(assertions.function("word_stem", "''"))
                .hasType(createVarcharType(0))
                .isEqualTo("");

        assertThat(assertions.function("word_stem", "'x'"))
                .hasType(createVarcharType(1))
                .isEqualTo("x");

        assertThat(assertions.function("word_stem", "'abc'"))
                .hasType(createVarcharType(3))
                .isEqualTo("abc");

        assertThat(assertions.function("word_stem", "'generally'"))
                .hasType(createVarcharType(9))
                .isEqualTo("general");

        assertThat(assertions.function("word_stem", "'useful'"))
                .hasType(createVarcharType(6))
                .isEqualTo("use");

        assertThat(assertions.function("word_stem", "'runs'"))
                .hasType(createVarcharType(4))
                .isEqualTo("run");

        assertThat(assertions.function("word_stem", "'run'"))
                .hasType(createVarcharType(3))
                .isEqualTo("run");

        assertThat(assertions.function("word_stem", "'authorized'", "'en'"))
                .hasType(createVarcharType(10))
                .isEqualTo("author");

        assertThat(assertions.function("word_stem", "'accessories'", "'en'"))
                .hasType(createVarcharType(11))
                .isEqualTo("accessori");

        assertThat(assertions.function("word_stem", "'intensifying'", "'en'"))
                .hasType(createVarcharType(12))
                .isEqualTo("intensifi");

        assertThat(assertions.function("word_stem", "'resentment'"))
                .hasType(createVarcharType(10))
                .isEqualTo("resent");

        assertThat(assertions.function("word_stem", "'faithfulness'"))
                .hasType(createVarcharType(12))
                .isEqualTo("faith");

        assertThat(assertions.function("word_stem", "'continuerait'", "'fr'"))
                .hasType(createVarcharType(12))
                .isEqualTo("continu");

        assertThat(assertions.function("word_stem", "'torpedearon'", "'es'"))
                .hasType(createVarcharType(11))
                .isEqualTo("torped");

        assertThat(assertions.function("word_stem", "'quilomtricos'", "'pt'"))
                .hasType(createVarcharType(12))
                .isEqualTo("quilomtr");

        assertThat(assertions.function("word_stem", "'pronunziare'", "'it'"))
                .hasType(createVarcharType(11))
                .isEqualTo("pronunz");

        assertThat(assertions.function("word_stem", "'auferstnde'", "'de'"))
                .hasType(createVarcharType(10))
                .isEqualTo("auferstnd");

        assertThat(assertions.function("word_stem", "'ã'", "'pt'"))
                .hasType(createVarcharType(1))
                .isEqualTo("ã");

        assertThat(assertions.function("word_stem", "'bastão'", "'pt'"))
                .hasType(createVarcharType(6))
                .isEqualTo("bastã");

        assertTrinoExceptionThrownBy(assertions.function("word_stem", "'test'", "'xx'")::evaluate)
                .hasMessage("Unknown stemmer language: xx");
    }

    @Test
    public void testPartialEvaluationParity()
    {
        PartialEvaluationAssertions parity = new PartialEvaluationAssertions(new TestingFunctionResolution(assertions.getQueryRunner()));
        parity.assertParity("word_stem", Set.of(1), varchar("authorized"), varchar("en"));
        parity.assertMultiRowParity(
                "word_stem",
                Set.of(1),
                List.of(
                        new Typed[] {varchar("authorized"), varchar("en")},
                        new Typed[] {varchar("running"), varchar("en")},
                        new Typed[] {varchar("happiness"), varchar("en")},
                        new Typed[] {varchar("connected"), varchar("en")}));
    }

    @Test
    public void testConcurrentPerInstanceStemmerInReduceAgg()
    {
        Session session = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(TASK_CONCURRENCY, "8")
                .build();
        assertThat(assertions.query(
                session,
                """
                WITH FUNCTION stem(x varchar)
                RETURNS varchar
                RETURN word_stem(x, 'en')
                SELECT
                    g,
                    reduce_agg(
                        w,
                        0,
                        (acc, v) -> acc + length(stem(v)),
                        (a, b) -> a + b)
                FROM (
                    SELECT
                        n % 8 AS g,
                        CASE (n / 8) % 4
                            WHEN 0 THEN 'authorized'
                            WHEN 1 THEN 'running'
                            WHEN 2 THEN 'connections'
                            ELSE 'happiness'
                        END AS w
                    FROM UNNEST(sequence(0, 3999)) AS t(n)
                )
                GROUP BY g
                """))
                .matches(
                        """
                        VALUES
                            (BIGINT '0', BIGINT '2625'),
                            (BIGINT '1', BIGINT '2625'),
                            (BIGINT '2', BIGINT '2625'),
                            (BIGINT '3', BIGINT '2625'),
                            (BIGINT '4', BIGINT '2625'),
                            (BIGINT '5', BIGINT '2625'),
                            (BIGINT '6', BIGINT '2625'),
                            (BIGINT '7', BIGINT '2625')
                        """);
    }

    @Test
    public void testAccumulatorsGetDistinctStemmerInstances()
            throws Exception
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(assertions.getQueryRunner());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());

        ResolvedFunction wordStem = functions.resolveFunction("word_stem", fromTypes(VARCHAR, createVarcharType(2)));
        ResolvedFunction length = functions.resolveFunction("length", fromTypes(VARCHAR));
        ResolvedFunction add = functions.resolveOperator(ADD, List.of(BIGINT, BIGINT));
        ResolvedFunction reduceAgg = functions.resolveFunction(
                "reduce_agg",
                fromTypes(
                        VARCHAR,
                        BIGINT,
                        new FunctionType(List.of(BIGINT, VARCHAR), BIGINT),
                        new FunctionType(List.of(BIGINT, BIGINT), BIGINT)));

        Symbol acc = new Symbol(BIGINT, "acc");
        Symbol value = new Symbol(VARCHAR, "v");
        Expression rawWordStem = new Call(wordStem, List.of(value.toSymbolReference(), new Constant(createVarcharType(2), utf8Slice("en"))));
        Expression optimizedWordStem = optimizer.process(rawWordStem, testSession(), emptySymbolAllocator(), ImmutableMap.of()).orElseThrow();
        assertThat(optimizedWordStem).isInstanceOfSatisfying(Call.class, call ->
                assertThat(call.function().partialApplication()).isPresent());

        Lambda inputLambda = new Lambda(
                List.of(acc, value),
                new Call(add, List.of(acc.toSymbolReference(), new Call(length, List.of(optimizedWordStem)))));
        Lambda combineLambda = new Lambda(
                List.of(new Symbol(BIGINT, "a"), new Symbol(BIGINT, "b")),
                new Call(add, List.of(new Reference(BIGINT, "a"), new Reference(BIGINT, "b"))));

        AggregationImplementation implementation = functions.getPlannerContext().getFunctionManager().getAggregationImplementation(reduceAgg);
        Class<? extends Supplier<Object>> inputProviderClass = LambdaBytecodeGenerator.compileLambdaProvider(
                inputLambda,
                functions.getPlannerContext().getFunctionManager(),
                functions.getMetadata(),
                functions.getPlannerContext().getTypeManager(),
                SQL_STANDARD,
                implementation.getLambdaInterfaces().get(0));
        Class<? extends Supplier<Object>> combineProviderClass = LambdaBytecodeGenerator.compileLambdaProvider(
                combineLambda,
                functions.getPlannerContext().getFunctionManager(),
                functions.getMetadata(),
                functions.getPlannerContext().getTypeManager(),
                SQL_STANDARD,
                implementation.getLambdaInterfaces().get(1));

        Supplier<Object> inputProvider = inputProviderClass.getConstructor(ConnectorSession.class).newInstance(SESSION);
        Supplier<Object> combineProvider = combineProviderClass.getConstructor(ConnectorSession.class).newInstance(SESSION);

        AccumulatorFactory factory = AccumulatorCompiler.generateAccumulatorFactory(
                reduceAgg.signature(),
                implementation,
                reduceAgg.functionNullability(),
                true);

        Accumulator first = factory.createAccumulator(List.of(inputProvider, combineProvider));
        Accumulator second = factory.createAccumulator(List.of(inputProvider, combineProvider));
        Accumulator copied = first.copy();

        SnowballStemmer firstStemmer = extractStemmer(first);
        SnowballStemmer secondStemmer = extractStemmer(second);
        SnowballStemmer copiedStemmer = extractStemmer(copied);

        assertThat(firstStemmer).isNotSameAs(secondStemmer);
        assertThat(firstStemmer).isNotSameAs(copiedStemmer);
        assertThat(secondStemmer).isNotSameAs(copiedStemmer);
    }

    private static SnowballStemmer extractStemmer(Accumulator accumulator)
            throws Exception
    {
        Field lambdaField = accumulator.getClass().getDeclaredField("lambda_0");
        lambdaField.setAccessible(true);
        Object lambda = lambdaField.get(accumulator);

        // Lambda proxy captures the LambdaProvider instance (which holds __cachedInstance0 = ConstantWordStem)
        for (Field capturedField : lambda.getClass().getDeclaredFields()) {
            capturedField.setAccessible(true);
            Object captured = capturedField.get(lambda);
            if (captured == null) {
                continue;
            }
            for (Field cachedField : captured.getClass().getDeclaredFields()) {
                if (cachedField.getName().startsWith("__cachedInstance")) {
                    cachedField.setAccessible(true);
                    Object instance = cachedField.get(captured);
                    if (instance instanceof WordStemFunction.ConstantLanguage constantLanguage) {
                        Field stemmerField = WordStemFunction.ConstantLanguage.class.getDeclaredField("stemmer");
                        stemmerField.setAccessible(true);
                        return (SnowballStemmer) stemmerField.get(constantLanguage);
                    }
                }
            }
        }
        throw new AssertionError("No ConstantLanguage instance found on accumulator lambda");
    }
}
