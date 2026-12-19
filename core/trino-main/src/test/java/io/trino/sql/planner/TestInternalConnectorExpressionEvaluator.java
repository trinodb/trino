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

import io.airlift.slice.Slice;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.scalar.JoniRegexp;
import io.trino.spi.connector.ConnectorExpressionEvaluator.EvaluationResult;
import io.trino.spi.connector.ConnectorExpressionEvaluator.Prepared;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.FunctionName;
import io.trino.spi.expression.Lambda;
import io.trino.spi.expression.Variable;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.StandardTypes;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static org.assertj.core.api.Assertions.assertThat;

public class TestInternalConnectorExpressionEvaluator
{
    private static final AtomicInteger PARTIAL_EVALUATIONS = new AtomicInteger();

    @Test
    void testPreparePartiallyEvaluatesRegexpInsideLambda()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .scalars(CountingMatchFunction.class)
                        .build());
        InternalConnectorExpressionEvaluator evaluator = new InternalConnectorExpressionEvaluator(functions.getPlannerContext());

        // any_match(split(p, ','), x -> counting_match(x, '^z$'))
        ConnectorExpression countingPredicate = anyMatchSplit(
                "counting_match",
                new Constant(utf8Slice("^z$"), createVarcharType(3)));

        PARTIAL_EVALUATIONS.set(0);
        Prepared prepared = evaluator.prepare(TEST_SESSION.toConnectorSession(), countingPredicate);
        assertThat(prepared.getArguments()).containsExactly("p");
        // Constant pattern is folded once during prepare
        assertThat(PARTIAL_EVALUATIONS.get()).isEqualTo(1);

        PARTIAL_EVALUATIONS.set(0);
        assertThat(prepared.tryEvaluate(Map.of("p", NullableValue.of(VARCHAR, utf8Slice("a,b,c,d,e,f,z")))))
                .isEqualTo(new EvaluationResult.Value(true));
        // Across 7 split tokens, state is rebuilt once for the partition evaluation rather than once per token
        assertThat(PARTIAL_EVALUATIONS.get()).isEqualTo(1);

        assertThat(prepared.tryEvaluate(Map.of("p", NullableValue.of(VARCHAR, utf8Slice("a,b,c")))))
                .isEqualTo(new EvaluationResult.Value(false));

        // Real regexp_like inside lambda with valid and invalid constant patterns
        Prepared validRegexp = evaluator.prepare(
                TEST_SESSION.toConnectorSession(),
                anyMatchSplit("regexp_like", new Constant(utf8Slice("^z$"), createVarcharType(3))));
        assertThat(validRegexp.tryEvaluate(Map.of("p", NullableValue.of(VARCHAR, utf8Slice("a,b,z")))))
                .isEqualTo(new EvaluationResult.Value(true));
        assertThat(validRegexp.tryEvaluate(Map.of("p", NullableValue.of(VARCHAR, utf8Slice("a,b,c")))))
                .isEqualTo(new EvaluationResult.Value(false));

        Prepared invalidRegexp = evaluator.prepare(
                TEST_SESSION.toConnectorSession(),
                anyMatchSplit("regexp_like", new Constant(utf8Slice("["), createVarcharType(1))));
        assertThat(invalidRegexp.tryEvaluate(Map.of("p", NullableValue.of(VARCHAR, utf8Slice("a,b")))))
                .isEqualTo(new EvaluationResult.NoResult());
    }

    private static ConnectorExpression anyMatchSplit(String matchFunctionName, Constant pattern)
    {
        Variable partitionColumn = new Variable("p", VARCHAR);
        Variable token = new Variable("x", VARCHAR);
        Call split = new Call(
                new ArrayType(VARCHAR),
                new FunctionName("split"),
                List.of(partitionColumn, new Constant(utf8Slice(","), createVarcharType(1))));
        Lambda matcher = new Lambda(
                new FunctionType(List.of(VARCHAR), BOOLEAN),
                List.of(token),
                new Call(BOOLEAN, new FunctionName(matchFunctionName), List.of(token, pattern)));
        return new Call(BOOLEAN, new FunctionName("any_match"), List.of(split, matcher));
    }

    public static final class CountingMatchFunction
    {
        private CountingMatchFunction() {}

        @ScalarFunction("counting_match")
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean match(@SqlType(StandardTypes.VARCHAR) Slice source, @SqlType(StandardTypes.VARCHAR) Slice pattern)
        {
            return JoniRegexp.compile(pattern).like(source);
        }

        @ScalarFunction("counting_match")
        @PartialEvaluation
        public record ConstantPattern(JoniRegexp regexp)
        {
            public ConstantPattern(@ConstantArgument(1) Slice pattern)
            {
                this(compileAndCount(pattern));
            }

            private static JoniRegexp compileAndCount(Slice pattern)
            {
                PARTIAL_EVALUATIONS.incrementAndGet();
                return JoniRegexp.compile(pattern);
            }

            @SqlType(StandardTypes.BOOLEAN)
            public boolean match(@SqlType(StandardTypes.VARCHAR) Slice source)
            {
                return regexp.like(source);
            }
        }
    }
}
