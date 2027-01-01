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
package io.trino.sql.gen;

import com.google.common.collect.ImmutableList;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.LambdaExpressionExtractor.extractLambdaExpressions;
import static io.trino.sql.ir.IrExpressions.call;
import static org.assertj.core.api.Assertions.assertThat;

public class TestLambdaExpressionExtractor
{
    private final TestingFunctionResolution functionResolution = new TestingFunctionResolution();

    @Test
    public void testSkipsMatchClausePredicatesButPreservesNestedLambdas()
    {
        ResolvedFunction eq = functionResolution.resolveOperator(EQUAL, ImmutableList.of(BIGINT, BIGINT));
        ResolvedFunction add = functionResolution.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT));
        ArrayType arrayType = new ArrayType(BIGINT);
        ResolvedFunction transform = functionResolution.resolveFunction("transform", fromTypes(arrayType, new FunctionType(ImmutableList.of(BIGINT), BIGINT)));
        ResolvedFunction anyMatch = functionResolution.resolveFunction("any_match", fromTypes(arrayType, new FunctionType(ImmutableList.of(BIGINT), BOOLEAN)));
        ResolvedFunction cardinality = functionResolution.resolveFunction("cardinality", fromTypes(arrayType));

        Symbol param = new Symbol(BIGINT, "p");

        // Nested user lambdas in operand, Bind values, predicate body, result, and defaultValue are preserved
        Symbol y = new Symbol(BIGINT, "y");
        Lambda operandLambda = new Lambda(ImmutableList.of(y), call(add, y.toSymbolReference(), new Constant(BIGINT, 1L)));
        Lambda bindValueLambda = new Lambda(ImmutableList.of(y), call(add, y.toSymbolReference(), new Constant(BIGINT, 2L)));
        Lambda predicateBodyLambda = new Lambda(ImmutableList.of(y), call(eq, y.toSymbolReference(), new Constant(BIGINT, 5L)));
        Lambda resultLambda = new Lambda(ImmutableList.of(y), call(add, y.toSymbolReference(), new Constant(BIGINT, 3L)));
        Lambda defaultLambda = new Lambda(ImmutableList.of(y), call(add, y.toSymbolReference(), new Constant(BIGINT, 4L)));

        Symbol captured = new Symbol(arrayType, "captured_arr");
        MatchClause predicateClause = new MatchClause(
                new Bind(
                        ImmutableList.of(call(transform, new Reference(arrayType, "arr"), bindValueLambda)),
                        new Lambda(
                                ImmutableList.of(captured, param),
                                call(anyMatch, captured.toSymbolReference(), predicateBodyLambda))),
                call(transform, new Reference(arrayType, "arr"), resultLambda));

        Match nestedMatch = new Match(
                call(cardinality, call(transform, new Reference(arrayType, "arr"), operandLambda)),
                ImmutableList.of(predicateClause),
                call(transform, new Reference(arrayType, "arr"), defaultLambda));

        List<Lambda> extracted = extractLambdaExpressions(nestedMatch);
        assertThat(extracted).containsExactly(
                operandLambda,
                bindValueLambda,
                predicateBodyLambda,
                resultLambda,
                defaultLambda);

        // LambdaBytecodeGenerator needs the nested lambdas before the lambda that contains them
        Lambda outerLambda = new Lambda(ImmutableList.of(new Symbol(BIGINT, "z")), nestedMatch);
        assertThat(extractLambdaExpressions(outerLambda)).containsExactly(
                operandLambda,
                bindValueLambda,
                predicateBodyLambda,
                resultLambda,
                defaultLambda,
                outerLambda);
    }
}
