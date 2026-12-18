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
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.LambdaExpressionExtractor.extractLambdaExpressions;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.TestingIr.comparison;
import static org.assertj.core.api.Assertions.assertThat;

public class TestLambdaExpressionExtractor
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ArrayType BIGINT_ARRAY = new ArrayType(BIGINT);
    private static final ResolvedFunction ANY_MATCH = FUNCTIONS.resolveFunction(
            "any_match",
            fromTypes(BIGINT_ARRAY, new FunctionType(ImmutableList.of(BIGINT), BOOLEAN)));

    @Test
    public void testSkipsInlinedMatchClauseLambdas()
    {
        Symbol parameter = new Symbol(BIGINT, "p");
        Symbol capture = new Symbol(BIGINT_ARRAY, "arr");
        Lambda nestedInBody = new Lambda(ImmutableList.of(new Symbol(BIGINT, "n")), TRUE);
        Lambda nestedInResult = new Lambda(ImmutableList.of(new Symbol(BIGINT, "r")), TRUE);

        MatchClause plainClause = new MatchClause(
                new Lambda(ImmutableList.of(parameter), comparison(EQUAL, parameter.toSymbolReference(), new Constant(BIGINT, 1L))),
                new Constant(BOOLEAN, true));
        MatchClause boundClause = new MatchClause(
                new Bind(
                        ImmutableList.of(new Reference(BIGINT_ARRAY, "arr")),
                        new Lambda(
                                ImmutableList.of(capture, parameter),
                                new Call(ANY_MATCH, ImmutableList.of(capture.toSymbolReference(), nestedInBody)))),
                new Call(ANY_MATCH, ImmutableList.of(new Reference(BIGINT_ARRAY, "arr"), nestedInResult)));

        Match match = new Match(
                new Reference(BIGINT, "operand"),
                ImmutableList.of(plainClause, boundClause),
                new Constant(BOOLEAN, false));

        assertThat(extractLambdaExpressions(match))
                .containsExactly(nestedInBody, nestedInResult);
    }

    @Test
    public void testExtractsStandaloneLambda()
    {
        Lambda lambda = new Lambda(ImmutableList.of(new Symbol(BOOLEAN, "a")), new Reference(BOOLEAN, "a"));
        assertThat(extractLambdaExpressions(lambda))
                .containsExactly(lambda);
    }
}
