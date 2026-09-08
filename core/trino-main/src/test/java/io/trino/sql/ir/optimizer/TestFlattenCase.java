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
package io.trino.sql.ir.optimizer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.ir.optimizer.rule.FlattenCase;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static org.assertj.core.api.Assertions.assertThat;

public class TestFlattenCase
{
    private static final RewriteVerifier VERIFIER = new RewriteVerifier(PLANNER_CONTEXT);

    @Test
    void testCaseInDefault()
    {
        assertThat(optimize(
                new Case(
                        ImmutableList.of(
                                new WhenClause(new Reference(BOOLEAN, "a"), new Reference(VARCHAR, "r1")),
                                new WhenClause(new Reference(BOOLEAN, "b"), new Reference(VARCHAR, "r2"))),
                        new Case(
                                ImmutableList.of(
                                        new WhenClause(new Reference(BOOLEAN, "c"), new Reference(VARCHAR, "r3")),
                                        new WhenClause(new Reference(BOOLEAN, "a"), new Reference(VARCHAR, "r4"))),
                                new Reference(VARCHAR, "d")))))
                .isEqualTo(Optional.of(new Case(
                        ImmutableList.of(
                                new WhenClause(new Reference(BOOLEAN, "a"), new Reference(VARCHAR, "r1")),
                                new WhenClause(new Reference(BOOLEAN, "b"), new Reference(VARCHAR, "r2")),
                                new WhenClause(new Reference(BOOLEAN, "c"), new Reference(VARCHAR, "r3")),
                                new WhenClause(new Reference(BOOLEAN, "a"), new Reference(VARCHAR, "r4"))),
                        new Reference(VARCHAR, "d"))));
    }

    @Test
    void testCaseChainInDefault()
    {
        assertThat(optimize(
                new Case(
                        ImmutableList.of(new WhenClause(new Reference(BOOLEAN, "a"), new Reference(VARCHAR, "r1"))),
                        new Case(
                                ImmutableList.of(new WhenClause(new Reference(BOOLEAN, "b"), new Reference(VARCHAR, "r2"))),
                                new Case(
                                        ImmutableList.of(new WhenClause(new Reference(BOOLEAN, "c"), new Reference(VARCHAR, "r3"))),
                                        new Reference(VARCHAR, "d"))))))
                .isEqualTo(Optional.of(new Case(
                        ImmutableList.of(
                                new WhenClause(new Reference(BOOLEAN, "a"), new Reference(VARCHAR, "r1")),
                                new WhenClause(new Reference(BOOLEAN, "b"), new Reference(VARCHAR, "r2")),
                                new WhenClause(new Reference(BOOLEAN, "c"), new Reference(VARCHAR, "r3"))),
                        new Reference(VARCHAR, "d"))));
    }

    @Test
    void testCaseInResult()
    {
        assertThat(optimize(
                new Case(
                        ImmutableList.of(new WhenClause(
                                new Reference(BOOLEAN, "a"),
                                new Case(
                                        ImmutableList.of(new WhenClause(new Reference(BOOLEAN, "b"), new Reference(VARCHAR, "r1"))),
                                        new Reference(VARCHAR, "d")))),
                        new Reference(VARCHAR, "d"))))
                .isEqualTo(Optional.empty());
    }

    @Test
    void testCaseInOperand()
    {
        assertThat(optimize(
                new Case(
                        ImmutableList.of(new WhenClause(
                                new Case(
                                        ImmutableList.of(new WhenClause(new Reference(BOOLEAN, "a"), new Reference(BOOLEAN, "b"))),
                                        new Reference(BOOLEAN, "c")),
                                new Reference(VARCHAR, "r1"))),
                        new Reference(VARCHAR, "d"))))
                .isEqualTo(Optional.empty());
    }

    @Test
    void testFlatCase()
    {
        assertThat(optimize(
                new Case(
                        ImmutableList.of(
                                new WhenClause(new Reference(BOOLEAN, "a"), new Reference(VARCHAR, "r1")),
                                new WhenClause(new Reference(BOOLEAN, "b"), new Reference(VARCHAR, "r2"))),
                        new Reference(VARCHAR, "d"))))
                .isEqualTo(Optional.empty());
    }

    private Optional<Expression> optimize(Expression expression)
    {
        return VERIFIER.verify(expression, new FlattenCase().apply(expression, testSession(), emptySymbolAllocator(), ImmutableMap.of()));
    }
}
