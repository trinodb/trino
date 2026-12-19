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

import io.trino.Session;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.scalar.PartialEvaluationAssertions.Typed;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Set;

import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.operator.scalar.PartialEvaluationAssertions.varchar;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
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
}
