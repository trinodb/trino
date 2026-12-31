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
package io.trino.operator.aggregation;

import com.google.common.collect.ImmutableList;
import io.airlift.stats.QuantileDigest;
import io.trino.spi.type.SqlVarbinary;
import io.trino.sql.query.QueryAssertions;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.stream.IntStream;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestQuantileDigestFunctions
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
    public void testQuantileAtValueBigint()
    {
        QuantileDigest qdigest = new QuantileDigest(1);
        addAll(qdigest, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        assertThat(assertions
                .expression("quantile_at_value(CAST(a AS qdigest(bigint)), 20)")
                .binding("a", "X'%s'".formatted(toHexString(qdigest))))
                .isNull();
        assertThat(assertions
                .expression("quantile_at_value(CAST(a AS qdigest(bigint)), 6)")
                .binding("a", "X'%s'".formatted(toHexString(qdigest))))
                .isEqualTo(0.6);
        assertThat(assertions
                .expression("quantile_at_value(CAST(a AS qdigest(bigint)), -1)")
                .binding("a", "X'%s'".formatted(toHexString(qdigest))))
                .isNull();
    }

    @Test
    public void testQuantileAtValueDouble()
    {
        QuantileDigest qdigest = new QuantileDigest(1);
        IntStream.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9)
                .mapToLong(FloatingPointBitsConverterUtil::doubleToSortableLong)
                .forEach(qdigest::add);
        assertThat(assertions
                .expression("quantile_at_value(CAST(a AS qdigest(double)), 5.6)")
                .binding("a", "X'%s'".formatted(toHexString(qdigest))))
                .isEqualTo(0.6);
        assertThat(assertions
                .expression("quantile_at_value(CAST(a AS qdigest(double)), -1.23)")
                .binding("a", "X'%s'".formatted(toHexString(qdigest))))
                .isNull();
        assertThat(assertions
                .expression("quantile_at_value(CAST(a AS qdigest(double)), 12.3)")
                .binding("a", "X'%s'".formatted(toHexString(qdigest))))
                .isNull();
        assertThat(assertions
                .expression("quantile_at_value(CAST(a AS qdigest(double)), nan())")
                .binding("a", "X'%s'".formatted(toHexString(qdigest))))
                .isNull();
    }

    @Test
    public void testQuantileAtValueBigintWithEmptyDigest()
    {
        QuantileDigest qdigest = new QuantileDigest(1);
        assertThat(assertions
                .expression("quantile_at_value(CAST(a AS qdigest(bigint)), 5)")
                .binding("a", "X'%s'".formatted(toHexString(qdigest))))
                .isNull();
    }

    @Test
    public void testQuantileRoundTrip()
    {
        QuantileDigest qdigest = new QuantileDigest(1);
        addAll(qdigest, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9);

        assertThat(assertions
                .expression("value_at_quantile(CAST(a AS qdigest(bigint)), quantile_at_value(CAST(a AS qdigest(bigint)), 6))")
                .binding("a", "X'%s'".formatted(toHexString(qdigest))))
                .isEqualTo(6L);
        assertThat(assertions
                .expression("quantile_at_value(CAST(a AS qdigest(bigint)), value_at_quantile(CAST(a AS qdigest(bigint)), .6))")
                .binding("a", "X'%s'".formatted(toHexString(qdigest))))
                .isEqualTo(.6);

        qdigest = new QuantileDigest(1);
        IntStream.range(0, 10)
                .mapToLong(FloatingPointBitsConverterUtil::doubleToSortableLong)
                .forEach(qdigest::add);

        assertThat(assertions
                .expression("value_at_quantile(CAST(a AS qdigest(double)),quantile_at_value(CAST(a AS qdigest(double)), 5.6))")
                .binding("a", "X'%s'".formatted(toHexString(qdigest))))
                .isEqualTo(6.);
        assertThat(assertions
                .expression("quantile_at_value(CAST(a AS qdigest(double)),value_at_quantile(CAST(a AS qdigest(double)), .6))")
                .binding("a", "X'%s'".formatted(toHexString(qdigest))))
                .isEqualTo(.6);
    }

    @Test
    public void testQuantileOutOfRange()
    {
        for (String type : ImmutableList.of("bigint", "double", "real")) {
            for (String quantile : ImmutableList.of("-1e0", "-1e-10", "1.0000000001e0", "2e0", "nan()", "infinity()", "-infinity()")) {
                assertQuantileOutOfRange("value_at_quantile(CAST(a AS qdigest(%s)), %s)".formatted(type, quantile));
                assertQuantileOutOfRange("values_at_quantiles(CAST(a AS qdigest(%s)), ARRAY[0e0, %s])".formatted(type, quantile));
            }
        }
    }

    private void assertQuantileOutOfRange(@Language("SQL") String expression)
    {
        QuantileDigest empty = new QuantileDigest(1);
        QuantileDigest nonEmpty = new QuantileDigest(1);
        addAll(nonEmpty, 0, 1, 2);

        for (QuantileDigest qdigest : ImmutableList.of(empty, nonEmpty)) {
            assertTrinoExceptionThrownBy(assertions.expression(expression)
                    .binding("a", "X'%s'".formatted(toHexString(qdigest)))::evaluate)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                    .hasMessageStartingWith("Quantile must be between 0 and 1, was ");
            assertThat(assertions.expression("TRY(" + expression + ")")
                    .binding("a", "X'%s'".formatted(toHexString(qdigest))))
                    .isNull();
        }
    }

    @Test
    public void testNullQuantileInArray()
    {
        QuantileDigest qdigest = new QuantileDigest(1);
        addAll(qdigest, 0, 1, 2);

        for (String type : ImmutableList.of("bigint", "double", "real")) {
            for (String quantiles : ImmutableList.of("ARRAY[CAST(NULL AS double)]", "ARRAY[NULL, 0.5e0]", "ARRAY[0.5e0, NULL]")) {
                assertTrinoExceptionThrownBy(assertions.expression("values_at_quantiles(CAST(a AS qdigest(%s)), b)".formatted(type))
                        .binding("a", "X'%s'".formatted(toHexString(qdigest)))
                        .binding("b", quantiles)::evaluate)
                        .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                        .hasMessage("Quantile cannot be null");
            }
        }
    }

    private static void addAll(QuantileDigest digest, long... values)
    {
        for (long value : values) {
            digest.add(value);
        }
    }

    private static String toHexString(QuantileDigest qdigest)
    {
        return new SqlVarbinary(qdigest.serialize().getBytes()).toHexString().replaceAll("\\s+", " ");
    }
}
