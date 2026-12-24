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
package io.trino.type;

import io.trino.spi.type.SqlDecimal;
import io.trino.spi.type.VectorType;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;

import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
final class TestVectorOperators
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    void teardown()
    {
        assertions.close();
    }

    @Test
    void testConstructor()
    {
        assertThat(assertions.expression("vector('[1, 2, 3]', 3, integer)"))
                .isEqualTo(List.of(1, 2, 3));
        assertThat(assertions.expression("typeof(VECTOR('[1.5]', 1, REAL))"))
                .isEqualTo("vector(1, real)");
        assertThat(assertions.expression("vector(NULL, 2, real)"))
                .isNull(new VectorType(2, REAL));

        assertTrinoExceptionThrownBy(assertions.expression("vector('[1, 2]', 3, integer)")::evaluate)
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage("Expected 3 coordinates for vector(3, integer), got 2");
        assertTrinoExceptionThrownBy(assertions.expression("vector('[1]', 1, varchar)")::evaluate)
                .hasMessageContaining("Unknown type: vector(1, varchar)");
    }

    @Test
    void testCastFromVarchar()
    {
        assertThat(assertions.expression("CAST('[1, 2.5, -3]' AS vector(3, real))"))
                .isEqualTo(List.of(1.0f, 2.5f, -3.0f));
        assertThat(assertions.expression("typeof(CAST('[1,2]' AS vector(2, bigint)))"))
                .isEqualTo("vector(2, bigint)");
        assertThat(assertions.expression("CAST('[1.5, -2]' AS vector(2, decimal(4,1)))"))
                .isEqualTo(List.of(SqlDecimal.of(15, 4, 1), SqlDecimal.of(-20, 4, 1)));

        assertThat(assertions.expression("TRY_CAST('[NaN]' AS vector(1, real))"))
                .isNull(new VectorType(1, REAL));

        assertTrinoExceptionThrownBy(assertions.expression("CAST('[1, 2]' AS vector(3, real))")::evaluate)
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage("Expected 3 coordinates for vector(3, real), got 2");
        assertTrinoExceptionThrownBy(assertions.expression("CAST('1' AS vector(1, real))")::evaluate)
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage("Cannot cast '1' to vector(1, real)");
        assertTrinoExceptionThrownBy(assertions.expression("CAST('[NaN]' AS vector(1, real))")::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("Vector coordinate must be finite: vector(1, real)");
    }

    @Test
    void testNotComparable()
    {
        assertTrinoExceptionThrownBy(assertions.expression("CAST('[1, 2]' AS vector(2, real)) = CAST('[1, 2]' AS vector(2, real))")::evaluate)
                .hasMessageContaining("Cannot apply operator: vector(2, real) = vector(2, real)");
        assertTrinoExceptionThrownBy(assertions.expression("CAST('[1, 2]' AS vector(2, real)) < CAST('[1, 2]' AS vector(2, real))")::evaluate)
                .hasMessageContaining("Cannot apply operator: vector(2, real) < vector(2, real)");
        assertTrinoExceptionThrownBy(assertions.expression("CAST('[1, 2]' AS vector(2, real)) <= CAST('[1, 2]' AS vector(2, real))")::evaluate)
                .hasMessageContaining("Cannot apply operator: vector(2, real) <= vector(2, real)");
        assertTrinoExceptionThrownBy(assertions.expression("CAST('[1, 2]' AS vector(2, real)) > CAST('[1, 2]' AS vector(2, real))")::evaluate)
                .hasMessageContaining("Cannot apply operator: vector(2, real) < vector(2, real)");
        assertTrinoExceptionThrownBy(assertions.expression("CAST('[1, 2]' AS vector(2, real)) >= CAST('[1, 2]' AS vector(2, real))")::evaluate)
                .hasMessageContaining("Cannot apply operator: vector(2, real) <= vector(2, real)");
    }
}
