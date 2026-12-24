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

import io.trino.spi.type.Type;
import io.trino.spi.type.TypeParameter;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TypeParameter.numericParameter;
import static io.trino.spi.type.TypeParameter.typeParameter;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static io.trino.type.VectorParametricType.VECTOR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
final class TestVectorParametricType
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    void teardown()
    {
        assertions.close();
    }

    @Test
    void testValidTypes()
    {
        for (String coordinateType : new String[] {"tinyint", "smallint", "integer", "bigint", "real", "double", "decimal(5,2)"}) {
            String type = "vector(3, %s)".formatted(coordinateType);
            assertThat(assertions.expression("typeof(CAST(NULL AS %s))".formatted(type)))
                    .isEqualTo(type);
        }
        assertThat(assertions.expression("typeof(CAST(NULL AS VECTOR(1, REAL)))"))
                .isEqualTo("vector(1, real)");
    }

    @Test
    void testInvalidTypes()
    {
        assertInvalidType("vector(0, integer)");
        assertInvalidType("vector(3, varchar)");
        assertInvalidType("vector(3, array(integer))");
        assertInvalidType("vector(integer, 3)");
        assertInvalidType("vector(3)");
        assertInvalidType("vector(268435456, bigint)");
    }

    @Test
    void testInvalidParameters()
    {
        assertThatThrownBy(() -> createType(numericParameter(0), typeParameter(INTEGER.getTypeDescriptor())))
                .hasMessage("Vector dimension must be positive: 0");
        assertThatThrownBy(() -> createType(numericParameter(-4294967295L), typeParameter(INTEGER.getTypeDescriptor())))
                .hasMessage("Vector dimension must be positive: -4294967295");
        assertThatThrownBy(() -> createType(numericParameter(268435456), typeParameter(BIGINT.getTypeDescriptor())))
                .hasMessage("Vector is too large: 268435456 coordinates of bigint");
        assertThatThrownBy(() -> createType(numericParameter(3), typeParameter(VARCHAR.getTypeDescriptor())))
                .hasMessage("Vector coordinate type must be numeric: varchar");
        assertThatThrownBy(() -> createType(typeParameter(INTEGER.getTypeDescriptor()), numericParameter(3)))
                .hasMessage("Expected vector(dimension, coordinate_type), got vector[integer, 3]");
        assertThatThrownBy(() -> createType(numericParameter(3)))
                .hasMessage("Expected vector(dimension, coordinate_type), got vector[3]");
    }

    private static Type createType(TypeParameter... parameters)
    {
        return VECTOR.createType(TESTING_TYPE_MANAGER, List.of(parameters));
    }

    private void assertInvalidType(String type)
    {
        assertTrinoExceptionThrownBy(assertions.expression("CAST(NULL AS %s)".formatted(type))::evaluate)
                .hasMessage("line 1:12: Unknown type: " + type);
    }

    @Test
    void testNullComparison()
    {
        assertThat(assertions.expression("CAST(NULL AS vector(2, integer)) IS NULL"))
                .isEqualTo(true);
        assertTrinoExceptionThrownBy(assertions.expression("CAST(NULL AS vector(2, integer)) IS NOT DISTINCT FROM CAST(NULL AS vector(2, integer))")::evaluate)
                .hasMessage("line 1:45: Cannot check if vector(2, integer) is identical to vector(2, integer)");
    }
}
