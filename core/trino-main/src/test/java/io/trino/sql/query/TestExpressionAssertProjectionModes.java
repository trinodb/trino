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
package io.trino.sql.query;

import io.trino.Session;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.ColumnarScalar;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static io.trino.SystemSessionProperties.COLUMNAR_PROJECTION_ENABLED;
import static io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
class TestExpressionAssertProjectionModes
{
    private QueryAssertions assertions;

    @BeforeAll
    void init()
    {
        assertions = new QueryAssertions();
        assertions.addFunctions(InternalFunctionBundle.builder()
                .scalar(ColumnarMismatch.class)
                .build());
    }

    @AfterAll
    void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    void testMismatchedResults()
    {
        assertFails("1", "Mismatched results between columnar_projection_enabled=true");
    }

    @Test
    void testFailsWithBytecodeOnly()
    {
        assertFails("2", "Expression succeeded with columnar_projection_enabled=true");
    }

    @Test
    void testFailsWithColumnarOnly()
    {
        assertFails("-1", "Expression failed with columnar_projection_enabled=true");
    }

    @Test
    void testMismatchedErrorCodes()
    {
        assertThatThrownBy(assertions.function("columnar_mismatch", "BIGINT '0'")::evaluate)
                .isInstanceOf(AssertionError.class)
                .hasMessageStartingWith("Mismatched error codes between columnar_projection_enabled=true")
                .hasCauseInstanceOf(RuntimeException.class)
                .satisfies(error -> assertThat(error.getSuppressed()).hasSize(1));
    }

    @Test
    void testMatchingOutcomes()
    {
        assertThat(assertions.function("columnar_mismatch", "BIGINT '5'"))
                .isEqualTo(5L);

        assertTrinoExceptionThrownBy(assertions.function("columnar_mismatch", "BIGINT '3'")::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT);
    }

    @Test
    void testExplicitSessionPropertyRunsSingleMode()
    {
        Session generatedOnly = Session.builder(assertions.getQueryRunner().getDefaultSession())
                .setSystemProperty(COLUMNAR_PROJECTION_ENABLED, "false")
                .build();
        assertThat(assertions.expression("columnar_mismatch(a)", generatedOnly).binding("a", "BIGINT '1'"))
                .isEqualTo(1L);
    }

    private void assertFails(String value, String messagePrefix)
    {
        assertThatThrownBy(assertions.function("columnar_mismatch", "BIGINT '%s'".formatted(value))::evaluate)
                .isInstanceOf(AssertionError.class)
                .hasMessageStartingWith(messagePrefix);
    }

    @ScalarFunction("columnar_mismatch")
    public static final class ColumnarMismatch
    {
        private ColumnarMismatch() {}

        @SqlType(StandardTypes.BIGINT)
        public static long scalar(@SqlType(StandardTypes.BIGINT) long value)
        {
            if (value == 0 || value == 2 || value == 3) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "rejected by scalar");
            }
            return value;
        }

        @ColumnarScalar
        @SqlType(StandardTypes.BIGINT)
        public static Block columnar(SelectedPositions selectedPositions, @SqlType(StandardTypes.BIGINT) Block values)
        {
            BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(selectedPositions.size());
            for (int index = 0; index < selectedPositions.size(); index++) {
                int position = selectedPositions.position(index);
                if (values.isNull(position)) {
                    builder.appendNull();
                    continue;
                }
                long value = BIGINT.getLong(values, position);
                if (value == 0) {
                    throw new TrinoException(GENERIC_USER_ERROR, "rejected by columnar");
                }
                if (value == -1 || value == 3) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "rejected by columnar");
                }
                if (value == 1) {
                    BIGINT.writeLong(builder, 2);
                    continue;
                }
                BIGINT.writeLong(builder, value);
            }
            return builder.build();
        }
    }
}
