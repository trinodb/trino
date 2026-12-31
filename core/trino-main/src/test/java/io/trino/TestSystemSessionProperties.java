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
package io.trino;

import com.google.common.collect.ImmutableList;
import io.trino.metadata.SessionPropertyManager;
import org.junit.jupiter.api.Test;

import static io.trino.SystemSessionProperties.JOIN_MULTI_CLAUSE_INDEPENDENCE_FACTOR;
import static io.trino.SystemSessionProperties.QUERY_PRIORITY;
import static io.trino.SystemSessionProperties.RETRY_DELAY_SCALE_FACTOR;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.spi.StandardErrorCode.INVALID_SESSION_PROPERTY;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;

public class TestSystemSessionProperties
{
    private final SessionPropertyManager sessionPropertyManager = new SessionPropertyManager();

    @Test
    public void testQueryPriorityValidation()
    {
        sessionPropertyManager.validateSystemSessionProperty(QUERY_PRIORITY, "1");

        for (String invalidValue : ImmutableList.of("0", "-1", String.valueOf(Integer.MIN_VALUE))) {
            assertTrinoExceptionThrownBy(() -> sessionPropertyManager.validateSystemSessionProperty(QUERY_PRIORITY, invalidValue))
                    .hasErrorCode(INVALID_SESSION_PROPERTY)
                    .hasMessage("query_priority must be equal or greater than 1");
        }
    }

    @Test
    public void testPowerOfTwoValidation()
    {
        sessionPropertyManager.validateSystemSessionProperty(TASK_CONCURRENCY, "2");

        assertTrinoExceptionThrownBy(() -> sessionPropertyManager.validateSystemSessionProperty(TASK_CONCURRENCY, String.valueOf(Integer.MIN_VALUE)))
                .hasErrorCode(INVALID_SESSION_PROPERTY)
                .hasMessage("task_concurrency must be a power of 2: " + Integer.MIN_VALUE);
    }

    @Test
    public void testDoubleRangeValidationRejectsNaN()
    {
        sessionPropertyManager.validateSystemSessionProperty(JOIN_MULTI_CLAUSE_INDEPENDENCE_FACTOR, "0.5");

        assertTrinoExceptionThrownBy(() -> sessionPropertyManager.validateSystemSessionProperty(JOIN_MULTI_CLAUSE_INDEPENDENCE_FACTOR, "NaN"))
                .hasErrorCode(INVALID_SESSION_PROPERTY)
                .hasMessage("join_multi_clause_independence_factor must be in the range [0.0, 1.0]: NaN");
    }

    @Test
    public void testDoubleMinimumValidationRejectsNaN()
    {
        sessionPropertyManager.validateSystemSessionProperty(RETRY_DELAY_SCALE_FACTOR, "1.0");

        assertTrinoExceptionThrownBy(() -> sessionPropertyManager.validateSystemSessionProperty(RETRY_DELAY_SCALE_FACTOR, "NaN"))
                .hasErrorCode(INVALID_SESSION_PROPERTY)
                .hasMessage("retry_delay_scale_factor must be greater than or equal to 1.0: NaN");
    }
}
