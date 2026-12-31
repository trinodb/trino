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

import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BooleanType.BOOLEAN;
import static org.assertj.core.api.Assertions.assertThat;

public class TestInHalfOpenRangesFunction
{
    @Test
    public void testBounds()
    {
        try (QueryAssertions assertions = new QueryAssertions()) {
            String ranges = "ARRAY[1, 3, 5, 7]";
            for (int value = 0; value <= 8; value++) {
                assertThat(assertions.function(InHalfOpenRangesFunction.NAME, Integer.toString(value), ranges))
                        .isEqualTo((value >= 1 && value < 3) || (value >= 5 && value < 7));
            }
            assertThat(assertions.function(InHalfOpenRangesFunction.NAME, "CAST(NULL AS integer)", ranges)).isNull(BOOLEAN);
            assertThat(assertions.function(InHalfOpenRangesFunction.NAME, "'a'", "ARRAY[NULL, 'b', 'd', NULL]")).isEqualTo(true);
            assertThat(assertions.function(InHalfOpenRangesFunction.NAME, "'b'", "ARRAY[NULL, 'b', 'd', NULL]")).isEqualTo(false);
            assertThat(assertions.function(InHalfOpenRangesFunction.NAME, "'d'", "ARRAY[NULL, 'b', 'd', NULL]")).isEqualTo(true);
            assertThat(assertions.function(InHalfOpenRangesFunction.NAME, "'z'", "ARRAY[NULL, 'b', 'd', NULL]")).isEqualTo(true);
        }
    }
}
