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
package io.trino.spi.type;

import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static org.assertj.core.api.Assertions.assertThat;

final class TestTypeUtils
{
    @Test
    void testIsStructural()
    {
        assertThat(isStructural(new ArrayType(BIGINT))).isTrue();
        assertThat(isStructural(new MapType(BIGINT, VARCHAR, new TypeOperators()))).isTrue();
        assertThat(isStructural(RowType.anonymousRow(BIGINT))).isTrue();
        assertThat(isStructural(BIGINT)).isFalse();
        assertThat(isStructural(VARIANT)).isFalse();
    }
}
