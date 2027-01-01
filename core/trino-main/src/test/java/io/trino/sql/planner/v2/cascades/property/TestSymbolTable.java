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
package io.trino.sql.planner.v2.cascades.property;

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

final class TestSymbolTable
{
    private static final Symbol A = new Symbol(BIGINT, "a");
    private static final Symbol B = new Symbol(VARCHAR, "b");
    private static final Symbol C = new Symbol(BIGINT, "c");

    @Test
    void testIdsFollowFirstUse()
    {
        SymbolTable symbols = new SymbolTable();
        assertThat(symbols.ids(ImmutableList.of(C, A, C, B)).toIntArray()).containsExactly(0, 1, 0, 2);
        assertThat(symbols.id(A)).isEqualTo(1);
        assertThat(symbols.symbol(2)).isEqualTo(B);
        assertThat(symbols.size()).isEqualTo(3);
    }

    @Test
    void testSetIteratesInIdOrder()
    {
        SymbolTable symbols = new SymbolTable();
        symbols.ids(ImmutableList.of(C, A, B));
        assertThat(symbols.symbols(symbols.set(ImmutableList.of(B, A, C)))).containsExactly(C, A, B);
    }
}
