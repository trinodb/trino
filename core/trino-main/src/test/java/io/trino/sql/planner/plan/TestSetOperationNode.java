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
package io.trino.sql.planner.plan;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestSetOperationNode
{
    @Test
    public void testSourceSymbolValidationRejectsSymbolFromWrongSource()
    {
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
        Symbol a1 = new Symbol(BIGINT, "a1");
        Symbol b1 = new Symbol(BIGINT, "b1");
        Symbol a2 = new Symbol(BIGINT, "a2");
        Symbol b2 = new Symbol(BIGINT, "b2");
        Symbol outA = new Symbol(BIGINT, "out_a");
        Symbol outB = new Symbol(BIGINT, "out_b");

        PlanNode source1 = new ValuesNode(idAllocator.getNextId(), ImmutableList.of(a1, b1));
        PlanNode source2 = new ValuesNode(idAllocator.getNextId(), ImmutableList.of(a2, b2));
        ImmutableListMultimap<Symbol, Symbol> badMapping = ImmutableListMultimap.<Symbol, Symbol>builder()
                .putAll(outA, a1, a2)
                .putAll(outB, b1, b1)
                .build();

        assertThatThrownBy(() -> new UnionNode(idAllocator.getNextId(), ImmutableList.of(source1, source2), badMapping, ImmutableList.of(outA, outB)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Source does not provide required symbols");
    }
}
