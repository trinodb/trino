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
package io.trino.sql.planner.v2.cascades.rule;

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.v2.cascades.operator.LogicalUnion;
import io.trino.sql.planner.v2.cascades.operator.PhysicalExchangeUnion;
import io.trino.sql.planner.v2.cascades.operator.PhysicalUnion;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;

class TestImplementLogicalOperator
{
    @Test
    void testUnionCanBePartOfExchange()
    {
        Symbol output = new Symbol(BIGINT, "output");
        Symbol left = new Symbol(BIGINT, "left");
        Symbol right = new Symbol(BIGINT, "right");
        CascadesRuleTester tester = new CascadesRuleTester();
        LogicalUnion union = new LogicalUnion(
                tester.symbols().ids(ImmutableList.of(output)),
                ImmutableList.of(tester.symbols().ids(ImmutableList.of(left)), tester.symbols().ids(ImmutableList.of(right))),
                true);
        assertThat(tester.apply(new ImplementLogicalOperator(), union, tester.input(left), tester.input(right)))
                .containsExactly(new PhysicalUnion(union), new PhysicalExchangeUnion(union));
    }
}
