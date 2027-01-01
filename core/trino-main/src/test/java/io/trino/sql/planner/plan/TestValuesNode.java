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
import io.trino.spi.type.RowType;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestValuesNode
{
    @Test
    public void testAllConstantRows()
    {
        Symbol a = new Symbol(INTEGER, "a");
        Symbol b = new Symbol(BIGINT, "b");
        RowType rowType = RowType.anonymous(ImmutableList.of(INTEGER, BIGINT));

        ValuesNode allConstants = new ValuesNode(
                new PlanNodeId("1"),
                ImmutableList.of(a, b),
                ImmutableList.of(
                        new Row(ImmutableList.of(new Constant(INTEGER, 1L), new Constant(BIGINT, 2L))),
                        new Row(ImmutableList.of(new Constant(INTEGER, 3L), new Constant(BIGINT, null)))));
        assertThat(allConstants.isAllConstantRows()).isTrue();

        ValuesNode constantRowExpression = new ValuesNode(
                new PlanNodeId("2"),
                ImmutableList.of(a, b),
                ImmutableList.of(new Constant(rowType, null)));
        assertThat(constantRowExpression.isAllConstantRows()).isTrue();

        ValuesNode emptyRowsWithOutputs = new ValuesNode(new PlanNodeId("3"), ImmutableList.of(a, b));
        assertThat(emptyRowsWithOutputs.isAllConstantRows()).isTrue();

        ValuesNode emptyOutputsWithRowCount = new ValuesNode(new PlanNodeId("4"), 5);
        assertThat(emptyOutputsWithRowCount.isAllConstantRows()).isTrue();

        ValuesNode mixedRow = new ValuesNode(
                new PlanNodeId("5"),
                ImmutableList.of(a, b),
                ImmutableList.of(
                        new Row(ImmutableList.of(new Constant(INTEGER, 1L), new Constant(BIGINT, 2L))),
                        new Row(ImmutableList.of(new Constant(INTEGER, 3L), new Reference(BIGINT, "x")))));
        assertThat(mixedRow.isAllConstantRows()).isFalse();

        // Nested Row expression can still be folded into a Constant of RowType by expression rewriters
        Symbol nested = new Symbol(RowType.anonymous(ImmutableList.of(INTEGER)), "nested");
        ValuesNode nestedRow = new ValuesNode(
                new PlanNodeId("6"),
                ImmutableList.of(nested),
                ImmutableList.of(new Row(ImmutableList.of(new Row(ImmutableList.of(new Constant(INTEGER, 1L)))))));
        assertThat(nestedRow.isAllConstantRows()).isFalse();

        ValuesNode nonConstantRowExpression = new ValuesNode(
                new PlanNodeId("7"),
                ImmutableList.of(a, b),
                ImmutableList.of(new Reference(rowType, "r")));
        assertThat(nonConstantRowExpression.isAllConstantRows()).isFalse();
    }

    @Test
    public void testRowValidation()
    {
        Symbol a = new Symbol(INTEGER, "a");
        Symbol b = new Symbol(INTEGER, "b");

        assertThatThrownBy(() -> new ValuesNode(
                new PlanNodeId("1"),
                ImmutableList.of(a),
                1,
                Optional.of(Arrays.asList((Row) null))))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("row is null");

        assertThatThrownBy(() -> new ValuesNode(
                new PlanNodeId("2"),
                ImmutableList.of(a),
                ImmutableList.of(
                        new Row(ImmutableList.of(new Constant(INTEGER, 1L))),
                        new Row(ImmutableList.of(new Constant(INTEGER, 1L), new Constant(INTEGER, 2L))))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("mismatched rows. All rows must be the same size");

        assertThatThrownBy(() -> new ValuesNode(
                new PlanNodeId("3"),
                ImmutableList.of(a, b),
                ImmutableList.of(new Row(ImmutableList.of(new Constant(INTEGER, 1L))))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("row size doesn't match the number of output symbols: 1 vs 2");
    }
}
