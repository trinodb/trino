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
package io.trino.sql.gen;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slices;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.PageProjection;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.gen.InListGenerator.SwitchGenerationCase.DIRECT_SWITCH;
import static io.trino.sql.gen.InListGenerator.SwitchGenerationCase.HASH_SWITCH;
import static io.trino.sql.gen.InListGenerator.SwitchGenerationCase.SET_CONTAINS;
import static io.trino.sql.gen.InListGenerator.checkSwitchGenerationCase;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static java.lang.Float.floatToRawIntBits;
import static org.assertj.core.api.Assertions.assertThat;

public class TestInListGenerator
{
    private final TestingFunctionResolution functionResolution = new TestingFunctionResolution();

    @Test
    public void testEmptyList()
    {
        assertThat(checkSwitchGenerationCase(BIGINT, ImmutableList.of())).isEqualTo(DIRECT_SWITCH);
        assertThat(checkSwitchGenerationCase(INTEGER, ImmutableList.of())).isEqualTo(DIRECT_SWITCH);
        assertThat(checkSwitchGenerationCase(REAL, ImmutableList.of())).isEqualTo(HASH_SWITCH);
        assertThat(checkSwitchGenerationCase(DOUBLE, ImmutableList.of())).isEqualTo(HASH_SWITCH);
        assertThat(checkSwitchGenerationCase(VARCHAR, ImmutableList.of())).isEqualTo(HASH_SWITCH);

        PageProjection projection = functionResolution.getPageFunctionCompiler()
                .compileProjection(
                        new In(new Reference(BIGINT, "value"), ImmutableList.of()),
                        ImmutableMap.of(new Symbol(BIGINT, "value"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();

        Page page = new Page(createLongsBlock(1L, null));
        SourcePage inputPage = projection.getInputChannels().getInputChannels(SourcePage.create(page));
        Block result = projection.project(SESSION, inputPage, positionsRange(0, page.getPositionCount()));

        assertThat(BOOLEAN.getObjectValue(result, 0)).isEqualTo(false);
        assertThat(BOOLEAN.getObjectValue(result, 1))
                .describedAs("null value")
                .isEqualTo(false);

        // Empty IN list must still evaluate its value expression to preserve side effects / exceptions
        Expression throwingValue = call(
                functionResolution.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT)),
                new Constant(BIGINT, 1L),
                new Constant(BIGINT, 0L));
        PageProjection throwingProjection = functionResolution.getPageFunctionCompiler()
                .compileProjection(
                        new In(throwingValue, ImmutableList.of()),
                        ImmutableMap.of(),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        assertTrinoExceptionThrownBy(() -> throwingProjection.project(SESSION, SourcePage.create(new Page(1)), positionsRange(0, 1)))
                .hasErrorCode(DIVISION_BY_ZERO);
    }

    @Test
    public void testInteger()
    {
        List<Expression> values = new ArrayList<>();
        values.add(new Constant(INTEGER, (long) Integer.MIN_VALUE));
        values.add(new Constant(INTEGER, (long) Integer.MAX_VALUE));
        values.add(new Constant(INTEGER, 3L));
        assertThat(checkSwitchGenerationCase(INTEGER, values)).isEqualTo(DIRECT_SWITCH);

        values.add(constantNull(INTEGER));
        assertThat(checkSwitchGenerationCase(INTEGER, values)).isEqualTo(DIRECT_SWITCH);
        values.add(call(
                functionResolution.getCoercion(DOUBLE, INTEGER),
                new Constant(DOUBLE, 12345678901234.0)));
        assertThat(checkSwitchGenerationCase(INTEGER, values)).isEqualTo(DIRECT_SWITCH);

        values.add(new Constant(BIGINT, 6L));
        values.add(new Constant(BIGINT, 7L));
        assertThat(checkSwitchGenerationCase(INTEGER, values)).isEqualTo(DIRECT_SWITCH);

        values.add(new Constant(INTEGER, 8L));
        assertThat(checkSwitchGenerationCase(INTEGER, values)).isEqualTo(SET_CONTAINS);
    }

    @Test
    public void testBigint()
    {
        List<Expression> inRangeValues = ImmutableList.of(
                new Constant(BIGINT, 1L),
                new Constant(BIGINT, 2L),
                new Constant(BIGINT, (long) Integer.MAX_VALUE));
        assertThat(checkSwitchGenerationCase(BIGINT, inRangeValues)).isEqualTo(DIRECT_SWITCH);

        List<Expression> values = new ArrayList<>();
        values.add(new Constant(BIGINT, Integer.MAX_VALUE + 1L));
        values.add(new Constant(BIGINT, Integer.MIN_VALUE - 1L));
        values.add(new Constant(BIGINT, 3L));
        assertThat(checkSwitchGenerationCase(BIGINT, values)).isEqualTo(HASH_SWITCH);

        values.add(constantNull(BIGINT));
        assertThat(checkSwitchGenerationCase(BIGINT, values)).isEqualTo(HASH_SWITCH);
        values.add(call(
                functionResolution.getCoercion(DOUBLE, BIGINT),
                new Constant(DOUBLE, 12345678901234.0)));
        assertThat(checkSwitchGenerationCase(BIGINT, values)).isEqualTo(HASH_SWITCH);

        values.add(new Constant(BIGINT, 6L));
        values.add(new Constant(BIGINT, 7L));
        assertThat(checkSwitchGenerationCase(BIGINT, values)).isEqualTo(HASH_SWITCH);

        values.add(new Constant(BIGINT, 8L));
        assertThat(checkSwitchGenerationCase(BIGINT, values)).isEqualTo(SET_CONTAINS);
    }

    @Test
    public void testHashSwitchWithCollidingConstants()
    {
        // The two constants have the same hash code
        List<Expression> values = ImmutableList.of(new Constant(BIGINT, 2147507817L), new Constant(BIGINT, 2147573781L));
        assertThat(checkSwitchGenerationCase(BIGINT, values)).isEqualTo(HASH_SWITCH);

        PageProjection projection = functionResolution.getPageFunctionCompiler()
                .compileProjection(new In(new Reference(BIGINT, "x"), values), ImmutableMap.of(new Symbol(BIGINT, "x"), 0), SQL_STANDARD, Optional.empty())
                .get();
        SourcePage page = SourcePage.create(new Page(createLongsBlock(2147507817L, 2147573781L, 2147573782L)));
        Block result = projection.project(SESSION, projection.getInputChannels().getInputChannels(page), positionsRange(0, 3));
        assertThat(BOOLEAN.getBoolean(result, 0)).isTrue();
        assertThat(BOOLEAN.getBoolean(result, 1)).isTrue();
        assertThat(BOOLEAN.getBoolean(result, 2)).isFalse();
    }

    @Test
    public void testDate()
    {
        List<Expression> values = new ArrayList<>();
        values.add(new Constant(DATE, 1L));
        values.add(new Constant(DATE, 2L));
        values.add(new Constant(DATE, 3L));
        assertThat(checkSwitchGenerationCase(DATE, values)).isEqualTo(DIRECT_SWITCH);

        for (long i = 4; i <= 7; i++) {
            values.add(new Constant(DATE, i));
        }
        assertThat(checkSwitchGenerationCase(DATE, values)).isEqualTo(DIRECT_SWITCH);

        values.add(new Constant(DATE, 33L));
        assertThat(checkSwitchGenerationCase(DATE, values)).isEqualTo(SET_CONTAINS);
    }

    @Test
    public void testReal()
    {
        // REAL is not eligible for DIRECT_SWITCH: the underlying long is raw float bits,
        // for which direct comparison disagrees with the EQUAL operator (e.g. NaN and -0.0f)
        List<Expression> values = new ArrayList<>();
        values.add(new Constant(REAL, (long) floatToRawIntBits(1.5f)));
        values.add(new Constant(REAL, (long) floatToRawIntBits(-0.0f)));
        values.add(new Constant(REAL, (long) floatToRawIntBits(Float.NaN)));
        assertThat(checkSwitchGenerationCase(REAL, values)).isEqualTo(HASH_SWITCH);

        values.add(constantNull(REAL));
        assertThat(checkSwitchGenerationCase(REAL, values)).isEqualTo(HASH_SWITCH);

        for (int i = 5; i <= 7; i++) {
            values.add(new Constant(REAL, (long) floatToRawIntBits(i + 0.5f)));
        }
        assertThat(checkSwitchGenerationCase(REAL, values)).isEqualTo(HASH_SWITCH);

        values.add(new Constant(REAL, (long) floatToRawIntBits(8.5f)));
        assertThat(checkSwitchGenerationCase(REAL, values)).isEqualTo(SET_CONTAINS);
    }

    @Test
    public void testDouble()
    {
        List<Expression> values = new ArrayList<>();
        values.add(new Constant(DOUBLE, 1.5));
        values.add(new Constant(DOUBLE, 2.5));
        values.add(new Constant(DOUBLE, 3.5));
        assertThat(checkSwitchGenerationCase(DOUBLE, values)).isEqualTo(HASH_SWITCH);

        values.add(constantNull(DOUBLE));
        assertThat(checkSwitchGenerationCase(DOUBLE, values)).isEqualTo(HASH_SWITCH);

        for (int i = 5; i <= 7; i++) {
            values.add(new Constant(DOUBLE, i + 0.5));
        }
        assertThat(checkSwitchGenerationCase(DOUBLE, values)).isEqualTo(HASH_SWITCH);

        values.add(new Constant(DOUBLE, 8.5));
        assertThat(checkSwitchGenerationCase(DOUBLE, values)).isEqualTo(SET_CONTAINS);
    }

    @Test
    public void testVarchar()
    {
        List<Expression> values = new ArrayList<>();
        values.add(new Constant(VARCHAR, Slices.utf8Slice("1")));
        values.add(new Constant(VARCHAR, Slices.utf8Slice("2")));
        values.add(new Constant(VARCHAR, Slices.utf8Slice("3")));
        assertThat(checkSwitchGenerationCase(VARCHAR, values)).isEqualTo(HASH_SWITCH);

        values.add(constantNull(VARCHAR));
        assertThat(checkSwitchGenerationCase(VARCHAR, values)).isEqualTo(HASH_SWITCH);

        for (int i = 5; i <= 7; i++) {
            values.add(new Constant(VARCHAR, Slices.utf8Slice(String.valueOf(i))));
        }
        assertThat(checkSwitchGenerationCase(VARCHAR, values)).isEqualTo(HASH_SWITCH);

        values.add(new Constant(VARCHAR, Slices.utf8Slice("8")));
        assertThat(checkSwitchGenerationCase(VARCHAR, values)).isEqualTo(SET_CONTAINS);
    }
}
