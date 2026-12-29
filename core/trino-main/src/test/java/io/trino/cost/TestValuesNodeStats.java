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
package io.trino.cost;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slices;
import io.airlift.stats.cardinality.HyperLogLog;
import io.trino.json.JsonItems;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.plugin.base.util.JsonTypeUtil;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import static io.trino.cost.PlanNodeStatsEstimate.unknown;
import static io.trino.operator.scalar.CharacterStringCasts.varcharToCharCast;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.type.JsonType.JSON;
import static io.trino.type.UnknownType.UNKNOWN;
import static io.trino.util.StructuralTestUtil.arrayBlockOf;
import static io.trino.util.StructuralTestUtil.sqlRowOf;
import static java.lang.Double.NEGATIVE_INFINITY;
import static java.lang.Double.POSITIVE_INFINITY;

public class TestValuesNodeStats
        extends BaseStatsCalculatorTest
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction DIVIDE_INTEGER = FUNCTIONS.resolveOperator(OperatorType.DIVIDE, ImmutableList.of(INTEGER, INTEGER));

    @Test
    public void testStatsForValuesNode()
    {
        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(pb.symbol("a", BIGINT), pb.symbol("b", DOUBLE)),
                                ImmutableList.of(
                                        ImmutableList.of(new Constant(BIGINT, 6L), new Constant(DOUBLE, 13.5e0)),
                                        ImmutableList.of(new Constant(BIGINT, 55L), new Constant(DOUBLE, null)),
                                        ImmutableList.of(new Constant(BIGINT, 6L), new Constant(DOUBLE, 13.5e0)))))
                .check(outputStats -> outputStats.equalTo(
                        PlanNodeStatsEstimate.builder()
                                .setOutputRowCount(3)
                                .addSymbolStatistics(
                                        new Symbol(BIGINT, "a"),
                                        SymbolStatsEstimate.builder()
                                                .setNullsFraction(0)
                                                .setLowValue(6)
                                                .setHighValue(55)
                                                .setDistinctValuesCount(2)
                                                .build())
                                .addSymbolStatistics(
                                        new Symbol(DOUBLE, "b"),
                                        SymbolStatsEstimate.builder()
                                                .setNullsFraction(0.33333333333333333)
                                                .setLowValue(13.5)
                                                .setHighValue(13.5)
                                                .setDistinctValuesCount(1)
                                                .build())
                                .build()));

        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(pb.symbol("v", createVarcharType(30))),
                                ImmutableList.of(
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("Alice"))),
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("'has'"))),
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("'a cat'"))),
                                        ImmutableList.of(new Constant(UNKNOWN, null)))))
                .check(outputStats -> outputStats.equalTo(
                        PlanNodeStatsEstimate.builder()
                                .setOutputRowCount(4)
                                .addSymbolStatistics(
                                        new Symbol(createVarcharType(30), "v"),
                                        SymbolStatsEstimate.builder()
                                                .setNullsFraction(0.25)
                                                .setDistinctValuesCount(3)
                                                .setAverageRowSize(17. / 3)
                                                .build())
                                .build()));
    }

    @Test
    public void testAverageRowSizeCountsUtf8Bytes()
    {
        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(pb.symbol("v", VarcharType.VARCHAR)),
                                ImmutableList.of(
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("é"))),
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice(""))))))
                .check(outputStats -> outputStats.symbolStats("v", VarcharType.VARCHAR, symbolStats -> symbolStats.averageRowSize(1)));
    }

    @Test
    public void testAverageRowSizeCountsDuplicateValues()
    {
        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(pb.symbol("v", VarcharType.VARCHAR)),
                                ImmutableList.of(
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a"))),
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a"))),
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("abcd"))))))
                .check(outputStats -> outputStats.symbolStats("v", VarcharType.VARCHAR, symbolStats -> symbolStats.averageRowSize(2)));
    }

    @Test
    public void testAverageRowSizeZeroForEmptyStrings()
    {
        Symbol symbol = new Symbol(VarcharType.VARCHAR, "v");
        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(symbol),
                                ImmutableList.of(
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice(""))),
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice(""))))))
                .check(outputStats -> outputStats
                        .outputSizeInBytes(ImmutableList.of(symbol), 10)
                        .symbolStats("v", VarcharType.VARCHAR, symbolStats -> symbolStats
                                .averageRowSize(0)
                                .nullsFraction(0)
                                .distinctValuesCount(1)));
    }

    @Test
    public void testAverageRowSizeForCharCountsTrimmedBytes()
    {
        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(pb.symbol("c", createCharType(10))),
                                ImmutableList.of(
                                        ImmutableList.of(new Constant(createCharType(10), varcharToCharCast(10, Slices.utf8Slice("ab   ")))),
                                        ImmutableList.of(new Constant(createCharType(10), Slices.utf8Slice("abcd"))))))
                .check(outputStats -> outputStats.symbolStats("c", createCharType(10), symbolStats -> symbolStats.averageRowSize(3)));
    }

    @Test
    public void testAverageRowSizeForVarbinary()
    {
        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(pb.symbol("b", VARBINARY)),
                                ImmutableList.of(
                                        ImmutableList.of(new Constant(VARBINARY, Slices.wrappedBuffer(new byte[] {1, 2, 3}))),
                                        ImmutableList.of(new Constant(VARBINARY, Slices.wrappedBuffer(new byte[] {4}))))))
                .check(outputStats -> outputStats.symbolStats("b", VARBINARY, symbolStats -> symbolStats.averageRowSize(2)));
    }

    @Test
    public void testAverageRowSizeForSqlRowConstant()
    {
        RowType rowType = RowType.anonymousRow(VarcharType.VARCHAR);
        tester().assertStatsFor(pb -> pb
                        .valuesOfExpressions(ImmutableList.of(pb.symbol("v", VarcharType.VARCHAR)),
                                ImmutableList.of(
                                        new Constant(rowType, sqlRowOf(rowType, "ab")),
                                        new Constant(rowType, sqlRowOf(rowType, (Object) null)),
                                        new Constant(rowType, sqlRowOf(rowType, "abcd")))))
                .check(outputStats -> outputStats.symbolStats("v", VarcharType.VARCHAR, symbolStats -> symbolStats.averageRowSize(3)));
    }

    @Test
    public void testAverageRowSizeUnknownForNonStringTypes()
    {
        ArrayType arrayType = new ArrayType(VarcharType.VARCHAR);
        RowType rowType = RowType.anonymousRow(VarcharType.VARCHAR);
        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(
                                        pb.symbol("bigint", BIGINT),
                                        pb.symbol("json", JSON),
                                        pb.symbol("hyperloglog", HYPER_LOG_LOG),
                                        pb.symbol("array", arrayType),
                                        pb.symbol("row", rowType),
                                        pb.symbol("varchar", VarcharType.VARCHAR)),
                                ImmutableList.of(
                                        ImmutableList.of(
                                                new Constant(BIGINT, 1L),
                                                new Constant(JSON, JsonItems.fromText(JsonTypeUtil.jsonParse(Slices.utf8Slice("{}")))),
                                                new Constant(HYPER_LOG_LOG, HyperLogLog.newInstance(4096).serialize()),
                                                new Constant(arrayType, arrayBlockOf(VarcharType.VARCHAR, "ab")),
                                                new Constant(rowType, sqlRowOf(rowType, "ab")),
                                                new Constant(VarcharType.VARCHAR, Slices.utf8Slice("ab"))))))
                .check(outputStats -> outputStats
                        .outputRowsCount(1)
                        .symbolStats("bigint", BIGINT, SymbolStatsAssertion::dataSizeUnknown)
                        .symbolStats("json", JSON, SymbolStatsAssertion::dataSizeUnknown)
                        .symbolStats("hyperloglog", HYPER_LOG_LOG, SymbolStatsAssertion::dataSizeUnknown)
                        .symbolStats("array", arrayType, SymbolStatsAssertion::dataSizeUnknown)
                        .symbolStats("row", rowType, SymbolStatsAssertion::dataSizeUnknown)
                        .symbolStats("varchar", VarcharType.VARCHAR, symbolStats -> symbolStats.averageRowSize(2)));
    }

    @Test
    public void testOutputSizeInBytesUsesAverageRowSize()
    {
        Symbol symbol = new Symbol(VarcharType.VARCHAR, "v");
        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(symbol),
                                ImmutableList.of(
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("ab"))),
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, null)),
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("abcd"))))))
                // 3 rows * (1 byte null flag + 4 bytes offset) + 6 bytes of non-null values
                .check(outputStats -> outputStats.outputSizeInBytes(ImmutableList.of(symbol), 21));
    }

    @Test
    public void testStatsForValuesNodeWithNaN()
    {
        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(pb.symbol("a", DOUBLE)),
                                ImmutableList.of(
                                        ImmutableList.of(new Constant(DOUBLE, 1.5)),
                                        ImmutableList.of(new Constant(DOUBLE, Double.NaN)))))
                .check(outputStats -> outputStats.symbolStats("a", DOUBLE, symbolStats -> symbolStats
                        .nullsFraction(0)
                        .lowValue(NEGATIVE_INFINITY)
                        .highValue(POSITIVE_INFINITY)
                        .distinctValuesCount(2)));
    }

    @Test
    public void testDivisionByZero()
    {
        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(pb.symbol("a", BIGINT)),
                                ImmutableList.of(ImmutableList.of(new Call(DIVIDE_INTEGER, ImmutableList.of(new Constant(INTEGER, 1L), new Constant(INTEGER, 0L)))))))
                .check(outputStats -> outputStats.equalTo(unknown()));
    }

    @Test
    public void testStatsForValuesNodeWithJustNulls()
    {
        PlanNodeStatsEstimate nullAStats = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(1)
                .addSymbolStatistics(new Symbol(DOUBLE, "a"), SymbolStatsEstimate.zero())
                .build();

        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(pb.symbol("a", DOUBLE)),
                                ImmutableList.of(
                                        ImmutableList.of(new Constant(DOUBLE, null)))))
                .check(outputStats -> outputStats.equalTo(nullAStats));

        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(pb.symbol("v", VarcharType.VARCHAR)),
                                ImmutableList.of(
                                        ImmutableList.of(new Constant(VarcharType.VARCHAR, null)))))
                .check(outputStats -> outputStats.equalTo(
                        PlanNodeStatsEstimate.builder()
                                .setOutputRowCount(1)
                                .addSymbolStatistics(new Symbol(VarcharType.VARCHAR, "v"), SymbolStatsEstimate.zero())
                                .build()));
    }

    @Test
    public void testStatsForEmptyValues()
    {
        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(pb.symbol("a", BIGINT)),
                                ImmutableList.of()))
                .check(outputStats -> outputStats.equalTo(
                        PlanNodeStatsEstimate.builder()
                                .setOutputRowCount(0)
                                .addSymbolStatistics(new Symbol(BIGINT, "a"), SymbolStatsEstimate.zero())
                                .build()));

        tester().assertStatsFor(pb -> pb
                        .values(ImmutableList.of(pb.symbol("v", VarcharType.VARCHAR)),
                                ImmutableList.of()))
                .check(outputStats -> outputStats.equalTo(
                        PlanNodeStatsEstimate.builder()
                                .setOutputRowCount(0)
                                .addSymbolStatistics(new Symbol(VarcharType.VARCHAR, "v"), SymbolStatsEstimate.zero())
                                .build()));
    }
}
