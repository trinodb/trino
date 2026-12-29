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
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.metadata.TestingMetadataManager;
import io.trino.security.AllowAllAccessControl;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;
import io.trino.transaction.TestingTransactionManager;
import io.trino.transaction.TransactionManager;
import io.trino.type.UnknownType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;

import static io.trino.operator.scalar.CharacterStringCasts.varcharToCharCast;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.ir.Cast.Kind.REINTERPRET;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.TransactionBuilder.transaction;
import static io.trino.type.DateTimes.longTimestamp;
import static java.lang.Double.NEGATIVE_INFINITY;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.lang.Long.MAX_VALUE;
import static java.lang.Long.MIN_VALUE;

public class TestScalarStatsCalculator
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction ADD_BIGINT = FUNCTIONS.resolveOperator(OperatorType.ADD, ImmutableList.of(BIGINT, BIGINT));
    private static final ResolvedFunction SUBTRACT_BIGINT = FUNCTIONS.resolveOperator(OperatorType.SUBTRACT, ImmutableList.of(BIGINT, BIGINT));
    private static final ResolvedFunction MULTIPLY_BIGINT = FUNCTIONS.resolveOperator(OperatorType.MULTIPLY, ImmutableList.of(BIGINT, BIGINT));
    private static final ResolvedFunction DIVIDE_BIGINT = FUNCTIONS.resolveOperator(OperatorType.DIVIDE, ImmutableList.of(BIGINT, BIGINT));
    private static final ResolvedFunction MODULO_BIGINT = FUNCTIONS.resolveOperator(OperatorType.MODULO, ImmutableList.of(BIGINT, BIGINT));

    private final TestingFunctionResolution functionResolution = new TestingFunctionResolution();
    private final ScalarStatsCalculator calculator = new ScalarStatsCalculator(functionResolution.getPlannerContext());
    private final Session session = testSessionBuilder().build();

    @Test
    public void testLiteral()
    {
        assertCalculate(new Constant(TINYINT, 7L))
                .distinctValuesCount(1.0)
                .lowValue(7)
                .highValue(7)
                .nullsFraction(0.0);

        assertCalculate(new Constant(SMALLINT, 8L))
                .distinctValuesCount(1.0)
                .lowValue(8)
                .highValue(8)
                .nullsFraction(0.0);

        assertCalculate(new Constant(INTEGER, 9L))
                .distinctValuesCount(1.0)
                .lowValue(9)
                .highValue(9)
                .nullsFraction(0.0);

        assertCalculate(new Constant(BIGINT, MAX_VALUE))
                .distinctValuesCount(1.0)
                .lowValue(Long.MAX_VALUE)
                .highValue(Long.MAX_VALUE)
                .nullsFraction(0.0);

        assertCalculate(new Constant(DOUBLE, 7.5))
                .distinctValuesCount(1.0)
                .lowValue(7.5)
                .highValue(7.5)
                .nullsFraction(0.0);

        assertCalculate(new Constant(DOUBLE, Double.NaN))
                .distinctValuesCount(1.0)
                .lowValueUnknown()
                .highValueUnknown()
                .nullsFraction(0.0);

        assertCalculate(new Constant(createDecimalType(3, 1), Decimals.valueOfShort(new BigDecimal("75.5"))))
                .distinctValuesCount(1.0)
                .lowValue(75.5)
                .highValue(75.5)
                .nullsFraction(0.0);

        assertCalculate(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("blah")))
                .distinctValuesCount(1.0)
                .lowValueUnknown()
                .highValueUnknown()
                .nullsFraction(0.0)
                .averageRowSize(4);

        assertCalculate(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("é-ab")))
                .averageRowSize(5);

        assertCalculate(new Constant(createCharType(10), varcharToCharCast(10, Slices.utf8Slice("ab   "))))
                .averageRowSize(2);

        assertCalculate(new Constant(UnknownType.UNKNOWN, null))
                .distinctValuesCount(0.0)
                .lowValueUnknown()
                .highValueUnknown()
                .nullsFraction(1.0);
    }

    @Test
    public void testFunctionCall()
    {
        assertCalculate(
                functionResolution
                        .functionCallBuilder("length")
                        .addArgument(createVarcharType(10), new Constant(createVarcharType(10), null))
                        .build())
                .distinctValuesCount(0.0)
                .lowValueUnknown()
                .highValueUnknown()
                .nullsFraction(1.0);

        assertCalculate(
                functionResolution
                        .functionCallBuilder("length")
                        .addArgument(createVarcharType(2), new Reference(createVarcharType(2), "x"))
                        .build(),
                PlanNodeStatsEstimate.unknown())
                .distinctValuesCountUnknown()
                .lowValueUnknown()
                .highValueUnknown()
                .nullsFractionUnknown();
    }

    @Test
    public void testVarbinaryConstant()
    {
        Expression expression = new Constant(VARBINARY, Slices.utf8Slice("ala ma kota"));

        assertCalculate(expression)
                .distinctValuesCount(1.0)
                .lowValueUnknown()
                .highValueUnknown()
                .nullsFraction(0.0)
                .averageRowSize(11);
    }

    @Test
    public void testNonStringConstantAverageRowSizeUnknown()
    {
        assertCalculate(new Constant(HYPER_LOG_LOG, HyperLogLog.newInstance(4096).serialize()))
                .dataSizeUnknown();
    }

    @Test
    public void testSymbolReference()
    {
        SymbolStatsEstimate xStats = SymbolStatsEstimate.builder()
                .setLowValue(-1)
                .setHighValue(10)
                .setDistinctValuesCount(4)
                .setNullsFraction(0.1)
                .setAverageRowSize(2.0)
                .build();
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(INTEGER, "x"), xStats)
                .build();

        assertCalculate(new Reference(INTEGER, "x"), inputStatistics).isEqualTo(xStats);
        assertCalculate(new Reference(INTEGER, "y"), inputStatistics).isEqualTo(SymbolStatsEstimate.unknown());
    }

    @Test
    public void testCastDoubleToBigint()
    {
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(DOUBLE, "a"), SymbolStatsEstimate.builder()
                        .setNullsFraction(0.3)
                        .setLowValue(1.6)
                        .setHighValue(17.3)
                        .setDistinctValuesCount(10)
                        .setAverageRowSize(2.0)
                        .build())
                .build();

        assertCalculate(
                new Cast(new Reference(DOUBLE, "a"), BIGINT),
                inputStatistics)
                .lowValue(2.0)
                .highValue(17.0)
                .distinctValuesCount(10)
                .nullsFraction(0.3)
                .averageRowSize(2.0);
    }

    @Test
    public void testCastDoubleToShortRange()
    {
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(DOUBLE, "a"), SymbolStatsEstimate.builder()
                        .setNullsFraction(0.3)
                        .setLowValue(1.6)
                        .setHighValue(3.3)
                        .setDistinctValuesCount(10)
                        .setAverageRowSize(2.0)
                        .build())
                .build();

        assertCalculate(
                new Cast(new Reference(DOUBLE, "a"), BIGINT),
                inputStatistics)
                .lowValue(2.0)
                .highValue(3.0)
                .distinctValuesCount(2)
                .nullsFraction(0.3)
                .averageRowSize(2.0);
    }

    @Test
    public void testCastDoubleToShortRangeUnknownDistinctValuesCount()
    {
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(DOUBLE, "a"), SymbolStatsEstimate.builder()
                        .setNullsFraction(0.3)
                        .setLowValue(1.6)
                        .setHighValue(3.3)
                        .setAverageRowSize(2.0)
                        .build())
                .build();

        assertCalculate(
                new Cast(new Reference(DOUBLE, "a"), BIGINT),
                inputStatistics)
                .lowValue(2.0)
                .highValue(3.0)
                .distinctValuesCountUnknown()
                .nullsFraction(0.3)
                .averageRowSize(2.0);
    }

    @Test
    public void testCastBigintToDouble()
    {
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(BIGINT, "a"), SymbolStatsEstimate.builder()
                        .setNullsFraction(0.3)
                        .setLowValue(2.0)
                        .setHighValue(10.0)
                        .setDistinctValuesCount(4)
                        .setAverageRowSize(2.0)
                        .build())
                .build();

        assertCalculate(
                new Cast(new Reference(BIGINT, "a"), DOUBLE),
                inputStatistics)
                .lowValue(2.0)
                .highValue(10.0)
                .distinctValuesCount(4)
                .nullsFraction(0.3)
                .averageRowSize(2.0);
    }

    @Test
    public void testCastUnknown()
    {
        assertCalculate(
                new Cast(new Reference(BIGINT, "a"), BIGINT),
                PlanNodeStatsEstimate.unknown())
                .lowValueUnknown()
                .highValueUnknown()
                .distinctValuesCountUnknown()
                .nullsFractionUnknown()
                .dataSizeUnknown();
    }

    @Test
    public void testCastKeepsRangeForSameStatsRepresentation()
    {
        assertCastFromRange(new Cast(new Reference(INTEGER, "a"), DOUBLE), 10, 100)
                .lowValue(10)
                .highValue(100)
                .distinctValuesCount(20)
                .nullsFraction(0.3)
                .averageRowSize(2.0);

        assertCastFromRange(new Cast(new Reference(BOOLEAN, "a"), INTEGER), 0, 1)
                .lowValue(0)
                .highValue(1);

        // epoch micros of 2019-01-01 and 2020-01-01
        assertCastFromRange(new Cast(new Reference(createTimestampType(3), "a"), createTimestampType(6)), 1_546_300_800_000_000L, 1_577_836_800_000_000L)
                .lowValue(1_546_300_800_000_000L)
                .highValue(1_577_836_800_000_000L);

        // epoch millis of 2019-01-01 and 2020-01-01
        assertCastFromRange(new Cast(new Reference(createTimestampWithTimeZoneType(3), "a"), createTimestampWithTimeZoneType(6)), 1_546_300_800_000L, 1_577_836_800_000L)
                .lowValue(1_546_300_800_000L)
                .highValue(1_577_836_800_000L);

        // epoch micros of 2019-01-01 and 2020-01-01
        assertCastFromRange(new Cast(new Reference(createTimestampType(6), "a"), createTimestampType(3)), 1_546_300_800_000_000L, 1_577_836_800_000_000L)
                .lowValue(1_546_300_800_000_000L)
                .highValue(1_577_836_800_000_000L);

        // epoch millis of 2019-01-01 and 2020-01-01
        assertCastFromRange(new Cast(new Reference(createTimestampWithTimeZoneType(6), "a"), createTimestampWithTimeZoneType(3)), 1_546_300_800_000L, 1_577_836_800_000L)
                .lowValue(1_546_300_800_000L)
                .highValue(1_577_836_800_000L);

        // REINTERPRET keeps the range even where a converting cast does not
        assertCastFromRange(new Cast(new Reference(DATE, "a"), DATE, REINTERPRET), 17_897, 18_262)
                .lowValue(17_897)
                .highValue(18_262);
    }

    @Test
    public void testCastDropsRangeForDifferentStatsRepresentation()
    {
        // epoch days of 2019-01-01 and 2020-01-01
        assertCastFromRange(new Cast(new Reference(DATE, "a"), createTimestampType(6)), 17_897, 18_262)
                .unknownRange()
                .distinctValuesCount(20)
                .nullsFraction(0.3)
                .averageRowSize(2.0);

        assertCastFromRange(new Cast(new Reference(createTimestampWithTimeZoneType(3), "a"), createTimestampType(3)), 1_546_300_800_000L, 1_577_836_800_000L)
                .unknownRange()
                .distinctValuesCount(20)
                .nullsFraction(0.3)
                .averageRowSize(2.0);

        assertCastFromRange(new Cast(new Reference(DATE, "a"), VarcharType.VARCHAR), 17_897, 18_262)
                .unknownRange()
                .distinctValuesCount(20)
                .nullsFraction(0.3)
                .averageRowSize(2.0);

        assertCastFromRange(new Cast(new Reference(INTEGER, "a"), BOOLEAN), 5, 10)
                .unknownRange()
                .distinctValuesCount(20)
                .nullsFraction(0.3)
                .averageRowSize(2.0);
    }

    @Test
    public void testCastKeepsEmptyRangeForDifferentStatsRepresentation()
    {
        assertCalculate(
                new Cast(new Reference(DATE, "a"), createTimestampType(6)),
                PlanNodeStatsEstimate.builder()
                        .addSymbolStatistics(new Symbol(DATE, "a"), SymbolStatsEstimate.zero())
                        .build())
                .empty();
    }

    private SymbolStatsAssertion assertCastFromRange(Cast cast, double lowValue, double highValue)
    {
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(cast.expression().type(), "a"), SymbolStatsEstimate.builder()
                        .setNullsFraction(0.3)
                        .setLowValue(lowValue)
                        .setHighValue(highValue)
                        .setDistinctValuesCount(20)
                        .setAverageRowSize(2.0)
                        .build())
                .build();

        return assertCalculate(cast, inputStatistics);
    }

    private SymbolStatsAssertion assertCalculate(Expression scalarExpression)
    {
        return assertCalculate(scalarExpression, PlanNodeStatsEstimate.unknown());
    }

    private SymbolStatsAssertion assertCalculate(Expression scalarExpression, PlanNodeStatsEstimate inputStatistics)
    {
        TransactionManager transactionManager = new TestingTransactionManager();
        Metadata metadata = TestingMetadataManager.builder().withTransactionManager(transactionManager).build();
        return transaction(transactionManager, metadata, new AllowAllAccessControl())
                .singleStatement()
                .execute(session, transactionSession -> {
                    return SymbolStatsAssertion.assertThat(calculator.calculate(scalarExpression, inputStatistics, transactionSession));
                });
    }

    @Test
    public void testNonDivideArithmeticBinaryExpression()
    {
        PlanNodeStatsEstimate relationStats = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(BIGINT, "x"), SymbolStatsEstimate.builder()
                        .setLowValue(-1)
                        .setHighValue(10)
                        .setDistinctValuesCount(4)
                        .setNullsFraction(0.1)
                        .setAverageRowSize(2.0)
                        .build())
                .addSymbolStatistics(new Symbol(BIGINT, "y"), SymbolStatsEstimate.builder()
                        .setLowValue(-2)
                        .setHighValue(5)
                        .setDistinctValuesCount(3)
                        .setNullsFraction(0.2)
                        .setAverageRowSize(2.0)
                        .build())
                .addSymbolStatistics(new Symbol(BIGINT, "unknown"), SymbolStatsEstimate.unknown())
                .setOutputRowCount(10)
                .build();

        assertCalculate(new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), relationStats)
                .distinctValuesCount(10.0)
                .lowValue(-3.0)
                .highValue(15.0)
                .nullsFraction(0.28)
                .averageRowSize(2.0);

        assertCalculate(new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "unknown"))), relationStats)
                .isEqualTo(SymbolStatsEstimate.unknown());
        assertCalculate(new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "unknown"), new Reference(BIGINT, "unknown"))), relationStats)
                .isEqualTo(SymbolStatsEstimate.unknown());

        assertCalculate(new Call(SUBTRACT_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), relationStats)
                .distinctValuesCount(10.0)
                .lowValue(-6.0)
                .highValue(12.0)
                .nullsFraction(0.28)
                .averageRowSize(2.0);

        assertCalculate(new Call(MULTIPLY_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), relationStats)
                .distinctValuesCount(10.0)
                .lowValue(-20.0)
                .highValue(50.0)
                .nullsFraction(0.28)
                .averageRowSize(2.0);

        // a corner such as -Inf + Inf or 0 * Inf is NaN
        assertCalculate(new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(NEGATIVE_INFINITY, 5, 3, POSITIVE_INFINITY))
                .lowValue(NEGATIVE_INFINITY)
                .highValue(POSITIVE_INFINITY);
        assertCalculate(new Call(MULTIPLY_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 10, 5, POSITIVE_INFINITY))
                .lowValue(0)
                .highValue(POSITIVE_INFINITY);
        assertCalculate(new Call(MULTIPLY_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 0, NEGATIVE_INFINITY, POSITIVE_INFINITY))
                .lowValue(NEGATIVE_INFINITY)
                .highValue(POSITIVE_INFINITY);
    }

    @Test
    public void testArithmeticBinaryWithAllNullsSymbol()
    {
        SymbolStatsEstimate allNullStats = SymbolStatsEstimate.zero();
        PlanNodeStatsEstimate relationStats = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(BIGINT, "x"), SymbolStatsEstimate.builder()
                        .setLowValue(-1)
                        .setHighValue(10)
                        .setDistinctValuesCount(4)
                        .setNullsFraction(0.1)
                        .setAverageRowSize(0)
                        .build())
                .addSymbolStatistics(new Symbol(BIGINT, "all_null"), allNullStats)
                .setOutputRowCount(10)
                .build();

        assertCalculate(new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "all_null"))), relationStats)
                .isEqualTo(allNullStats);
        assertCalculate(new Call(SUBTRACT_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "all_null"))), relationStats)
                .isEqualTo(allNullStats);
        assertCalculate(new Call(SUBTRACT_BIGINT, ImmutableList.of(new Reference(BIGINT, "all_null"), new Reference(BIGINT, "x"))), relationStats)
                .isEqualTo(allNullStats);
        assertCalculate(new Call(MULTIPLY_BIGINT, ImmutableList.of(new Reference(BIGINT, "all_null"), new Reference(BIGINT, "x"))), relationStats)
                .isEqualTo(allNullStats);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "all_null"))), relationStats)
                .isEqualTo(allNullStats);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "all_null"), new Reference(BIGINT, "x"))), relationStats)
                .isEqualTo(allNullStats);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "all_null"))), relationStats)
                .isEqualTo(allNullStats);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "all_null"), new Reference(BIGINT, "x"))), relationStats)
                .isEqualTo(allNullStats);
    }

    @Test
    public void testDivideArithmeticBinaryExpression()
    {
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-11, -3, -5, -4)).lowValue(0.6).highValue(2.75);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-11, -3, -5, 4)).lowValue(NEGATIVE_INFINITY).highValue(POSITIVE_INFINITY);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-11, -3, 4, 5)).lowValue(-2.75).highValue(-0.6);

        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-11, 0, -5, -4)).lowValue(0).highValue(2.75);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-11, 0, -5, 4)).lowValue(NEGATIVE_INFINITY).highValue(POSITIVE_INFINITY);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-11, 0, 4, 5)).lowValue(-2.75).highValue(0);

        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-11, 3, -5, -4)).lowValue(-0.75).highValue(2.75);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-11, 3, -5, 4)).lowValue(NEGATIVE_INFINITY).highValue(POSITIVE_INFINITY);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-11, 3, 4, 5)).lowValue(-2.75).highValue(0.75);

        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 3, -5, -4)).lowValue(-0.75).highValue(0);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 3, -5, 4)).lowValue(NEGATIVE_INFINITY).highValue(POSITIVE_INFINITY);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 3, 4, 5)).lowValue(0).highValue(0.75);

        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(3, 11, -5, -4)).lowValue(-2.75).highValue(-0.6);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(3, 11, -5, 4)).lowValue(NEGATIVE_INFINITY).highValue(POSITIVE_INFINITY);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(3, 11, 4, 5)).lowValue(0.6).highValue(2.75);

        // divisor range starting at +0.0
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(1, 10, 0, 5)).lowValue(0.2).highValue(POSITIVE_INFINITY);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 10, 0, 5)).lowValue(0).highValue(POSITIVE_INFINITY); // 0 / 0 corner

        // divisor range ending at zero, starting at -0.0, or only zero
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(1, 10, -5, 0)).lowValue(NEGATIVE_INFINITY).highValue(POSITIVE_INFINITY);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(1, 10, -0.0, 5)).lowValue(NEGATIVE_INFINITY).highValue(POSITIVE_INFINITY);
        assertCalculate(new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(1, 10, 0, 0)).lowValue(NEGATIVE_INFINITY).highValue(POSITIVE_INFINITY);
    }

    @Test
    public void testModuloArithmeticBinaryExpression()
    {
        // negative
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-1, 0, -6, -4)).lowValue(-1).highValue(0);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-5, 0, -6, -4)).lowValue(-5).highValue(0);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-8, 0, -6, -4)).lowValue(-6).highValue(0);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-8, 0, -6, -4)).lowValue(-6).highValue(0);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-8, 0, -6, 4)).lowValue(-6).highValue(0);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-8, 0, -6, 6)).lowValue(-6).highValue(0);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-8, 0, 4, 6)).lowValue(-6).highValue(0);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-1, 0, 4, 6)).lowValue(-1).highValue(0);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-5, 0, 4, 6)).lowValue(-5).highValue(0);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-8, 0, 4, 6)).lowValue(-6).highValue(0);

        // positive
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 5, -6, -4)).lowValue(0).highValue(5);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 8, -6, -4)).lowValue(0).highValue(6);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 1, -6, 4)).lowValue(0).highValue(1);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 5, -6, 4)).lowValue(0).highValue(5);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 8, -6, 4)).lowValue(0).highValue(6);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 1, 4, 6)).lowValue(0).highValue(1);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 5, 4, 6)).lowValue(0).highValue(5);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(0, 8, 4, 6)).lowValue(0).highValue(6);

        // mix
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-1, 1, -6, -4)).lowValue(-1).highValue(1);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-1, 5, -6, -4)).lowValue(-1).highValue(5);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-5, 1, -6, -4)).lowValue(-5).highValue(1);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-5, 5, -6, -4)).lowValue(-5).highValue(5);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-5, 8, -6, -4)).lowValue(-5).highValue(6);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-8, 5, -6, -4)).lowValue(-6).highValue(5);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-8, 8, -6, -4)).lowValue(-6).highValue(6);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-1, 1, -6, 4)).lowValue(-1).highValue(1);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-1, 5, -6, 4)).lowValue(-1).highValue(5);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-5, 1, -6, 4)).lowValue(-5).highValue(1);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-5, 5, -6, 4)).lowValue(-5).highValue(5);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-5, 8, -6, 4)).lowValue(-5).highValue(6);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-8, 5, -6, 4)).lowValue(-6).highValue(5);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-8, 8, -6, 4)).lowValue(-6).highValue(6);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-1, 1, 4, 6)).lowValue(-1).highValue(1);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-1, 5, 4, 6)).lowValue(-1).highValue(5);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-5, 1, 4, 6)).lowValue(-5).highValue(1);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-5, 5, 4, 6)).lowValue(-5).highValue(5);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-5, 8, 4, 6)).lowValue(-5).highValue(6);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-8, 5, 4, 6)).lowValue(-6).highValue(5);
        assertCalculate(new Call(MODULO_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), xyStats(-8, 8, 4, 6)).lowValue(-6).highValue(6);
    }

    private PlanNodeStatsEstimate xyStats(double lowX, double highX, double lowY, double highY)
    {
        return PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(BIGINT, "x"), SymbolStatsEstimate.builder()
                        .setLowValue(lowX)
                        .setHighValue(highX)
                        .build())
                .addSymbolStatistics(new Symbol(BIGINT, "y"), SymbolStatsEstimate.builder()
                        .setLowValue(lowY)
                        .setHighValue(highY)
                        .build())
                .build();
    }

    @Test
    public void testCoalesceExpression()
    {
        PlanNodeStatsEstimate relationStats = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(INTEGER, "x"), SymbolStatsEstimate.builder()
                        .setLowValue(-1)
                        .setHighValue(10)
                        .setDistinctValuesCount(4)
                        .setNullsFraction(0.1)
                        .setAverageRowSize(2.0)
                        .build())
                .addSymbolStatistics(new Symbol(INTEGER, "y"), SymbolStatsEstimate.builder()
                        .setLowValue(-2)
                        .setHighValue(5)
                        .setDistinctValuesCount(3)
                        .setNullsFraction(0.2)
                        .setAverageRowSize(2.0)
                        .build())
                .addSymbolStatistics(new Symbol(INTEGER, "all_null"), SymbolStatsEstimate.builder()
                        .setNullsFraction(1)
                        .build())
                .setOutputRowCount(10)
                .build();

        assertCalculate(new Coalesce(new Reference(INTEGER, "x"), new Reference(INTEGER, "all_null")), relationStats)
                .distinctValuesCount(4)
                .lowValue(-1)
                .highValue(10)
                .nullsFraction(0.1)
                .averageRowSize(2.0);

        assertCalculate(new Coalesce(new Reference(INTEGER, "x"), new Reference(INTEGER, "y")), relationStats)
                .distinctValuesCount(5)
                .lowValue(-2)
                .highValue(10)
                .nullsFraction(0.02)
                .averageRowSize(2.0);

        assertCalculate(new Coalesce(new Reference(INTEGER, "y"), new Reference(INTEGER, "x")), relationStats)
                .distinctValuesCount(5)
                .lowValue(-2)
                .highValue(10)
                .nullsFraction(0.02)
                .averageRowSize(2.0);
    }

    @Test
    public void testCaseWithConstantBranches()
    {
        Expression expression = new Case(
                ImmutableList.of(
                        new WhenClause(new Reference(BOOLEAN, "p"), new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a"))),
                        new WhenClause(new Reference(BOOLEAN, "q"), new Constant(VarcharType.VARCHAR, Slices.utf8Slice("bb")))),
                new Constant(VarcharType.VARCHAR, Slices.utf8Slice("c")));

        assertCalculate(expression, PlanNodeStatsEstimate.builder().setOutputRowCount(10).build())
                .distinctValuesCount(3)
                .nullsFraction(0)
                .averageRowSize(2);

        assertCalculate(expression, PlanNodeStatsEstimate.builder().setOutputRowCount(2).build())
                .distinctValuesCount(2);
    }

    @Test
    public void testCaseWithNullDefault()
    {
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder().setOutputRowCount(10).build();

        Expression varcharExpression = new Case(
                ImmutableList.of(new WhenClause(new Reference(BOOLEAN, "p"), new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a")))),
                new Constant(VarcharType.VARCHAR, null));

        assertCalculate(varcharExpression, inputStatistics)
                .distinctValuesCount(1)
                .nullsFractionUnknown()
                .averageRowSize(1);

        Expression bigintExpression = new Case(
                ImmutableList.of(new WhenClause(new Reference(BOOLEAN, "p"), new Constant(BIGINT, 5L))),
                new Constant(BIGINT, null));

        assertCalculate(bigintExpression, inputStatistics)
                .distinctValuesCount(1)
                .lowValue(5)
                .highValue(5)
                .nullsFractionUnknown();
    }

    @Test
    public void testCaseWithAllNullBranches()
    {
        Expression expression = new Case(
                ImmutableList.of(new WhenClause(new Reference(BOOLEAN, "p"), new Constant(VarcharType.VARCHAR, null))),
                new Constant(VarcharType.VARCHAR, null));

        assertCalculate(expression, PlanNodeStatsEstimate.builder().setOutputRowCount(10).build())
                .isEqualTo(SymbolStatsEstimate.builder()
                        .setDistinctValuesCount(0)
                        .setNullsFraction(1)
                        .build());
    }

    @Test
    public void testCaseWithColumnBranch()
    {
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(BIGINT, "x"), SymbolStatsEstimate.builder()
                        .setDistinctValuesCount(4)
                        .setNullsFraction(0.1)
                        .build())
                .setOutputRowCount(10)
                .build();

        Expression expression = new Case(
                ImmutableList.of(new WhenClause(new Reference(BOOLEAN, "p"), new Constant(BIGINT, 20L))),
                new Reference(BIGINT, "x"));

        assertCalculate(expression, inputStatistics)
                .distinctValuesCount(5)
                .nullsFractionUnknown();
    }

    @Test
    public void testCaseWithDuplicateBranches()
    {
        Expression expression = new Case(
                ImmutableList.of(new WhenClause(new Reference(BOOLEAN, "p"), new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a")))),
                new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a")));

        assertCalculate(expression, PlanNodeStatsEstimate.builder().setOutputRowCount(10).build())
                .distinctValuesCount(1);
    }

    @Test
    public void testCaseWithUnknownBranch()
    {
        Expression expression = new Case(
                ImmutableList.of(new WhenClause(new Reference(BOOLEAN, "p"), new Constant(BIGINT, 20L))),
                new Reference(BIGINT, "x"));

        assertCalculate(expression, PlanNodeStatsEstimate.builder().setOutputRowCount(10).build())
                .isEqualTo(SymbolStatsEstimate.unknown());
    }

    @Test
    public void testMatchWithConstantBranches()
    {
        Expression expression = new Match(
                new Reference(BIGINT, "x"),
                ImmutableList.of(
                        new MatchClause(new Lambda(ImmutableList.of(new Symbol(BIGINT, "v")), new Constant(BOOLEAN, true)), new Constant(BIGINT, 5L)),
                        new MatchClause(new Lambda(ImmutableList.of(new Symbol(BIGINT, "v")), new Constant(BOOLEAN, false)), new Constant(BIGINT, 8L))),
                new Constant(BIGINT, 2L));

        assertCalculate(expression, PlanNodeStatsEstimate.builder().setOutputRowCount(10).build())
                .distinctValuesCount(3)
                .lowValue(2)
                .highValue(8)
                .nullsFraction(0);
    }

    @Test
    public void testDateTruncUnitsOfDate()
    {
        Reference value = new Reference(DATE, "d");
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(DATE, "d"), SymbolStatsEstimate.builder()
                        .setLowValue(LocalDate.of(2019, 11, 20).toEpochDay())
                        .setHighValue(LocalDate.of(2020, 2, 3).toEpochDay())
                        .setDistinctValuesCount(300)
                        .setNullsFraction(0.1)
                        .build())
                .setOutputRowCount(1000)
                .build();

        assertDateTrunc("day", value, inputStatistics, LocalDate.of(2019, 11, 20).toEpochDay(), LocalDate.of(2020, 2, 3).toEpochDay(), 76);
        // 2019-11-20 is a Wednesday and 2020-02-03 a Monday
        assertDateTrunc("week", value, inputStatistics, LocalDate.of(2019, 11, 18).toEpochDay(), LocalDate.of(2020, 2, 3).toEpochDay(), 12);
        assertDateTrunc("month", value, inputStatistics, LocalDate.of(2019, 11, 1).toEpochDay(), LocalDate.of(2020, 2, 1).toEpochDay(), 4);
        assertDateTrunc("quarter", value, inputStatistics, LocalDate.of(2019, 10, 1).toEpochDay(), LocalDate.of(2020, 1, 1).toEpochDay(), 2);
        assertDateTrunc("YEAR", value, inputStatistics, LocalDate.of(2019, 1, 1).toEpochDay(), LocalDate.of(2020, 1, 1).toEpochDay(), 2);
    }

    @Test
    public void testDateTruncUnitsOfTimestamp()
    {
        Reference value = new Reference(TIMESTAMP_MICROS, "t");
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(TIMESTAMP_MICROS, "t"), SymbolStatsEstimate.builder()
                        .setLowValue(epochMicros(LocalDateTime.of(2019, 11, 20, 10, 15, 30, 123_456_000)))
                        .setHighValue(epochMicros(LocalDateTime.of(2020, 2, 3, 14, 45, 50, 987_654_000)))
                        .setDistinctValuesCount(1_000_000)
                        .setNullsFraction(0.195)
                        .build())
                .setOutputRowCount(2_000_000)
                .build();

        assertDateTrunc("hour", value, inputStatistics, epochMicros(LocalDateTime.of(2019, 11, 20, 10, 0)), epochMicros(LocalDateTime.of(2020, 2, 3, 14, 0)), 1805);
        assertDateTrunc("day", value, inputStatistics, epochMicros(LocalDateTime.of(2019, 11, 20, 0, 0)), epochMicros(LocalDateTime.of(2020, 2, 3, 0, 0)), 76);
        // 2019-11-20 is a Wednesday and 2020-02-03 a Monday
        assertDateTrunc("week", value, inputStatistics, epochMicros(LocalDateTime.of(2019, 11, 18, 0, 0)), epochMicros(LocalDateTime.of(2020, 2, 3, 0, 0)), 12);
        assertDateTrunc("month", value, inputStatistics, epochMicros(LocalDateTime.of(2019, 11, 1, 0, 0)), epochMicros(LocalDateTime.of(2020, 2, 1, 0, 0)), 4);
        assertDateTrunc("quarter", value, inputStatistics, epochMicros(LocalDateTime.of(2019, 10, 1, 0, 0)), epochMicros(LocalDateTime.of(2020, 1, 1, 0, 0)), 2);
        assertDateTrunc("year", value, inputStatistics, epochMicros(LocalDateTime.of(2019, 1, 1, 0, 0)), epochMicros(LocalDateTime.of(2020, 1, 1, 0, 0)), 2);
    }

    @Test
    public void testDateTruncNdvCappedByValueNdv()
    {
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(DATE, "d"), SymbolStatsEstimate.builder()
                        .setLowValue(LocalDate.of(2013, 1, 1).toEpochDay())
                        .setHighValue(LocalDate.of(2050, 12, 31).toEpochDay())
                        .setDistinctValuesCount(5)
                        .setNullsFraction(0)
                        .build())
                .setOutputRowCount(1000)
                .build();

        assertCalculate(dateTrunc("year", new Reference(DATE, "d")), inputStatistics)
                .lowValue(LocalDate.of(2013, 1, 1).toEpochDay())
                .highValue(LocalDate.of(2050, 1, 1).toEpochDay())
                .distinctValuesCount(5)
                .nullsFraction(0);
    }

    @Test
    public void testDateTruncUnknownValueDistinctValuesCount()
    {
        SymbolStatsEstimate valueStatistics = SymbolStatsEstimate.builder()
                .setLowValue(LocalDate.of(2013, 1, 15).toEpochDay())
                .setHighValue(LocalDate.of(2013, 12, 20).toEpochDay())
                .setNullsFraction(0)
                .build();
        Expression expression = dateTrunc("month", new Reference(DATE, "d"));

        assertCalculate(expression, PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(DATE, "d"), valueStatistics)
                .setOutputRowCount(1000)
                .build())
                .distinctValuesCount(12);

        assertCalculate(expression, PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(DATE, "d"), valueStatistics)
                .setOutputRowCount(5)
                .build())
                .distinctValuesCount(5);
    }

    @Test
    public void testDateTruncOfTimestampOutsideTimestampRange()
    {
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(TIMESTAMP_MICROS, "t"), SymbolStatsEstimate.builder()
                        .setLowValue(MIN_VALUE)
                        .setHighValue(0)
                        .setDistinctValuesCount(10)
                        .setNullsFraction(0.1)
                        .build())
                .setOutputRowCount(1000)
                .build();

        assertCalculate(dateTrunc("year", new Reference(TIMESTAMP_MICROS, "t")), inputStatistics)
                .lowValueUnknown()
                .highValueUnknown()
                .distinctValuesCount(10)
                .nullsFraction(0.1);
    }

    @Test
    public void testDateTruncOfDateOutsideDateRange()
    {
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(DATE, "d"), SymbolStatsEstimate.builder()
                        .setLowValue(-1e15)
                        .setHighValue(0)
                        .setDistinctValuesCount(10)
                        .setNullsFraction(0.1)
                        .build())
                .setOutputRowCount(1000)
                .build();

        assertCalculate(dateTrunc("year", new Reference(DATE, "d")), inputStatistics)
                .lowValueUnknown()
                .highValueUnknown()
                .distinctValuesCount(10)
                .nullsFraction(0.1);
    }

    @Test
    public void testDateTruncOfUnknownRange()
    {
        assertCalculate(dateTrunc("year", new Reference(TIMESTAMP_MICROS, "t")), PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(TIMESTAMP_MICROS, "t"), SymbolStatsEstimate.builder()
                        .setLowValue(epochMicros(LocalDateTime.of(2019, 1, 1, 0, 0)))
                        .setDistinctValuesCount(10)
                        .setNullsFraction(0.1)
                        .build())
                .setOutputRowCount(1000)
                .build())
                .lowValueUnknown()
                .highValueUnknown()
                .distinctValuesCount(10)
                .nullsFraction(0.1);
    }

    @Test
    public void testDateTruncOfAllNullValues()
    {
        assertCalculate(dateTrunc("month", new Reference(DATE, "d")), PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(DATE, "d"), SymbolStatsEstimate.zero())
                .setOutputRowCount(1000)
                .build())
                .empty();
    }

    @Test
    public void testDateTruncOfUnsupportedArguments()
    {
        PlanNodeStatsEstimate inputStatistics = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(DATE, "d"), SymbolStatsEstimate.builder()
                        .setLowValue(LocalDate.of(2013, 1, 15).toEpochDay())
                        .setHighValue(LocalDate.of(2013, 12, 20).toEpochDay())
                        .setDistinctValuesCount(300)
                        .setNullsFraction(0.1)
                        .build())
                .addSymbolStatistics(new Symbol(TIMESTAMP_MICROS, "t"), SymbolStatsEstimate.builder()
                        .setLowValue(0)
                        .setHighValue(1_000_000_000)
                        .setDistinctValuesCount(300)
                        .setNullsFraction(0.1)
                        .build())
                .addSymbolStatistics(new Symbol(TIMESTAMP_TZ_MILLIS, "tz"), SymbolStatsEstimate.builder()
                        .setLowValue(0)
                        .setHighValue(1_000_000_000)
                        .setDistinctValuesCount(300)
                        .setNullsFraction(0.1)
                        .build())
                .setOutputRowCount(1000)
                .build();

        assertCalculate(dateTrunc(new Reference(createVarcharType(5), "unit"), new Reference(DATE, "d")), inputStatistics)
                .isEqualTo(SymbolStatsEstimate.unknown());
        assertCalculate(dateTrunc("hour", new Reference(DATE, "d")), inputStatistics)
                .isEqualTo(SymbolStatsEstimate.unknown());
        assertCalculate(dateTrunc("month", new Reference(TIMESTAMP_TZ_MILLIS, "tz")), inputStatistics)
                .isEqualTo(SymbolStatsEstimate.unknown());
        assertCalculate(dateTrunc("foo", new Reference(TIMESTAMP_MICROS, "t")), inputStatistics)
                .isEqualTo(SymbolStatsEstimate.unknown());
        // unit is null: the call folds to a null constant
        assertCalculate(dateTrunc(new Constant(createVarcharType(5), null), new Reference(DATE, "d")), inputStatistics)
                .distinctValuesCount(0)
                .nullsFraction(1);
        // value is a constant: the call folds to a constant, here with an unknown row count
        assertCalculate(dateTrunc("month", new Constant(DATE, LocalDate.of(2013, 5, 17).toEpochDay())))
                .distinctValuesCount(1)
                .nullsFraction(0);
    }

    private void assertDateTrunc(String unit, Reference value, PlanNodeStatsEstimate inputStatistics, double expectedLowValue, double expectedHighValue, double expectedDistinctValuesCount)
    {
        assertCalculate(dateTrunc(unit, value), inputStatistics)
                .lowValue(expectedLowValue)
                .highValue(expectedHighValue)
                .distinctValuesCount(expectedDistinctValuesCount)
                .nullsFraction(inputStatistics.getSymbolStatistics(new Symbol(value.type(), value.name())).getNullsFraction());
    }

    private Call dateTrunc(String unit, Expression value)
    {
        return dateTrunc(new Constant(createVarcharType(unit.length()), Slices.utf8Slice(unit)), value);
    }

    private Call dateTrunc(Expression unit, Expression value)
    {
        return functionResolution
                .functionCallBuilder("date_trunc")
                .addArgument(unit.type(), unit)
                .addArgument(value.type(), value)
                .build();
    }

    private static long epochMicros(LocalDateTime dateTime)
    {
        return longTimestamp(dateTime).getEpochMicros();
    }
}
