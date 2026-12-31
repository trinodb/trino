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
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.json.JsonItems;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.metadata.TestingMetadataManager;
import io.trino.plugin.base.util.JsonTypeUtil;
import io.trino.security.AllowAllAccessControl;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.VarcharType;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.transaction.TestingTransactionManager;
import io.trino.transaction.TransactionManager;
import io.trino.type.LikePattern;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.function.Consumer;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.FILTER_CONJUNCTION_INDEPENDENCE_FACTOR;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.between;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.TestingPlannerContext.plannerContextBuilder;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.TransactionBuilder.transaction;
import static io.trino.type.JsonType.JSON;
import static io.trino.type.LikeFunctions.LIKE_FUNCTION_NAME;
import static io.trino.type.LikePatternType.LIKE_PATTERN;
import static java.lang.Double.NEGATIVE_INFINITY;
import static java.lang.Double.NaN;
import static java.lang.Double.POSITIVE_INFINITY;

public class TestFilterStatsCalculator
{
    private static final TestingTransactionManager TRANSACTION_MANAGER = new TestingTransactionManager();
    private static final PlannerContext PLANNER_CONTEXT = plannerContextBuilder()
            .withTransactionManager(TRANSACTION_MANAGER)
            .build();
    private static final VarcharType MEDIUM_VARCHAR_TYPE = createVarcharType(100);

    private final SymbolStatsEstimate xStats = SymbolStatsEstimate.builder()
            .setAverageRowSize(4.0)
            .setDistinctValuesCount(40.0)
            .setLowValue(-10.0)
            .setHighValue(10.0)
            .setNullsFraction(0.25)
            .build();
    private final SymbolStatsEstimate yStats = SymbolStatsEstimate.builder()
            .setAverageRowSize(4.0)
            .setDistinctValuesCount(20.0)
            .setLowValue(0.0)
            .setHighValue(5.0)
            .setNullsFraction(0.5)
            .build();
    private final SymbolStatsEstimate zStats = SymbolStatsEstimate.builder()
            .setAverageRowSize(4.0)
            .setDistinctValuesCount(5.0)
            .setLowValue(-100.0)
            .setHighValue(100.0)
            .setNullsFraction(0.1)
            .build();
    private final SymbolStatsEstimate leftOpenStats = SymbolStatsEstimate.builder()
            .setAverageRowSize(4.0)
            .setDistinctValuesCount(50.0)
            .setLowValue(NEGATIVE_INFINITY)
            .setHighValue(15.0)
            .setNullsFraction(0.1)
            .build();
    private final SymbolStatsEstimate rightOpenStats = SymbolStatsEstimate.builder()
            .setAverageRowSize(4.0)
            .setDistinctValuesCount(50.0)
            .setLowValue(-15.0)
            .setHighValue(POSITIVE_INFINITY)
            .setNullsFraction(0.1)
            .build();
    private final SymbolStatsEstimate unknownRangeStats = SymbolStatsEstimate.builder()
            .setAverageRowSize(4.0)
            .setDistinctValuesCount(50.0)
            .setLowValue(NEGATIVE_INFINITY)
            .setHighValue(POSITIVE_INFINITY)
            .setNullsFraction(0.1)
            .build();
    private final SymbolStatsEstimate emptyRangeStats = SymbolStatsEstimate.builder()
            .setAverageRowSize(0.0)
            .setDistinctValuesCount(0.0)
            .setLowValue(NaN)
            .setHighValue(NaN)
            .setNullsFraction(NaN)
            .build();
    private final SymbolStatsEstimate mediumVarcharStats = SymbolStatsEstimate.builder()
            .setAverageRowSize(85.0)
            .setDistinctValuesCount(165)
            .setLowValue(NEGATIVE_INFINITY)
            .setHighValue(POSITIVE_INFINITY)
            .setNullsFraction(0.34)
            .build();
    private final FilterStatsCalculator statsCalculator = new FilterStatsCalculator(PLANNER_CONTEXT, new ScalarStatsCalculator(PLANNER_CONTEXT), new StatsNormalizer());
    private final PlanNodeStatsEstimate standardInputStatistics = PlanNodeStatsEstimate.builder()
            .addSymbolStatistics(new Symbol(DOUBLE, "x"), xStats)
            .addSymbolStatistics(new Symbol(DOUBLE, "y"), yStats)
            .addSymbolStatistics(new Symbol(DOUBLE, "z"), zStats)
            .addSymbolStatistics(new Symbol(DOUBLE, "leftOpen"), leftOpenStats)
            .addSymbolStatistics(new Symbol(DOUBLE, "rightOpen"), rightOpenStats)
            .addSymbolStatistics(new Symbol(DOUBLE, "unknownRange"), unknownRangeStats)
            .addSymbolStatistics(new Symbol(DOUBLE, "emptyRange"), emptyRangeStats)
            .addSymbolStatistics(new Symbol(MEDIUM_VARCHAR_TYPE, "mediumVarchar"), mediumVarcharStats)
            .setOutputRowCount(1000.0)
            .build();
    private final PlanNodeStatsEstimate zeroStatistics = PlanNodeStatsEstimate.builder()
            .addSymbolStatistics(new Symbol(DOUBLE, "x"), SymbolStatsEstimate.zero())
            .addSymbolStatistics(new Symbol(DOUBLE, "y"), SymbolStatsEstimate.zero())
            .addSymbolStatistics(new Symbol(DOUBLE, "z"), SymbolStatsEstimate.zero())
            .addSymbolStatistics(new Symbol(DOUBLE, "leftOpen"), SymbolStatsEstimate.zero())
            .addSymbolStatistics(new Symbol(DOUBLE, "rightOpen"), SymbolStatsEstimate.zero())
            .addSymbolStatistics(new Symbol(DOUBLE, "unknownRange"), SymbolStatsEstimate.zero())
            .addSymbolStatistics(new Symbol(DOUBLE, "emptyRange"), SymbolStatsEstimate.zero())
            .addSymbolStatistics(new Symbol(MEDIUM_VARCHAR_TYPE, "mediumVarchar"), SymbolStatsEstimate.zero())
            .setOutputRowCount(0)
            .build();
    private final Session session = testSessionBuilder().build();

    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction JSON_ARRAY_CONTAINS = FUNCTIONS.resolveFunction("json_array_contains", fromTypes(JSON, DOUBLE));
    private static final ResolvedFunction SIN = FUNCTIONS.resolveFunction("sin", fromTypes(DOUBLE));
    private static final ResolvedFunction RANDOM = FUNCTIONS.resolveFunction("random", ImmutableList.of());
    private static final ResolvedFunction IS_NAN = FUNCTIONS.resolveFunction("is_nan", fromTypes(DOUBLE));
    private static final ResolvedFunction ADD_DOUBLE = FUNCTIONS.resolveOperator(OperatorType.ADD, ImmutableList.of(DOUBLE, DOUBLE));
    private static final ResolvedFunction SUBTRACT_DOUBLE = FUNCTIONS.resolveOperator(OperatorType.SUBTRACT, ImmutableList.of(DOUBLE, DOUBLE));
    private static final ResolvedFunction MULTIPLY_DOUBLE = FUNCTIONS.resolveOperator(OperatorType.MULTIPLY, ImmutableList.of(DOUBLE, DOUBLE));
    private static final ResolvedFunction NEGATION_DOUBLE = FUNCTIONS.resolveOperator(OperatorType.NEGATION, ImmutableList.of(DOUBLE));

    @Test
    public void testBooleanLiteralStats()
    {
        assertExpression(TRUE).equalTo(standardInputStatistics);
        assertExpression(FALSE).equalTo(zeroStatistics);
        assertExpression(new Constant(BOOLEAN, null)).equalTo(zeroStatistics);
    }

    @Test
    public void testComparison()
    {
        double lessThan3Rows = 487.5;
        assertExpression(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 3.0)))
                .outputRowsCount(lessThan3Rows)
                .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                        symbolAssert.averageRowSize(4.0)
                                .lowValue(-10)
                                .highValue(3)
                                .distinctValuesCount(26)
                                .nullsFraction(0.0));

        assertExpression(comparison(GREATER_THAN, new Call(NEGATION_DOUBLE, ImmutableList.of(new Reference(DOUBLE, "x"))), new Constant(DOUBLE, -3.0)))
                .outputRowsCount(lessThan3Rows);

        for (Expression minusThree : ImmutableList.of(
                new Constant(createDecimalType(3), Decimals.valueOfShort(new BigDecimal("-3"))),
                new Constant(DOUBLE, -3.0),
                new Call(SUBTRACT_DOUBLE, ImmutableList.of(new Constant(DOUBLE, 4.0), new Constant(DOUBLE, 7.0))),
                new Cast(new Constant(INTEGER, -3L), createDecimalType(7, 3)))) {
            assertExpression(comparison(EQUAL, new Reference(DOUBLE, "x"), new Cast(minusThree, DOUBLE)))
                    .outputRowsCount(18.75)
                    .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                            symbolAssert.averageRowSize(4.0)
                                    .lowValue(-3)
                                    .highValue(-3)
                                    .distinctValuesCount(1)
                                    .nullsFraction(0.0));

            assertExpression(comparison(EQUAL, new Cast(minusThree, DOUBLE), new Reference(DOUBLE, "x")))
                    .outputRowsCount(18.75)
                    .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                            symbolAssert.averageRowSize(4.0)
                                    .lowValue(-3)
                                    .highValue(-3)
                                    .distinctValuesCount(1)
                                    .nullsFraction(0.0));

            assertExpression(comparison(
                    EQUAL,
                    new Coalesce(
                            new Call(MULTIPLY_DOUBLE, ImmutableList.of(new Reference(DOUBLE, "x"), new Constant(DOUBLE, null))),
                            new Reference(DOUBLE, "x")),
                    new Cast(minusThree, DOUBLE)))
                    .outputRowsCount(18.75)
                    .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                            symbolAssert.averageRowSize(4.0)
                                    .lowValue(-3)
                                    .highValue(-3)
                                    .distinctValuesCount(1)
                                    .nullsFraction(0.0));

            assertExpression(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Cast(minusThree, DOUBLE)))
                    .outputRowsCount(262.5)
                    .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                            symbolAssert.averageRowSize(4.0)
                                    .lowValue(-10)
                                    .highValue(-3)
                                    .distinctValuesCount(14)
                                    .nullsFraction(0.0));

            assertExpression(comparison(GREATER_THAN, new Cast(minusThree, DOUBLE), new Reference(DOUBLE, "x")))
                    .outputRowsCount(262.5)
                    .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                            symbolAssert.averageRowSize(4.0)
                                    .lowValue(-10)
                                    .highValue(-3)
                                    .distinctValuesCount(14)
                                    .nullsFraction(0.0));
        }
    }

    @Test
    public void testInequalityComparisonApproximation()
    {
        assertExpression(comparison(GREATER_THAN, new Reference(DOUBLE, "x"), new Reference(DOUBLE, "emptyRange")))
                .outputRowsCount(0);

        assertExpression(comparison(GREATER_THAN, new Reference(DOUBLE, "x"), new Call(ADD_DOUBLE, ImmutableList.of(new Reference(DOUBLE, "y"), new Constant(DOUBLE, 20.0)))))
                .outputRowsCount(0);
        assertExpression(comparison(GREATER_THAN_OR_EQUAL, new Reference(DOUBLE, "x"), new Call(ADD_DOUBLE, ImmutableList.of(new Reference(DOUBLE, "y"), new Constant(DOUBLE, 20.0)))))
                .outputRowsCount(0);
        assertExpression(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Call(SUBTRACT_DOUBLE, ImmutableList.of(new Reference(DOUBLE, "y"), new Constant(DOUBLE, 25.0)))))
                .outputRowsCount(0);
        assertExpression(comparison(LESS_THAN_OR_EQUAL, new Reference(DOUBLE, "x"), new Call(SUBTRACT_DOUBLE, ImmutableList.of(new Reference(DOUBLE, "y"), new Constant(DOUBLE, 25.0)))))
                .outputRowsCount(0);

        double nullsFractionY = 0.5;
        double inputRowCount = standardInputStatistics.getOutputRowCount();
        double nonNullRowCount = inputRowCount * (1 - nullsFractionY);
        SymbolStatsEstimate nonNullStatsX = xStats.mapNullsFraction(_ -> 0.0);
        assertExpression(comparison(GREATER_THAN, new Reference(DOUBLE, "x"), new Call(SUBTRACT_DOUBLE, ImmutableList.of(new Reference(DOUBLE, "y"), new Constant(DOUBLE, 25.0)))))
                .outputRowsCount(nonNullRowCount)
                .symbolStats("x", symbolAssert -> symbolAssert.isEqualTo(nonNullStatsX));
        assertExpression(comparison(GREATER_THAN_OR_EQUAL, new Reference(DOUBLE, "x"), new Call(SUBTRACT_DOUBLE, ImmutableList.of(new Reference(DOUBLE, "y"), new Constant(DOUBLE, 25.0)))))
                .outputRowsCount(nonNullRowCount)
                .symbolStats("x", symbolAssert -> symbolAssert.isEqualTo(nonNullStatsX));
        assertExpression(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Call(ADD_DOUBLE, ImmutableList.of(new Reference(DOUBLE, "y"), new Constant(DOUBLE, 20.0)))))
                .outputRowsCount(nonNullRowCount)
                .symbolStats("x", symbolAssert -> symbolAssert.isEqualTo(nonNullStatsX));
        assertExpression(comparison(LESS_THAN_OR_EQUAL, new Reference(DOUBLE, "x"), new Call(ADD_DOUBLE, ImmutableList.of(new Reference(DOUBLE, "y"), new Constant(DOUBLE, 20.0)))))
                .outputRowsCount(nonNullRowCount)
                .symbolStats("x", symbolAssert -> symbolAssert.isEqualTo(nonNullStatsX));
    }

    @Test
    public void testOrStats()
    {
        assertExpression(new Logical(OR, ImmutableList.of(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 0.0)), comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, -7.5)))))
                .outputRowsCount(375)
                .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                        symbolAssert.averageRowSize(4.0)
                                .lowValue(-10.0)
                                .highValue(0.0)
                                .distinctValuesCount(20.0)
                                .nullsFraction(0.0));

        assertExpression(new Logical(OR, ImmutableList.of(comparison(EQUAL, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 0.0)), comparison(EQUAL, new Reference(DOUBLE, "x"), new Constant(DOUBLE, -7.5)))))
                .outputRowsCount(37.5)
                .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                        symbolAssert.averageRowSize(4.0)
                                .lowValue(-7.5)
                                .highValue(0.0)
                                .distinctValuesCount(2.0)
                                .nullsFraction(0.0));

        assertExpression(new Logical(OR, ImmutableList.of(comparison(EQUAL, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 1.0)), comparison(EQUAL, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 3.0)))))
                .outputRowsCount(37.5)
                .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                        symbolAssert.averageRowSize(4.0)
                                .lowValue(1)
                                .highValue(3)
                                .distinctValuesCount(2)
                                .nullsFraction(0));

        // A null term matches no rows
        assertExpression(new Logical(OR, ImmutableList.of(comparison(EQUAL, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 1.0)), comparison(EQUAL, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 3.0)), new Constant(BOOLEAN, null))))
                .outputRowsCount(37.5)
                .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                        symbolAssert.averageRowSize(4.0)
                                .lowValue(1)
                                .highValue(3)
                                .distinctValuesCount(2)
                                .nullsFraction(0));

        assertExpression(new Logical(OR, ImmutableList.of(comparison(EQUAL, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 1.0)), comparison(EQUAL, new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a")), new Constant(VarcharType.VARCHAR, Slices.utf8Slice("b"))), comparison(EQUAL, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 3.0)))))
                .outputRowsCount(37.5)
                .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                        symbolAssert.averageRowSize(4.0)
                                .lowValue(1)
                                .highValue(3)
                                .distinctValuesCount(2)
                                .nullsFraction(0));

        assertExpression(new Logical(OR, ImmutableList.of(comparison(EQUAL, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 1.0)), new In(new Cast(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("b")), createVarcharType(3)), ImmutableList.of(new Cast(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a")), createVarcharType(3)), new Cast(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("b")), createVarcharType(3)))), comparison(EQUAL, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 3.0)))))
                .equalTo(standardInputStatistics);
    }

    @Test
    public void testUnsupportedExpression()
    {
        assertExpression(new Call(SIN, ImmutableList.of(new Reference(DOUBLE, "x"))))
                .outputRowsCountUnknown();
        assertExpression(comparison(EQUAL, new Reference(DOUBLE, "x"), new Call(SIN, ImmutableList.of(new Reference(DOUBLE, "x")))))
                .outputRowsCountUnknown();
    }

    @Test
    public void testPrefixFilterStats()
    {
        Reference column = new Reference(MEDIUM_VARCHAR_TYPE, "mediumVarchar");
        Constant prefix = new Constant(MEDIUM_VARCHAR_TYPE, Slices.utf8Slice("abc"));
        Expression lower = comparison(GREATER_THAN_OR_EQUAL, column, prefix);
        Expression upper = comparison(LESS_THAN, column, new Constant(MEDIUM_VARCHAR_TYPE, Slices.utf8Slice("abd")));
        ResolvedFunction like = FUNCTIONS.resolveFunction(LIKE_FUNCTION_NAME, fromTypes(MEDIUM_VARCHAR_TYPE, LIKE_PATTERN));
        Expression likePrefix = new Call(like, ImmutableList.of(column, new Constant(LIKE_PATTERN, LikePattern.compile("abc%", Optional.empty()))));
        Expression startsWith = new Call(FUNCTIONS.resolveFunction("starts_with", fromTypes(MEDIUM_VARCHAR_TYPE, MEDIUM_VARCHAR_TYPE)), ImmutableList.of(column, prefix));

        PlanNodeStatsEstimate withBounds = filterStats(new Logical(AND, ImmutableList.of(lower, upper, likePrefix)), session, standardInputStatistics);
        PlanNodeStatsAssertion.assertThat(withBounds).outputRowsCount(148.5);
        assertExpression(likePrefix).equalTo(withBounds);
        assertExpression(startsWith).equalTo(withBounds);
        assertExpression(new Call(like, ImmutableList.of(column, new Constant(LIKE_PATTERN, LikePattern.compile("%abc", Optional.empty())))))
                .outputRowsCountUnknown();
    }

    @Test
    public void testAndStats()
    {
        // unknown input
        assertExpression(new Logical(AND, ImmutableList.of(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 0.0)), comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 1.0)))), PlanNodeStatsEstimate.unknown()).outputRowsCountUnknown();
        assertExpression(new Logical(AND, ImmutableList.of(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 0.0)), comparison(LESS_THAN, new Reference(DOUBLE, "y"), new Constant(DOUBLE, 1.0)))), PlanNodeStatsEstimate.unknown()).outputRowsCountUnknown();
        // zeroStatistics input
        assertExpression(new Logical(AND, ImmutableList.of(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 0.0)), comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 1.0)))), zeroStatistics).equalTo(zeroStatistics);
        assertExpression(new Logical(AND, ImmutableList.of(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 0.0)), comparison(LESS_THAN, new Reference(DOUBLE, "y"), new Constant(DOUBLE, 1.0)))), zeroStatistics).equalTo(zeroStatistics);

        assertExpression(new Logical(AND, ImmutableList.of(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 0.0)), comparison(GREATER_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 1.0))))).equalTo(zeroStatistics);

        assertExpression(new Logical(AND, ImmutableList.of(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 0.0)), comparison(GREATER_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, -7.5)))))
                .outputRowsCount(281.25)
                .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                        symbolAssert.averageRowSize(4.0)
                                .lowValue(-7.5)
                                .highValue(0.0)
                                .distinctValuesCount(15.0)
                                .nullsFraction(0.0));

        // Impossible, with symbol-to-expression comparisons
        assertExpression(new Logical(AND, ImmutableList.of(comparison(EQUAL, new Reference(DOUBLE, "x"), new Call(ADD_DOUBLE, ImmutableList.of(new Constant(DOUBLE, 0.0), new Constant(DOUBLE, 1.0)))), comparison(EQUAL, new Reference(DOUBLE, "x"), new Call(ADD_DOUBLE, ImmutableList.of(new Constant(DOUBLE, 0.0), new Constant(DOUBLE, 3.0)))))))
                .outputRowsCount(0)
                .symbolStats(new Symbol(DOUBLE, "x"), SymbolStatsAssertion::emptyRange)
                .symbolStats(new Symbol(DOUBLE, "y"), SymbolStatsAssertion::emptyRange);

        // first argument unknown
        assertExpression(new Logical(AND, ImmutableList.of(new Call(JSON_ARRAY_CONTAINS, ImmutableList.of(new Constant(JSON, JsonItems.fromText(JsonTypeUtil.jsonParse(Slices.utf8Slice("[]")))), new Reference(DOUBLE, "x"))), comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 0.0)))))
                .outputRowsCount(337.5)
                .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                        symbolAssert.lowValue(-10)
                                .highValue(0)
                                .distinctValuesCount(20)
                                .nullsFraction(0));

        // second argument unknown
        assertExpression(new Logical(AND, ImmutableList.of(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 0.0)), new Call(JSON_ARRAY_CONTAINS, ImmutableList.of(new Constant(JSON, JsonItems.fromText(JsonTypeUtil.jsonParse(Slices.utf8Slice("[]")))), new Reference(DOUBLE, "x"))))))
                .outputRowsCount(337.5)
                .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                        symbolAssert.lowValue(-10)
                                .highValue(0)
                                .distinctValuesCount(20)
                                .nullsFraction(0));

        // both arguments unknown
        assertExpression(new Logical(AND, ImmutableList.of(
                new Call(JSON_ARRAY_CONTAINS, ImmutableList.of(new Constant(JSON, JsonItems.fromText(JsonTypeUtil.jsonParse(Slices.utf8Slice("[11]")))), new Reference(DOUBLE, "x"))),
                new Call(JSON_ARRAY_CONTAINS, ImmutableList.of(new Constant(JSON, JsonItems.fromText(JsonTypeUtil.jsonParse(Slices.utf8Slice("[13]")))), new Reference(DOUBLE, "x"))))))
                .outputRowsCountUnknown();

        assertExpression(new Logical(AND, ImmutableList.of(new In(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a")), ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("b")), new Constant(VarcharType.VARCHAR, Slices.utf8Slice("c")))), comparison(EQUAL, new Reference(DOUBLE, "unknownRange"), new Constant(DOUBLE, 3.0)))))
                .outputRowsCount(0);

        assertExpression(new Logical(AND, ImmutableList.of(new Constant(BOOLEAN, null), new Constant(BOOLEAN, null)))).equalTo(zeroStatistics);
        assertExpression(new Logical(AND, ImmutableList.of(new Constant(BOOLEAN, null), new Logical(AND, ImmutableList.of(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 0.0)), comparison(GREATER_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 1.0))))))).equalTo(zeroStatistics);

        Consumer<SymbolStatsAssertion> symbolAssertX = symbolAssert -> symbolAssert.averageRowSize(4.0)
                .lowValue(-5.0)
                .highValue(5.0)
                .distinctValuesCount(20.0)
                .nullsFraction(0.0);
        Consumer<SymbolStatsAssertion> symbolAssertY = symbolAssert -> symbolAssert.averageRowSize(4.0)
                .lowValue(1.0)
                .highValue(5.0)
                .distinctValuesCount(16.0)
                .nullsFraction(0.0);

        double inputRowCount = standardInputStatistics.getOutputRowCount();
        double filterSelectivityX = 0.375;
        double inequalityFilterSelectivityY = 0.4;
        assertExpression(
                new Logical(AND, ImmutableList.of(
                        between(new Reference(DOUBLE, "x"), new Constant(DOUBLE, -5.0), new Constant(DOUBLE, 5.0)),
                        comparison(GREATER_THAN, new Reference(DOUBLE, "y"), new Constant(DOUBLE, 1.0)))),
                Session.builder(session).setSystemProperty(FILTER_CONJUNCTION_INDEPENDENCE_FACTOR, "0").build())
                .outputRowsCount(filterSelectivityX * inputRowCount)
                .symbolStats("x", symbolAssertX)
                .symbolStats("y", symbolAssertY);

        assertExpression(
                new Logical(AND, ImmutableList.of(
                        between(new Reference(DOUBLE, "x"), new Cast(new Constant(INTEGER, -5L), DOUBLE), new Cast(new Constant(INTEGER, 5L), DOUBLE)),
                        comparison(GREATER_THAN, new Reference(DOUBLE, "y"), new Cast(new Constant(INTEGER, 1L), DOUBLE)))),
                Session.builder(session).setSystemProperty(FILTER_CONJUNCTION_INDEPENDENCE_FACTOR, "1").build())
                .outputRowsCount(filterSelectivityX * inequalityFilterSelectivityY * inputRowCount)
                .symbolStats("x", symbolAssertX)
                .symbolStats("y", symbolAssertY);

        assertExpression(
                new Logical(AND, ImmutableList.of(
                        between(new Reference(DOUBLE, "x"), new Cast(new Constant(INTEGER, -5L), DOUBLE), new Cast(new Constant(INTEGER, 5L), DOUBLE)),
                        comparison(GREATER_THAN, new Reference(DOUBLE, "y"), new Cast(new Constant(INTEGER, 1L), DOUBLE)))),
                Session.builder(session).setSystemProperty(FILTER_CONJUNCTION_INDEPENDENCE_FACTOR, "0.5").build())
                .outputRowsCount(filterSelectivityX * Math.pow(inequalityFilterSelectivityY, 0.5) * inputRowCount)
                .symbolStats("x", symbolAssertX)
                .symbolStats("y", symbolAssertY);

        double nullFilterSelectivityY = 0.5;
        assertExpression(
                new Logical(AND, ImmutableList.of(
                        between(new Reference(DOUBLE, "x"), new Cast(new Constant(INTEGER, -5L), DOUBLE), new Cast(new Constant(INTEGER, 5L), DOUBLE)),
                        new IsNull(new Reference(DOUBLE, "y")))),
                Session.builder(session).setSystemProperty(FILTER_CONJUNCTION_INDEPENDENCE_FACTOR, "1").build())
                .outputRowsCount(filterSelectivityX * nullFilterSelectivityY * inputRowCount)
                .symbolStats("x", symbolAssertX)
                .symbolStats("y", symbolAssert -> symbolAssert.isEqualTo(SymbolStatsEstimate.zero()));

        assertExpression(
                new Logical(AND, ImmutableList.of(
                        between(new Reference(DOUBLE, "x"), new Cast(new Constant(INTEGER, -5L), DOUBLE), new Cast(new Constant(INTEGER, 5L), DOUBLE)),
                        new IsNull(new Reference(DOUBLE, "y")))),
                Session.builder(session).setSystemProperty(FILTER_CONJUNCTION_INDEPENDENCE_FACTOR, "0.5").build())
                .outputRowsCount(filterSelectivityX * Math.pow(nullFilterSelectivityY, 0.5) * inputRowCount)
                .symbolStats("x", symbolAssertX)
                .symbolStats("y", symbolAssert -> symbolAssert.isEqualTo(SymbolStatsEstimate.zero()));

        assertExpression(
                new Logical(AND, ImmutableList.of(
                        between(new Reference(DOUBLE, "x"), new Cast(new Constant(INTEGER, -5L), DOUBLE), new Cast(new Constant(INTEGER, 5L), DOUBLE)),
                        new IsNull(new Reference(DOUBLE, "y")))),
                Session.builder(session).setSystemProperty(FILTER_CONJUNCTION_INDEPENDENCE_FACTOR, "0").build())
                .outputRowsCount(filterSelectivityX * inputRowCount)
                .symbolStats("x", symbolAssertX)
                .symbolStats("y", symbolAssert -> symbolAssert.isEqualTo(SymbolStatsEstimate.zero()));

        assertExpression(
                new Logical(AND, ImmutableList.of(
                        comparison(LESS_THAN, new Reference(DOUBLE, "y"), new Cast(new Constant(INTEGER, 1L), DOUBLE)),
                        comparison(LESS_THAN, new Cast(new Constant(INTEGER, 0L), DOUBLE), new Reference(DOUBLE, "y")))),
                Session.builder(session).setSystemProperty(FILTER_CONJUNCTION_INDEPENDENCE_FACTOR, "0.5").build())
                .outputRowsCount(100)
                .symbolStats("y", symbolAssert -> symbolAssert.averageRowSize(4.0)
                        .lowValue(0.0)
                        .highValue(1.0)
                        .distinctValuesCount(4.0)
                        .nullsFraction(0.0));

        assertExpression(
                new Logical(AND, ImmutableList.of(
                        comparison(GREATER_THAN, new Reference(DOUBLE, "x"), new Cast(new Constant(INTEGER, 0L), DOUBLE)),
                        new Logical(OR, ImmutableList.of(
                                comparison(LESS_THAN, new Reference(DOUBLE, "y"), new Cast(new Constant(INTEGER, 1L), DOUBLE)),
                                comparison(GREATER_THAN, new Reference(DOUBLE, "y"), new Cast(new Constant(INTEGER, 2L), DOUBLE)))))),
                Session.builder(session).setSystemProperty(FILTER_CONJUNCTION_INDEPENDENCE_FACTOR, "0.5").build())
                .outputRowsCount(filterSelectivityX * Math.pow(inequalityFilterSelectivityY, 0.5) * inputRowCount)
                .symbolStats("x", symbolAssert -> symbolAssert.averageRowSize(4.0)
                        .lowValue(0.0)
                        .highValue(10.0)
                        .distinctValuesCount(20.0)
                        .nullsFraction(0.0))
                .symbolStats("y", symbolAssert -> symbolAssert.averageRowSize(4.0)
                        .lowValue(0.0)
                        .highValue(5.0)
                        .distinctValuesCount(16.0)
                        .nullsFraction(0.0));

        assertExpression(
                new Logical(AND, ImmutableList.of(
                        comparison(GREATER_THAN, new Reference(DOUBLE, "x"), new Cast(new Constant(INTEGER, 0L), DOUBLE)),
                        new Logical(OR, ImmutableList.of(
                                comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Cast(new Constant(INTEGER, 1L), DOUBLE)),
                                comparison(GREATER_THAN, new Reference(DOUBLE, "y"), new Cast(new Constant(INTEGER, 1L), DOUBLE)))))),
                Session.builder(session).setSystemProperty(FILTER_CONJUNCTION_INDEPENDENCE_FACTOR, "0.5").build())
                .outputRowsCount(172.0)
                .symbolStats("x", symbolAssert -> symbolAssert.averageRowSize(4.0)
                        .lowValue(0.0)
                        .highValue(10.0)
                        .distinctValuesCount(20.0)
                        .nullsFraction(0.0))
                .symbolStats("y", symbolAssert -> symbolAssert.averageRowSize(4.0)
                        .lowValue(0.0)
                        .highValue(5.0)
                        .distinctValuesCount(20.0)
                        .nullsFraction(0.1053779069));

        assertExpression(
                new Logical(AND, ImmutableList.of(
                        new In(new Reference(DOUBLE, "x"), ImmutableList.of(
                                new Cast(new Constant(INTEGER, 0L), DOUBLE),
                                new Cast(new Constant(INTEGER, 1L), DOUBLE),
                                new Cast(new Constant(INTEGER, 2L), DOUBLE))),
                        new Logical(OR, ImmutableList.of(
                                comparison(EQUAL, new Reference(DOUBLE, "x"), new Cast(new Constant(INTEGER, 0L), DOUBLE)),
                                new Logical(AND, ImmutableList.of(
                                        comparison(EQUAL, new Reference(DOUBLE, "x"), new Cast(new Constant(INTEGER, 1L), DOUBLE)),
                                        comparison(EQUAL, new Reference(DOUBLE, "y"), new Cast(new Constant(INTEGER, 1L), DOUBLE)))),
                                new Logical(AND, ImmutableList.of(
                                        comparison(EQUAL, new Reference(DOUBLE, "x"), new Cast(new Constant(INTEGER, 2L), DOUBLE)),
                                        comparison(EQUAL, new Reference(DOUBLE, "y"), new Cast(new Constant(INTEGER, 1L), DOUBLE)))))))),
                Session.builder(session).setSystemProperty(FILTER_CONJUNCTION_INDEPENDENCE_FACTOR, "0.5").build())
                .outputRowsCount(20.373798)
                .symbolStats("x", symbolAssert -> symbolAssert.averageRowSize(4.0)
                        .lowValue(0.0)
                        .highValue(2.0)
                        .distinctValuesCount(2.623798)
                        .nullsFraction(0.0))
                .symbolStats("y", symbolAssert -> symbolAssert.averageRowSize(4.0)
                        .lowValue(0.0)
                        .highValue(5.0)
                        .distinctValuesCount(15.686298)
                        .nullsFraction(0.2300749269));

        assertExpression(
                new Logical(AND, ImmutableList.of(
                        comparison(GREATER_THAN, new Reference(DOUBLE, "x"), new Cast(new Constant(INTEGER, 0L), DOUBLE)),
                        new Constant(BOOLEAN, null))),
                Session.builder(session).setSystemProperty(FILTER_CONJUNCTION_INDEPENDENCE_FACTOR, "0.5").build())
                .outputRowsCount(filterSelectivityX * inputRowCount * 0.9)
                .symbolStats("x", symbolAssert -> symbolAssert.averageRowSize(4.0)
                        .lowValue(0.0)
                        .highValue(10.0)
                        .distinctValuesCount(20.0)
                        .nullsFraction(0.0));
    }

    @Test
    public void testNotStats()
    {
        assertExpression(not(comparison(LESS_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 0.0))))
                .outputRowsCount(625) // FIXME - nulls shouldn't be restored
                .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                        symbolAssert.averageRowSize(4.0)
                                .lowValue(-10.0)
                                .highValue(10.0)
                                .distinctValuesCount(20.0)
                                .nullsFraction(0.4)) // FIXME - nulls shouldn't be restored
                .symbolStats(new Symbol(DOUBLE, "y"), symbolAssert -> symbolAssert.isEqualTo(yStats));

        assertExpression(not(new IsNull(new Reference(DOUBLE, "x"))))
                .outputRowsCount(750)
                .symbolStats(new Symbol(DOUBLE, "x"), symbolAssert ->
                        symbolAssert.averageRowSize(4.0)
                                .lowValue(-10.0)
                                .highValue(10.0)
                                .distinctValuesCount(40.0)
                                .nullsFraction(0))
                .symbolStats(new Symbol(DOUBLE, "y"), symbolAssert -> symbolAssert.isEqualTo(yStats));

        assertExpression(not(new Call(JSON_ARRAY_CONTAINS, ImmutableList.of(new Constant(JSON, JsonItems.fromText(JsonTypeUtil.jsonParse(Slices.utf8Slice("[]")))), new Reference(DOUBLE, "x")))))
                .outputRowsCountUnknown();
    }

    @Test
    public void testIsNullFilter()
    {
        assertExpression(new IsNull(new Reference(DOUBLE, "x")))
                .outputRowsCount(250.0)
                .symbolStats("x", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(0)
                                .emptyRange()
                                .nullsFraction(1.0));

        assertExpression(new IsNull(new Reference(DOUBLE, "emptyRange")))
                .outputRowsCount(1000.0)
                .symbolStats(new Symbol(DOUBLE, "emptyRange"), SymbolStatsAssertion::empty);
    }

    @Test
    public void testIsNotNullFilter()
    {
        assertExpression(not(new IsNull(new Reference(DOUBLE, "x"))))
                .outputRowsCount(750.0)
                .symbolStats("x", symbolStats ->
                        symbolStats.distinctValuesCount(40.0)
                                .lowValue(-10.0)
                                .highValue(10.0)
                                .nullsFraction(0.0));

        assertExpression(not(new IsNull(new Reference(DOUBLE, "emptyRange"))))
                .outputRowsCount(0.0)
                .symbolStats("emptyRange", SymbolStatsAssertion::empty);
    }

    @Test
    public void testBetweenOperatorFilter()
    {
        // Only right side cut
        assertExpression(between(new Reference(DOUBLE, "x"), new Constant(DOUBLE, 7.5), new Constant(DOUBLE, 12.0)))
                .outputRowsCount(93.75)
                .symbolStats("x", symbolStats ->
                        symbolStats.distinctValuesCount(5.0)
                                .lowValue(7.5)
                                .highValue(10.0)
                                .nullsFraction(0.0));

        // Only left side cut
        assertExpression(between(new Reference(DOUBLE, "x"), new Constant(DOUBLE, -12.0), new Constant(DOUBLE, -7.5)))
                .outputRowsCount(93.75)
                .symbolStats("x", symbolStats ->
                        symbolStats.distinctValuesCount(5.0)
                                .lowValue(-10)
                                .highValue(-7.5)
                                .nullsFraction(0.0));
        assertExpression(between(new Reference(DOUBLE, "x"), new Constant(DOUBLE, -12.0), new Constant(DOUBLE, -7.5)))
                .outputRowsCount(93.75)
                .symbolStats("x", symbolStats ->
                        symbolStats.distinctValuesCount(5.0)
                                .lowValue(-10)
                                .highValue(-7.5)
                                .nullsFraction(0.0));

        // Both sides cut
        assertExpression(between(new Reference(DOUBLE, "x"), new Constant(DOUBLE, -2.5), new Constant(DOUBLE, 2.5)))
                .outputRowsCount(187.5)
                .symbolStats("x", symbolStats ->
                        symbolStats.distinctValuesCount(10.0)
                                .lowValue(-2.5)
                                .highValue(2.5)
                                .nullsFraction(0.0));

        // Both sides cut unknownRange
        assertExpression(between(new Reference(DOUBLE, "unknownRange"), new Constant(DOUBLE, 2.72), new Constant(DOUBLE, 3.14)))
                .outputRowsCount(112.5)
                .symbolStats("unknownRange", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(6.25)
                                .lowValue(2.72)
                                .highValue(3.14)
                                .nullsFraction(0.0));

        // Left side open, cut on open side
        assertExpression(between(new Reference(DOUBLE, "leftOpen"), new Constant(DOUBLE, -10.0), new Constant(DOUBLE, 10.0)))
                .outputRowsCount(180.0)
                .symbolStats("leftOpen", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(10.0)
                                .lowValue(-10.0)
                                .highValue(10.0)
                                .nullsFraction(0.0));

        // Right side open, cut on open side
        assertExpression(between(new Reference(DOUBLE, "rightOpen"), new Constant(DOUBLE, -10.0), new Constant(DOUBLE, 10.0)))
                .outputRowsCount(112.5)
                .symbolStats("rightOpen", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(6.25)
                                .lowValue(-10.0)
                                .highValue(10.0)
                                .nullsFraction(0.0));

        // Filter all
        assertExpression(between(new Reference(DOUBLE, "y"), new Constant(DOUBLE, 27.5), new Constant(DOUBLE, 107.0)))
                .outputRowsCount(0.0)
                .symbolStats("y", DOUBLE, SymbolStatsAssertion::empty);

        // Filter nothing
        assertExpression(between(new Reference(DOUBLE, "y"), new Constant(DOUBLE, -100.0), new Constant(DOUBLE, 100.0)))
                .outputRowsCount(500.0)
                .symbolStats("y", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(20.0)
                                .lowValue(0.0)
                                .highValue(5.0)
                                .nullsFraction(0.0));

        // Filter non exact match
        assertExpression(between(new Reference(DOUBLE, "z"), new Constant(DOUBLE, -100.0), new Constant(DOUBLE, 100.0)))
                .outputRowsCount(900.0)
                .symbolStats("z", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(5.0)
                                .lowValue(-100.0)
                                .highValue(100.0)
                                .nullsFraction(0.0));

        // Expression as value. CAST from DOUBLE to DECIMAL(7,2)
        // Produces row count estimate without updating symbol stats
        assertExpression(between(new Cast(new Reference(DOUBLE, "x"), createDecimalType(7, 2)), new Constant(createDecimalType(7, 2), Decimals.valueOfShort(new BigDecimal("-2.50"))), new Constant(createDecimalType(7, 2), Decimals.valueOfShort(new BigDecimal("2.50")))))
                .outputRowsCount(219.726563)
                .symbolStats("x", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(xStats.getDistinctValuesCount())
                                .lowValue(xStats.getLowValue())
                                .highValue(xStats.getHighValue())
                                .nullsFraction(xStats.getNullsFraction()));

        assertExpression(new In(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a")), ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a")), new Constant(VarcharType.VARCHAR, Slices.utf8Slice("b"))))).equalTo(standardInputStatistics);
        assertExpression(new In(new Constant(createVarcharType(1), Slices.utf8Slice("a")), ImmutableList.of(new Constant(createVarcharType(1), Slices.utf8Slice("a")), new Constant(createVarcharType(1), Slices.utf8Slice("b")), new Constant(createVarcharType(1), null)))).equalTo(standardInputStatistics);
        assertExpression(new In(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a")), ImmutableList.of(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("b")), new Constant(VarcharType.VARCHAR, Slices.utf8Slice("c"))))).outputRowsCount(0);
        assertExpression(new In(new Constant(createVarcharType(1), Slices.utf8Slice("a")), ImmutableList.of(new Constant(createVarcharType(1), Slices.utf8Slice("b")), new Constant(createVarcharType(1), Slices.utf8Slice("c")), new Constant(createVarcharType(1), null)))).outputRowsCount(0);
        assertExpression(new In(new Cast(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("b")), createVarcharType(3)), ImmutableList.of(new Cast(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a")), createVarcharType(3)), new Cast(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("b")), createVarcharType(3))))).equalTo(standardInputStatistics);
        assertExpression(new In(new Cast(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("c")), createVarcharType(3)), ImmutableList.of(new Cast(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("a")), createVarcharType(3)), new Cast(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("b")), createVarcharType(3))))).outputRowsCount(0);
    }

    @Test
    public void testInWithConstantValueAndConstantItem()
    {
        assertExpression(new In(new Constant(DOUBLE, 2.0), ImmutableList.of(new Reference(DOUBLE, "x"), new Constant(DOUBLE, 7.0))))
                .outputRowsCount(18.75);
        assertExpression(new In(new Constant(DOUBLE, 2.0), ImmutableList.of(new Reference(DOUBLE, "x"), new Constant(DOUBLE, null))))
                .outputRowsCount(18.75);
        assertExpression(new In(new Constant(DOUBLE, null), ImmutableList.of(new Reference(DOUBLE, "x"), new Constant(DOUBLE, 7.0))))
                .outputRowsCount(0);
        assertExpression(new In(new Constant(BIGINT, 5L), ImmutableList.of(new Cast(new Reference(MEDIUM_VARCHAR_TYPE, "mediumVarchar"), BIGINT), new Constant(BIGINT, 5L))))
                .outputRowsCount(1000);

        ArrayType arrayType = new ArrayType(DOUBLE);
        PlanNodeStatsEstimate arrayInput = PlanNodeStatsEstimate.buildFrom(standardInputStatistics)
                .addSymbolStatistics(new Symbol(arrayType, "a"), SymbolStatsEstimate.builder().setDistinctValuesCount(40).setNullsFraction(0.25).build())
                .build();
        assertExpression(
                new In(new Constant(arrayType, createDoublesBlock((Double) null)),
                        ImmutableList.of(new Reference(arrayType, "a"), new Constant(arrayType, createDoublesBlock(7.0)))),
                arrayInput)
                .outputRowsCount(18.75);
    }

    @Test
    public void testSymbolEqualsSameSymbolFilter()
    {
        assertExpression(comparison(EQUAL, new Reference(DOUBLE, "x"), new Reference(DOUBLE, "x")))
                .outputRowsCount(750)
                .symbolStats("x", DOUBLE, _ ->
                        SymbolStatsEstimate.builder()
                                .setAverageRowSize(4.0)
                                .setDistinctValuesCount(40.0)
                                .setLowValue(-10.0)
                                .setHighValue(10.0)
                                .build());
    }

    @Test
    public void testInPredicateFilter()
    {
        // One value in range
        assertExpression(new In(new Reference(DOUBLE, "x"), ImmutableList.of(new Constant(DOUBLE, 7.5))))
                .outputRowsCount(18.75)
                .symbolStats("x", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(1.0)
                                .lowValue(7.5)
                                .highValue(7.5)
                                .nullsFraction(0.0));
        assertExpression(new In(new Reference(DOUBLE, "x"), ImmutableList.of(new Constant(DOUBLE, -7.5))))
                .outputRowsCount(18.75)
                .symbolStats("x", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(1.0)
                                .lowValue(-7.5)
                                .highValue(-7.5)
                                .nullsFraction(0.0));
        assertExpression(new In(new Reference(DOUBLE, "x"), ImmutableList.of(new Call(ADD_DOUBLE, ImmutableList.of(new Constant(DOUBLE, 2.0), new Constant(DOUBLE, 5.5))))))
                .outputRowsCount(18.75)
                .symbolStats("x", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(1.0)
                                .lowValue(7.5)
                                .highValue(7.5)
                                .nullsFraction(0.0));
        assertExpression(new In(new Reference(DOUBLE, "x"), ImmutableList.of(new Constant(DOUBLE, -7.5))))
                .outputRowsCount(18.75)
                .symbolStats("x", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(1.0)
                                .lowValue(-7.5)
                                .highValue(-7.5)
                                .nullsFraction(0.0));

        // Multiple values in range
        assertExpression(new In(new Reference(DOUBLE, "x"), ImmutableList.of(new Constant(DOUBLE, 1.5), new Constant(DOUBLE, 2.5), new Constant(DOUBLE, 7.5))))
                .outputRowsCount(56.25)
                .symbolStats("x", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(3.0)
                                .lowValue(1.5)
                                .highValue(7.5)
                                .nullsFraction(0.0))
                .symbolStats("y", DOUBLE, symbolStats ->
                        // Symbol not involved in the comparison should have stats basically unchanged
                        symbolStats.distinctValuesCount(20.0)
                                .lowValue(0.0)
                                .highValue(5)
                                .nullsFraction(0.5));

        // Multiple values some in some out of range
        assertExpression(new In(new Reference(DOUBLE, "x"), ImmutableList.of(new Constant(DOUBLE, -42.0), new Constant(DOUBLE, 1.5), new Constant(DOUBLE, 2.5), new Constant(DOUBLE, 7.5), new Constant(DOUBLE, 314.0))))
                .outputRowsCount(56.25)
                .symbolStats("x", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(3.0)
                                .lowValue(1.5)
                                .highValue(7.5)
                                .nullsFraction(0.0));

        // Multiple values some including NULL
        assertExpression(new In(new Reference(DOUBLE, "x"), ImmutableList.of(new Constant(DOUBLE, -42.0), new Constant(DOUBLE, 1.5), new Constant(DOUBLE, 2.5), new Constant(DOUBLE, 7.5), new Constant(DOUBLE, 314.0), new Constant(DOUBLE, null))))
                .outputRowsCount(56.25)
                .symbolStats("x", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(3.0)
                                .lowValue(1.5)
                                .highValue(7.5)
                                .nullsFraction(0.0));

        // Multiple values in unknown range
        assertExpression(new In(new Reference(DOUBLE, "unknownRange"), ImmutableList.of(new Constant(DOUBLE, -42.0), new Constant(DOUBLE, 1.5), new Constant(DOUBLE, 2.5), new Constant(DOUBLE, 7.5), new Constant(DOUBLE, 314.0))))
                .outputRowsCount(90.0)
                .symbolStats("unknownRange", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(5.0)
                                .lowValue(-42.0)
                                .highValue(314.0)
                                .nullsFraction(0.0));

        // Casted literals as value
        assertExpression(new In(new Reference(MEDIUM_VARCHAR_TYPE, "mediumVarchar"), ImmutableList.of(new Cast(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("abc")), MEDIUM_VARCHAR_TYPE))))
                .outputRowsCount(4)
                .symbolStats("mediumVarchar", MEDIUM_VARCHAR_TYPE, symbolStats ->
                        symbolStats.distinctValuesCount(1)
                                .nullsFraction(0.0));

        assertExpression(new In(new Reference(MEDIUM_VARCHAR_TYPE, "mediumVarchar"), ImmutableList.of(new Cast(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("abc")), createVarcharType(100)), new Cast(new Constant(VarcharType.VARCHAR, Slices.utf8Slice("def")), createVarcharType(100)))))
                .outputRowsCount(8)
                .symbolStats("mediumVarchar", MEDIUM_VARCHAR_TYPE, symbolStats ->
                        symbolStats.distinctValuesCount(2)
                                .nullsFraction(0.0));

        // No value in range
        assertExpression(new In(new Reference(DOUBLE, "y"), ImmutableList.of(new Constant(DOUBLE, -42.0), new Constant(DOUBLE, 6.0), new Constant(DOUBLE, 31.1341), new Constant(DOUBLE, -0.000000002), new Constant(DOUBLE, 314.0))))
                .outputRowsCount(0.0)
                .symbolStats("y", DOUBLE, SymbolStatsAssertion::empty);

        // More values in range than distinct values
        assertExpression(new In(new Reference(DOUBLE, "z"), ImmutableList.of(new Constant(DOUBLE, -1.0), new Constant(DOUBLE, 3.14), new Constant(DOUBLE, 0.0), new Constant(DOUBLE, 1.0), new Constant(DOUBLE, 2.0), new Constant(DOUBLE, 3.0), new Constant(DOUBLE, 4.0), new Constant(DOUBLE, 5.0), new Constant(DOUBLE, 6.0), new Constant(DOUBLE, 7.0), new Constant(DOUBLE, 8.0), new Constant(DOUBLE, -2.0))))
                .outputRowsCount(900.0)
                .symbolStats("z", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(5.0)
                                .lowValue(-2.0)
                                .highValue(8.0)
                                .nullsFraction(0.0));

        // Values in weird order
        assertExpression(new In(new Reference(DOUBLE, "z"), ImmutableList.of(new Constant(DOUBLE, -1.0), new Constant(DOUBLE, 1.0), new Constant(DOUBLE, 0.0))))
                .outputRowsCount(540.0)
                .symbolStats("z", DOUBLE, symbolStats ->
                        symbolStats.distinctValuesCount(3.0)
                                .lowValue(-1.0)
                                .highValue(1.0)
                                .nullsFraction(0.0));
    }

    @Test
    public void testSparseColumnInPredicateOverlap()
    {
        // Statistics for a sparse column: very large value range, but only a few distinct values.
        SymbolStatsEstimate platformStats = SymbolStatsEstimate.builder()
                .setDistinctValuesCount(14.0)
                .setLowValue(1.0)
                .setHighValue(3662098119.0)
                .setNullsFraction(0.0)
                .build();

        // For sparse columns (few distinct values over a large range), range-based estimation makes IN predicates look almost empty.
        // This causes the optimizer to think that filtering removes all rows, which is incorrect.
        assertExpression(new In(new Reference(BIGINT, "platform_id"), ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 2L), new Constant(BIGINT, 3L), new Constant(BIGINT, 4L))),
                PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(1000000)
                        .addSymbolStatistics(new Symbol(BIGINT, "platform_id"), platformStats)
                        .build())
                .outputRowsCount(1000000)
                .symbolStats("platform_id", BIGINT, symbolStats ->
                        symbolStats.distinctValuesCount(4)
                                .lowValue(1.0)
                                .highValue(4.0)
                                .nullsFraction(0.0));
    }

    @Test
    public void testNotInOnColumnWithUnknownNdvAndRange()
    {
        // Regression: on a varchar column with unknown NDV and unbounded range,
        // `c NOT IN ('a', 'b')` used to collapse to 0 rows. Each per-value equality
        // returned a 0.5 heuristic selectivity, the IN sum saturated at the full
        // non-null row count, and $not(IN) subtracted to 0.

        VarcharType type = createVarcharType(16);
        Symbol column = new Symbol(type, "c");
        Reference ref = new Reference(type, "c");

        SymbolStatsEstimate columnStats = SymbolStatsEstimate.builder()
                .setAverageRowSize(NaN)
                .setDistinctValuesCount(NaN)
                .setLowValue(NEGATIVE_INFINITY)
                .setHighValue(POSITIVE_INFINITY)
                .setNullsFraction(0)
                .build();
        PlanNodeStatsEstimate input = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(column, columnStats)
                .setOutputRowCount(1000)
                .build();

        Constant a = new Constant(type, Slices.utf8Slice("a"));
        Constant b = new Constant(type, Slices.utf8Slice("b"));

        // NOT IN on an unknown column yields an unknown estimate rather than a fabricated row count.
        assertExpression(not(new In(ref, ImmutableList.of(a, b))), input).outputRowsCountUnknown();
    }

    @Test
    public void testInWithNonConstantValueList()
    {
        Symbol untouched = new Symbol(DOUBLE, "untouched");
        SymbolStatsEstimate untouchedStats = SymbolStatsEstimate.builder()
                .setAverageRowSize(8.0)
                .setDistinctValuesCount(10.0)
                .setLowValue(0.0)
                .setHighValue(100.0)
                .setNullsFraction(0.1)
                .build();
        PlanNodeStatsEstimate input = PlanNodeStatsEstimate.buildFrom(standardInputStatistics)
                .addSymbolStatistics(untouched, untouchedStats)
                .build();

        assertExpression(
                new In(new Reference(DOUBLE, "x"),
                        ImmutableList.of(
                                new Constant(DOUBLE, 1.5),
                                new Reference(DOUBLE, "y"),
                                new Call(ADD_DOUBLE, ImmutableList.of(new Reference(DOUBLE, "z"), new Constant(DOUBLE, 1.0))))),
                input)
                .outputRowsCount(45.0)
                .symbolStats("x", symbolStats -> symbolStats
                        .averageRowSize(4.0)
                        .lowValue(-10.0)
                        .highValue(10.0)
                        .distinctValuesCount(15.375)
                        .nullsFraction(0.0))
                .symbolStats("y", symbolStats -> symbolStats.isEqualTo(yStats))
                .symbolStats("z", symbolStats -> symbolStats.isEqualTo(zStats))
                .symbolStats("untouched", symbolStats -> symbolStats.isEqualTo(untouchedStats));
    }

    @Test
    public void testAndSymbollessTermPlacedLast()
    {
        Session factorSession = Session.builder(session)
                .setSystemProperty(FILTER_CONJUNCTION_INDEPENDENCE_FACTOR, "0.75")
                .build();
        PlanNodeStatsEstimate input = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(10_000.0)
                .addSymbolStatistics(new Symbol(DOUBLE, "x"), SymbolStatsEstimate.builder()
                        .setDistinctValuesCount(100.0)
                        .setLowValue(0.0)
                        .setHighValue(100.0)
                        .setNullsFraction(0.0)
                        .build())
                .addSymbolStatistics(new Symbol(DOUBLE, "y"), SymbolStatsEstimate.builder()
                        .setDistinctValuesCount(50.0)
                        .setLowValue(0.0)
                        .setHighValue(100.0)
                        .setNullsFraction(0.1)
                        .build())
                .addSymbolStatistics(new Symbol(DOUBLE, "id"), SymbolStatsEstimate.builder()
                        .setDistinctValuesCount(10_000.0)
                        .setLowValue(NEGATIVE_INFINITY)
                        .setHighValue(POSITIVE_INFINITY)
                        .setNullsFraction(0.0)
                        .build())
                .build();

        Expression xFilter = comparison(GREATER_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 10.0));
        Expression yFilter = comparison(LESS_THAN, new Reference(DOUBLE, "y"), new Constant(DOUBLE, 40.0));
        // Reference id so its statistics reflect the order of correlated intersections.
        Expression idFilter = not(new IsNull(new Reference(DOUBLE, "id")));
        Expression symbolless = new Constant(BOOLEAN, null);

        PlanNodeStatsEstimate trailingSymbolless = filterStats(
                new Logical(AND, ImmutableList.of(xFilter, yFilter, idFilter, symbolless)),
                factorSession,
                input);

        double expectedOutputRowCount = 10_000.0 * 0.36 * StrictMath.pow(0.9, 0.75) * 0.9;
        assertExpression(
                new Logical(AND, ImmutableList.of(symbolless, xFilter, yFilter, idFilter)),
                factorSession,
                input)
                .equalTo(trailingSymbolless)
                .outputRowsCount(expectedOutputRowCount)
                .symbolStats("id", symbolStats -> symbolStats.distinctValuesCount(900.0));
    }

    @Test
    public void testUnestimatedConjunctDoesNotHalveUnreferencedDistinctValues()
    {
        Symbol id = new Symbol(DOUBLE, "id");
        PlanNodeStatsEstimate input = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(1000)
                .addSymbolStatistics(new Symbol(DOUBLE, "x"), xStats)
                .addSymbolStatistics(id, new SymbolStatsEstimate(NEGATIVE_INFINITY, POSITIVE_INFINITY, 0, 8, 1000))
                .build();
        Expression predicate = new Logical(AND, ImmutableList.of(
                comparison(GREATER_THAN, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 0.0)),
                new Constant(BOOLEAN, null)));
        assertExpression(predicate, input)
                .outputRowsCount(337.5)
                .symbolStats(id, stats -> stats.distinctValuesCount(337.5));
    }

    @Test
    public void testBetweenNormalizesUnreferencedSymbolsOnceInInputOrder()
    {
        Symbol x = new Symbol(DOUBLE, "x");
        Symbol y = new Symbol(DOUBLE, "y");
        Symbol z = new Symbol(DOUBLE, "z");
        PlanNodeStatsEstimate input = new PlanNodeStatsEstimate(1000, ImmutableMap.of(
                y, yStats,
                x, new SymbolStatsEstimate(0, 100, 0, 8, 100),
                z, new SymbolStatsEstimate(0, 1000, 0.5, 8, 500)));
        Expression predicate = between(x.toSymbolReference(), new Constant(DOUBLE, 50.0), new Constant(DOUBLE, 75.0));
        PlanNodeStatsEstimate result = filterStats(predicate, session, input);

        PlanNodeStatsAssertion.assertThat(result)
                .outputRowsCount(250)
                .symbolStats(y, stats -> stats.isEqualTo(yStats))
                .symbolStats(z, stats -> stats.distinctValuesCount(187.5).nullsFraction(0.25));
        Assertions.assertThat(result.getSymbolStatistics().keySet()).containsExactly(y, x, z);
    }

    @Test
    public void testWideTableOrAndNotFilters()
    {
        int columns = 4;
        PlanNodeStatsEstimate.Builder inputBuilder = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(100_000.0);
        for (int i = 0; i < columns; i++) {
            inputBuilder.addSymbolStatistics(
                    new Symbol(DOUBLE, "c" + i),
                    SymbolStatsEstimate.builder()
                            .setLowValue(0.0)
                            .setHighValue(10_000.0)
                            .setDistinctValuesCount(i == 2 ? 89_000.0 : 1_000.0)
                            .setNullsFraction(i == 3 ? 0.4 : 0.1)
                            .setAverageRowSize(8.0)
                            .build());
        }
        PlanNodeStatsEstimate wideInput = inputBuilder.build();
        Symbol c0Symbol = new Symbol(DOUBLE, "c0");
        Symbol c1Symbol = new Symbol(DOUBLE, "c1");
        Symbol c2Symbol = new Symbol(DOUBLE, "c2");
        Symbol c3Symbol = new Symbol(DOUBLE, "c3");
        PlanNodeStatsEstimate narrowTwoColInput = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(100_000.0)
                .addSymbolStatistics(c0Symbol, wideInput.getSymbolStatistics(c0Symbol))
                .addSymbolStatistics(c1Symbol, wideInput.getSymbolStatistics(c1Symbol))
                .build();
        PlanNodeStatsEstimate narrowOneColInput = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(100_000.0)
                .addSymbolStatistics(c0Symbol, wideInput.getSymbolStatistics(c0Symbol))
                .build();

        Reference c0 = new Reference(DOUBLE, "c0");
        Reference c1 = new Reference(DOUBLE, "c1");

        // Multi-term OR touching only 2 of 4 columns: narrowTwoColInput takes the un-narrowed path
        ImmutableList.Builder<Expression> orTerms = ImmutableList.builder();
        for (int i = 0; i < 100; i++) {
            orTerms.add(new Logical(AND, ImmutableList.of(
                    comparison(EQUAL, c0, new Constant(DOUBLE, (double) i)),
                    comparison(EQUAL, c1, new Constant(DOUBLE, (double) (i % 10))))));
        }
        Expression orPredicate = new Logical(OR, orTerms.build());

        PlanNodeStatsEstimate narrowOr = filterStats(orPredicate, session, narrowTwoColInput);
        PlanNodeStatsEstimate wideOr = filterStats(orPredicate, session, wideInput);
        PlanNodeStatsAssertion.assertThat(wideOr)
                .outputRowsCount(narrowOr.getOutputRowCount())
                .symbolStats(c0Symbol, s -> s.isEqualTo(narrowOr.getSymbolStatistics(c0Symbol)))
                .symbolStats(c1Symbol, s -> s.isEqualTo(narrowOr.getSymbolStatistics(c1Symbol)))
                // c2 has NDV 89,000 > outputRowCount, so normalization clamps NDV and halves nullsFraction (0.1 -> 0.05)
                .symbolStats(c2Symbol, s -> s.distinctValuesCount(narrowOr.getOutputRowCount() * 0.95).nullsFraction(0.05))
                // c3 has NDV 1,000 > outputRowCount, so normalization clamps NDV and halves nullsFraction (0.4 -> 0.2)
                .symbolStats(c3Symbol, s -> s.distinctValuesCount(narrowOr.getOutputRowCount() * 0.8).nullsFraction(0.2));

        // Multi-term correlated AND touching only 1 of 4 columns: narrowOneColInput takes the un-narrowed path
        ImmutableList.Builder<Expression> andTerms = ImmutableList.builder();
        for (int i = 0; i < 100; i++) {
            andTerms.add(comparison(NOT_EQUAL, c0, new Constant(DOUBLE, (double) i)));
        }
        Expression andPredicate = new Logical(AND, andTerms.build());
        PlanNodeStatsEstimate narrowAnd = filterStats(andPredicate, session, narrowOneColInput);
        PlanNodeStatsEstimate wideAnd = filterStats(andPredicate, session, wideInput);
        PlanNodeStatsAssertion.assertThat(wideAnd)
                .outputRowsCount(81_000)
                .symbolStats(c0Symbol, s -> s.isEqualTo(narrowAnd.getSymbolStatistics(c0Symbol)))
                // Of 81,000 rows, 72,900 are non-null. Split the difference with the capped NDV of 81,000.
                .symbolStats(c2Symbol, s -> s.distinctValuesCount(76_950.0).nullsFraction(0.05))
                .symbolStats(c3Symbol, s -> s.distinctValuesCount(1_000.0).nullsFraction(0.4));

        // NOT over multi-term OR on wide table: narrowTwoColInput takes the un-narrowed path
        Expression notOrPredicate = not(orPredicate);
        PlanNodeStatsEstimate narrowNotOr = filterStats(notOrPredicate, session, narrowTwoColInput);
        PlanNodeStatsEstimate wideNotOr = filterStats(notOrPredicate, session, wideInput);
        PlanNodeStatsAssertion.assertThat(wideNotOr)
                .outputRowsCount(narrowNotOr.getOutputRowCount())
                .symbolStats(c0Symbol, s -> s.isEqualTo(narrowNotOr.getSymbolStatistics(c0Symbol)))
                .symbolStats(c1Symbol, s -> s.isEqualTo(narrowNotOr.getSymbolStatistics(c1Symbol)))
                .symbolStats(c2Symbol, s -> s.distinctValuesCount(89_000.0).nullsFraction(0.1))
                .symbolStats(c3Symbol, s -> s.distinctValuesCount(1_000.0).nullsFraction(0.4));
    }

    @Test
    public void testUnsupportedPredicateDiscardsUnreferencedStatistics()
    {
        for (String name : ImmutableList.of("x", "noStats")) {
            Expression predicate = new Call(SIN, ImmutableList.of(new Reference(DOUBLE, name)));
            Assertions.assertThat(filterStats(predicate, session, standardInputStatistics)).isSameAs(PlanNodeStatsEstimate.unknown());
        }
    }

    @Test
    public void testUnknownRowCountPreservesUnreferencedStatistics()
    {
        assertExpression(comparison(LESS_THAN, new Call(RANDOM, ImmutableList.of()), new Constant(DOUBLE, 0.5)))
                .outputRowsCountUnknown()
                .symbolStats("x", stats -> stats.isEqualTo(xStats))
                .symbolStats("y", stats -> stats.isEqualTo(yStats));
        Expression sum = new Call(ADD_DOUBLE, ImmutableList.of(new Reference(DOUBLE, "noStats"), new Constant(DOUBLE, 1.0)));
        assertExpression(comparison(GREATER_THAN, sum, new Constant(DOUBLE, 5.0)))
                .outputRowsCountUnknown()
                .symbolStats("x", stats -> stats.isEqualTo(xStats));
    }

    @Test
    public void testIsNullAddsMissingStatistics()
    {
        Symbol missing = new Symbol(DOUBLE, "missing");
        assertExpression(new IsNull(missing.toSymbolReference()))
                .outputRowsCountUnknown()
                .symbolStats(missing, stats -> stats.distinctValuesCount(0).nullsFraction(1))
                .symbolStats("x", stats -> stats.isEqualTo(xStats));
    }

    @Test
    public void testIsNullWithUnknownNullFraction()
    {
        Symbol unknownNulls = new Symbol(DOUBLE, "unknownNulls");
        PlanNodeStatsEstimate input = PlanNodeStatsEstimate.buildFrom(standardInputStatistics)
                .addSymbolStatistics(unknownNulls, xStats.mapNullsFraction(_ -> NaN))
                .build();
        assertExpression(new IsNull(unknownNulls.toSymbolReference()), input)
                .outputRowsCountUnknown()
                .symbolStats(unknownNulls, SymbolStatsAssertion::empty)
                .symbolStats("x", stats -> stats.isEqualTo(xStats));
    }

    @Test
    public void testUnreferencedStatisticsWithMissingPredicateSymbol()
    {
        Symbol a = new Symbol(DOUBLE, "a");
        Symbol b = new Symbol(DOUBLE, "b");
        Symbol noStats = new Symbol(DOUBLE, "noStats");
        // Unreferenced column estimate does not depend on whether unrelated columns also have stats
        Session factorSession = Session.builder(session)
                .setSystemProperty(FILTER_CONJUNCTION_INDEPENDENCE_FACTOR, "0.75")
                .build();
        Symbol k = new Symbol(DOUBLE, "k");
        SymbolStatsEstimate kStats = SymbolStatsEstimate.builder()
                .setLowValue(NEGATIVE_INFINITY)
                .setHighValue(POSITIVE_INFINITY)
                .setDistinctValuesCount(1000.0)
                .setNullsFraction(0.0)
                .build();
        Expression predicateWithNoStatsSymbol = new Logical(AND, ImmutableList.of(
                comparison(GREATER_THAN, a.toSymbolReference(), new Constant(DOUBLE, 0.0)),
                new Call(IS_NAN, ImmutableList.of(noStats.toSymbolReference()))));
        PlanNodeStatsEstimate twoKnownCols = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(1000.0)
                .addSymbolStatistics(a, xStats)
                .addSymbolStatistics(k, kStats)
                .build();
        PlanNodeStatsEstimate threeKnownCols = PlanNodeStatsEstimate.buildFrom(twoKnownCols)
                .addSymbolStatistics(b, yStats)
                .build();
        PlanNodeStatsEstimate twoKnownResult = filterStats(predicateWithNoStatsSymbol, factorSession, twoKnownCols);
        PlanNodeStatsEstimate threeKnownResult = filterStats(predicateWithNoStatsSymbol, factorSession, threeKnownCols);
        Assertions.assertThat(twoKnownResult.getSymbolStatistics(k))
                .isEqualTo(threeKnownResult.getSymbolStatistics(k));
    }

    @Test
    public void testReferencedSymbolsNormalizedOnce()
    {
        // Referenced empty-range symbol with non-zero NDV is not normalized twice when narrowing:
        // equality between disjoint ranges produces empty range (nullsFraction = 1.0) with retained NDV = 2,
        // which normalizes once to NDV = 1.0 (a second normalization pass would halve it again to 0.5).
        Symbol leftDisjoint = new Symbol(DOUBLE, "leftDisjoint");
        Symbol rightDisjoint = new Symbol(DOUBLE, "rightDisjoint");
        SymbolStatsEstimate leftDisjointStats = new SymbolStatsEstimate(0.0, 10.0, 0.0, 8.0, 2.0);
        SymbolStatsEstimate rightDisjointStats = new SymbolStatsEstimate(20.0, 30.0, 0.0, 8.0, 2.0);
        Expression disjointEquality = comparison(EQUAL, leftDisjoint.toSymbolReference(), rightDisjoint.toSymbolReference());
        PlanNodeStatsEstimate narrowDisjointInput = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(1000.0)
                .addSymbolStatistics(leftDisjoint, leftDisjointStats)
                .addSymbolStatistics(rightDisjoint, rightDisjointStats)
                .build();
        PlanNodeStatsEstimate wideDisjointInput = PlanNodeStatsEstimate.buildFrom(narrowDisjointInput)
                .addSymbolStatistics(new Symbol(DOUBLE, "x"), xStats)
                .build();
        PlanNodeStatsEstimate narrowDisjointResult = filterStats(disjointEquality, session, narrowDisjointInput);
        PlanNodeStatsEstimate wideDisjointResult = filterStats(disjointEquality, session, wideDisjointInput);
        PlanNodeStatsAssertion.assertThat(wideDisjointResult)
                .outputRowsCount(500.0)
                .symbolStats(leftDisjoint, s -> s.distinctValuesCount(1.0).isEqualTo(narrowDisjointResult.getSymbolStatistics(leftDisjoint)))
                .symbolStats(rightDisjoint, s -> s.distinctValuesCount(1.0).isEqualTo(narrowDisjointResult.getSymbolStatistics(rightDisjoint)));
    }

    @Test
    public void testLetWithUnreferencedSymbols()
    {
        Symbol bound = new Symbol(DOUBLE, "bound");
        Expression sum = new Call(ADD_DOUBLE, ImmutableList.of(new Reference(DOUBLE, "x"), new Constant(DOUBLE, 1.0)));
        Expression predicate = new Let(
                bound,
                sum,
                new Logical(AND, ImmutableList.of(
                        comparison(GREATER_THAN_OR_EQUAL, bound.toSymbolReference(), new Constant(DOUBLE, -5.0)),
                        comparison(LESS_THAN_OR_EQUAL, bound.toSymbolReference(), new Constant(DOUBLE, 5.0)))));
        assertExpression(predicate)
                .outputRowsCount(1000 * 0.75 * 0.7 * 0.6)
                .symbolStats("y", stats -> stats.isEqualTo(yStats));
    }

    @Test
    public void testNormalizeBeforeFilteringZeroOrUnknownRows()
    {
        Expression predicate = comparison(EQUAL, new Reference(DOUBLE, "x"), new Constant(DOUBLE, 1.0));
        assertExpression(predicate, standardInputStatistics.mapOutputRowCount(_ -> 0.0)).equalTo(zeroStatistics);
        PlanNodeStatsEstimate unknownRows = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(new Symbol(INTEGER, "i"), new SymbolStatsEstimate(1, 3, 0, 4, 10))
                .addSymbolStatistics(new Symbol(DOUBLE, "x"), xStats)
                .build();
        assertExpression(predicate, unknownRows)
                .outputRowsCountUnknown()
                .symbolStats("i", INTEGER, stats -> stats.distinctValuesCount(3))
                .symbolStats("x", stats -> stats.isEqualTo(xStats));
    }

    private PlanNodeStatsAssertion assertExpression(Expression expression)
    {
        return assertExpression(expression, session);
    }

    private PlanNodeStatsAssertion assertExpression(Expression expression, PlanNodeStatsEstimate inputStatistics)
    {
        return assertExpression(expression, session, inputStatistics);
    }

    private PlanNodeStatsAssertion assertExpression(Expression expression, Session session)
    {
        return assertExpression(expression, session, standardInputStatistics);
    }

    private PlanNodeStatsAssertion assertExpression(Expression expression, Session session, PlanNodeStatsEstimate inputStatistics)
    {
        return PlanNodeStatsAssertion.assertThat(filterStats(expression, session, inputStatistics));
    }

    private PlanNodeStatsEstimate filterStats(Expression expression, Session session, PlanNodeStatsEstimate inputStatistics)
    {
        TransactionManager transactionManager = new TestingTransactionManager();
        Metadata metadata = TestingMetadataManager.builder().withTransactionManager(transactionManager).build();
        return transaction(transactionManager, metadata, new AllowAllAccessControl())
                .singleStatement()
                .execute(session, transactionSession -> {
                    return statsCalculator.filterStats(
                            inputStatistics,
                            expression,
                            transactionSession);
                });
    }

    private Expression not(Expression value)
    {
        return IrExpressions.not(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), value);
    }
}
