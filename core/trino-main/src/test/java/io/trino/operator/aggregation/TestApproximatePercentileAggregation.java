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
package io.trino.operator.aggregation;

import com.google.common.collect.ImmutableList;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.ArrayType;
import io.trino.sql.analyzer.TypeDescriptorProvider;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;

import static io.trino.block.BlockAssertions.createBlockOfReals;
import static io.trino.block.BlockAssertions.createDoubleRepeatBlock;
import static io.trino.block.BlockAssertions.createDoubleSequenceBlock;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createSequenceBlockOfReal;
import static io.trino.operator.aggregation.AggregationTestUtils.assertAggregation;
import static io.trino.operator.aggregation.AggregationTestUtils.assertAggregationFails;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestApproximatePercentileAggregation
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();

    private static final List<TypeDescriptorProvider> DOUBLE_APPROXIMATE_PERCENTILE = fromTypes(DOUBLE, DOUBLE);
    private static final List<TypeDescriptorProvider> DOUBLE_APPROXIMATE_PERCENTILE_WEIGHTED = fromTypes(DOUBLE, BIGINT, DOUBLE);
    private static final List<TypeDescriptorProvider> DOUBLE_APPROXIMATE_PERCENTILE_WEIGHTED_WITH_ACCURACY = fromTypes(DOUBLE, BIGINT, DOUBLE, DOUBLE);

    private static final List<TypeDescriptorProvider> LONG_APPROXIMATE_PERCENTILE = fromTypes(BIGINT, DOUBLE);
    private static final List<TypeDescriptorProvider> LONG_APPROXIMATE_PERCENTILE_WEIGHTED = fromTypes(BIGINT, BIGINT, DOUBLE);
    private static final List<TypeDescriptorProvider> LONG_APPROXIMATE_PERCENTILE_WEIGHTED_WITH_ACCURACY = fromTypes(BIGINT, BIGINT, DOUBLE, DOUBLE);

    private static final List<TypeDescriptorProvider> DOUBLE_APPROXIMATE_PERCENTILE_ARRAY = fromTypes(DOUBLE, new ArrayType(DOUBLE));
    private static final List<TypeDescriptorProvider> DOUBLE_APPROXIMATE_PERCENTILE_ARRAY_WEIGHTED = fromTypes(DOUBLE, BIGINT, new ArrayType(DOUBLE));

    private static final List<TypeDescriptorProvider> LONG_APPROXIMATE_PERCENTILE_ARRAY = fromTypes(BIGINT, new ArrayType(DOUBLE));
    private static final List<TypeDescriptorProvider> LONG_APPROXIMATE_PERCENTILE_ARRAY_WEIGHTED = fromTypes(BIGINT, BIGINT, new ArrayType(DOUBLE));

    private static final List<TypeDescriptorProvider> FLOAT_APPROXIMATE_PERCENTILE = fromTypes(REAL, DOUBLE);
    private static final List<TypeDescriptorProvider> FLOAT_APPROXIMATE_PERCENTILE_WEIGHTED = fromTypes(REAL, BIGINT, DOUBLE);
    private static final List<TypeDescriptorProvider> FLOAT_APPROXIMATE_PERCENTILE_WEIGHTED_WITH_ACCURACY = fromTypes(REAL, BIGINT, DOUBLE, DOUBLE);

    private static final List<TypeDescriptorProvider> FLOAT_APPROXIMATE_PERCENTILE_ARRAY = fromTypes(REAL, new ArrayType(DOUBLE));
    private static final List<TypeDescriptorProvider> FLOAT_APPROXIMATE_PERCENTILE_ARRAY_WEIGHTED = fromTypes(REAL, BIGINT, new ArrayType(DOUBLE));

    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testLongPartialStep()
    {
        // regular approx_percentile
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE,
                null,
                createLongsBlock(null, null),
                createRleBlock(0.5, 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE,
                1L,
                createLongsBlock(null, 1L),
                createRleBlock(0.5, 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE,
                2L,
                createLongsBlock(null, 1L, 2L, 3L),
                createRleBlock(0.5, 4));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE,
                2L,
                createLongsBlock(1L, 2L, 3L),
                createRleBlock(0.5, 3));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE,
                3L,
                createLongsBlock(1L, null, 2L, 2L, null, 2L, 2L, null, 2L, 2L, null, 3L, 3L, null, 3L, null, 3L, 4L, 5L, 6L, 7L),
                createRleBlock(0.5, 21));

        // array of approx_percentile
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_ARRAY,
                null,
                createLongsBlock(null, null),
                createRleBlock(ImmutableList.of(0.5), 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_ARRAY,
                null,
                createLongsBlock(null, null),
                createRleBlock(ImmutableList.of(0.5, 0.99), 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(1L, 1L),
                createLongsBlock(null, 1L),
                createRleBlock(ImmutableList.of(0.5, 0.5), 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(1L, 2L, 3L),
                createLongsBlock(null, 1L, 2L, 3L),
                createRleBlock(ImmutableList.of(0.2, 0.5, 0.8), 4));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(2L, 3L),
                createLongsBlock(1L, 2L, 3L),
                createRleBlock(ImmutableList.of(0.5, 0.99), 3));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(1L, 3L),
                createLongsBlock(1L, null, 2L, 2L, null, 2L, 2L, null, 2L, 2L, null, 3L, 3L, null, 3L, null, 3L, 4L, 5L, 6L, 7L),
                createRleBlock(ImmutableList.of(0.01, 0.5), 21));

        // unsorted percentiles
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(3L, 1L, 2L),
                createLongsBlock(null, 1L, 2L, 3L),
                createRleBlock(ImmutableList.of(0.8, 0.2, 0.5), 4));

        // weighted approx_percentile
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_WEIGHTED,
                null,
                createLongsBlock(null, null),
                createLongsBlock(1L, 1L),
                createRleBlock(0.5, 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_WEIGHTED,
                1L,
                createLongsBlock(null, 1L),
                createDoublesBlock(1.0, 1.0),
                createRleBlock(0.5, 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_WEIGHTED,
                2L,
                createLongsBlock(null, 1L, 2L, 3L),
                createDoublesBlock(1.0, 1.0, 1.0, 1.0),
                createRleBlock(0.5, 4));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_WEIGHTED,
                2L,
                createLongsBlock(1L, 2L, 3L),
                createDoublesBlock(1.0, 1.0, 1.0),
                createRleBlock(0.5, 3));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_WEIGHTED,
                2L,
                createLongsBlock(1L, 2L, 3L),
                createDoublesBlock(23.4, 23.4, 23.4),
                createRleBlock(0.5, 3));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_WEIGHTED,
                3L,
                createLongsBlock(1L, null, 2L, null, 2L, null, 2L, null, 3L, null, 3L, null, 3L, 4L, 5L, 6L, 7L),
                createDoublesBlock(1.0, 1.0, 2.0, 1.0, 2.0, 1.0, 2.0, 1.0, 2.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0),
                createRleBlock(0.5, 17));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_WEIGHTED,
                3L,
                createLongsBlock(1L, null, 2L, null, 2L, null, 2L, null, 3L, null, 3L, null, 3L, 4L, 5L, 6L, 7L),
                createDoublesBlock(1.1, 1.1, 2.2, 1.1, 2.2, 1.1, 2.2, 1.1, 2.2, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1),
                createRleBlock(0.5, 17));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_WEIGHTED_WITH_ACCURACY,
                9900L,
                createLongSequenceBlock(0, 10000),
                createDoubleRepeatBlock(1.0, 10000),
                createRleBlock(0.99, 10000),
                createRleBlock(0.001, 10000));

        // weighted + array of approx_percentile
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                LONG_APPROXIMATE_PERCENTILE_ARRAY_WEIGHTED,
                ImmutableList.of(2L, 3L),
                createLongsBlock(1L, 2L, 3L),
                createDoublesBlock(4.0, 2.0, 1.0),
                createRleBlock(ImmutableList.of(0.5, 0.8), 3));
    }

    @Test
    public void testFloatPartialStep()
    {
        // regular approx_percentile
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE,
                null,
                createBlockOfReals(null, null),
                createRleBlock(0.5, 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE,
                1.0f,
                createBlockOfReals(null, 1.0f),
                createRleBlock(0.5, 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE,
                2.0f,
                createBlockOfReals(null, 1.0f, 2.0f, 3.0f),
                createRleBlock(0.5, 4));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE,
                1.0f,
                createBlockOfReals(-1.0f, 1.0f),
                createRleBlock(0.5, 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE,
                -1.0f,
                createBlockOfReals(-2.0f, 3.0f, -1.0f),
                createRleBlock(0.5, 3));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE,
                2.0f,
                createBlockOfReals(1.0f, 2.0f, 3.0f),
                createRleBlock(0.5, 3));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE,
                3.0f,
                createBlockOfReals(1.0f, null, 2.0f, 2.0f, null, 2.0f, 2.0f, null, 2.0f, 2.0f, null, 3.0f, 3.0f, null, 3.0f, null, 3.0f, 4.0f, 5.0f, 6.0f, 7.0f),
                createRleBlock(0.5, 21));

        // array of approx_percentile
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_ARRAY,
                null,
                createBlockOfReals(null, null),
                createRleBlock(ImmutableList.of(0.5), 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_ARRAY,
                null,
                createBlockOfReals(null, null),
                createRleBlock(ImmutableList.of(0.5, 0.5), 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(1.0f, 1.0f),
                createBlockOfReals(null, 1.0f),
                createRleBlock(ImmutableList.of(0.5, 0.5), 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(1.0f, 2.0f, 3.0f),
                createBlockOfReals(null, 1.0f, 2.0f, 3.0f),
                createRleBlock(ImmutableList.of(0.2, 0.5, 0.8), 4));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(2.0f, 3.0f),
                createBlockOfReals(1.0f, 2.0f, 3.0f),
                createRleBlock(ImmutableList.of(0.5, 0.99), 3));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(1.0f, 3.0f),
                createBlockOfReals(1.0f, null, 2.0f, 2.0f, null, 2.0f, 2.0f, null, 2.0f, 2.0f, null, 3.0f, 3.0f, null, 3.0f, null, 3.0f, 4.0f, 5.0f, 6.0f, 7.0f),
                createRleBlock(ImmutableList.of(0.01, 0.5), 21));

        // unsorted percentiles
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(3.0f, 1.0f, 2.0f),
                createBlockOfReals(null, 1.0f, 2.0f, 3.0f),
                createRleBlock(ImmutableList.of(0.8, 0.2, 0.5), 4));

        // weighted approx_percentile
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_WEIGHTED,
                null,
                createBlockOfReals(null, null),
                createLongsBlock(1L, 1L),
                createRleBlock(0.5, 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_WEIGHTED,
                1.0f,
                createBlockOfReals(null, 1.0f),
                createDoublesBlock(1.0, 1.0),
                createRleBlock(0.5, 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_WEIGHTED,
                2.0f,
                createBlockOfReals(null, 1.0f, 2.0f, 3.0f),
                createDoublesBlock(1.0, 1.0, 1.0, 1.0),
                createRleBlock(0.5, 4));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_WEIGHTED,
                2.0f,
                createBlockOfReals(1.0f, 2.0f, 3.0f),
                createDoublesBlock(1.0, 1.0, 1.0),
                createRleBlock(0.5, 3));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_WEIGHTED,
                2.75f,
                createBlockOfReals(1.0f, null, 2.0f, null, 2.0f, null, 2.0f, null, 3.0f, null, 3.0f, null, 3.0f, 4.0f, 5.0f, 6.0f, 7.0f),
                createDoublesBlock(1.0, 1.0, 2.0, 1.0, 2.0, 1.0, 2.0, 1.0, 2.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0),
                createRleBlock(0.5, 17));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_WEIGHTED,
                2.75f,
                createBlockOfReals(1.0f, null, 2.0f, null, 2.0f, null, 2.0f, null, 3.0f, null, 3.0f, null, 3.0f, 4.0f, 5.0f, 6.0f, 7.0f),
                createDoublesBlock(1.1, 1.1, 2.2, 1.1, 2.2, 1.1, 2.2, 1.1, 2.2, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1),
                createRleBlock(0.5, 17));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_WEIGHTED_WITH_ACCURACY,
                9900.0f,
                createSequenceBlockOfReal(0, 10000),
                createDoubleRepeatBlock(1, 10000),
                createRleBlock(0.99, 10000),
                createRleBlock(0.001, 10000));

        // weighted + array of approx_percentile
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                FLOAT_APPROXIMATE_PERCENTILE_ARRAY_WEIGHTED,
                ImmutableList.of(1.5f, 2.6f),
                createBlockOfReals(1.0f, 2.0f, 3.0f),
                createDoublesBlock(4.0, 2.0, 1.0),
                createRleBlock(ImmutableList.of(0.5, 0.8), 3));

        // invalid inputs
        for (Float invalidValue : List.of(Float.NaN, Float.NEGATIVE_INFINITY, Float.POSITIVE_INFINITY)) {
            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    FLOAT_APPROXIMATE_PERCENTILE,
                    createBlockOfReals(invalidValue),
                    createRleBlock(0.5, 1))
                    .isInstanceOf(TrinoException.class)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    FLOAT_APPROXIMATE_PERCENTILE_ARRAY,
                    createBlockOfReals(invalidValue),
                    createRleBlock(ImmutableList.of(0.5, 0.75), 1))
                    .isInstanceOf(TrinoException.class)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    FLOAT_APPROXIMATE_PERCENTILE_WEIGHTED,
                    createBlockOfReals(1.0f),
                    createDoublesBlock((double) invalidValue),
                    createDoublesBlock(0.5))
                    .isInstanceOf(TrinoException.class)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    FLOAT_APPROXIMATE_PERCENTILE_WEIGHTED,
                    createBlockOfReals(invalidValue),
                    createDoublesBlock(1.0),
                    createRleBlock(0.5, 1))
                    .isInstanceOf(TrinoException.class)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    FLOAT_APPROXIMATE_PERCENTILE_ARRAY_WEIGHTED,
                    createBlockOfReals(invalidValue),
                    createDoublesBlock(1.0),
                    createRleBlock(ImmutableList.of(0.5, 0.75), 1))
                    .isInstanceOf(TrinoException.class)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    FLOAT_APPROXIMATE_PERCENTILE_ARRAY_WEIGHTED,
                    createBlockOfReals(1.0f),
                    createDoublesBlock((double) invalidValue),
                    createRleBlock(ImmutableList.of(0.5, 0.75), 1))
                    .isInstanceOf(TrinoException.class)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

            // for deprecated approx_percentile with accuracy we only validate accuracy for backward compatibility
            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    FLOAT_APPROXIMATE_PERCENTILE_WEIGHTED_WITH_ACCURACY,
                    createBlockOfReals(1.0f),
                    createDoublesBlock(1.0),
                    createDoublesBlock(0.99),
                    createDoublesBlock((double) invalidValue))
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);
        }
    }

    @Test
    public void testDoublePartialStep()
    {
        // regular approx_percentile
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE,
                null,
                createDoublesBlock(null, null),
                createRleBlock(0.5, 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE,
                1.0,
                createDoublesBlock(null, 1.0),
                createRleBlock(0.5, 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE,
                2.0,
                createDoublesBlock(null, 1.0, 2.0, 3.0),
                createRleBlock(0.5, 4));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE,
                2.0,
                createDoublesBlock(1.0, 2.0, 3.0),
                createRleBlock(0.5, 3));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE,
                3.0,
                createDoublesBlock(1.0, null, 2.0, 2.0, null, 2.0, 2.0, null, 2.0, 2.0, null, 3.0, 3.0, null, 3.0, null, 3.0, 4.0, 5.0, 6.0, 7.0),
                createRleBlock(0.5, 21));

        // array of approx_percentile
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_ARRAY,
                null,
                createDoublesBlock(null, null),
                createRleBlock(ImmutableList.of(0.5), 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_ARRAY,
                null,
                createDoublesBlock(null, null),
                createRleBlock(ImmutableList.of(0.5, 0.5), 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(1.0, 1.0),
                createDoublesBlock(null, 1.0),
                createRleBlock(ImmutableList.of(0.5, 0.5), 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(1.0, 2.0, 3.0),
                createDoublesBlock(null, 1.0, 2.0, 3.0),
                createRleBlock(ImmutableList.of(0.2, 0.5, 0.8), 4));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(2.0, 3.0),
                createDoublesBlock(1.0, 2.0, 3.0),
                createRleBlock(ImmutableList.of(0.5, 0.99), 3));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(1.0, 3.0),
                createDoublesBlock(1.0, null, 2.0, 2.0, null, 2.0, 2.0, null, 2.0, 2.0, null, 3.0, 3.0, null, 3.0, null, 3.0, 4.0, 5.0, 6.0, 7.0),
                createRleBlock(ImmutableList.of(0.01, 0.5), 21));

        // unsorted percentiles
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_ARRAY,
                ImmutableList.of(3.0, 1.0, 2.0),
                createDoublesBlock(null, 1.0, 2.0, 3.0),
                createRleBlock(ImmutableList.of(0.8, 0.2, 0.5), 4));

        // weighted approx_percentile
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_WEIGHTED,
                null,
                createDoublesBlock(null, null),
                createLongsBlock(1L, 1L),
                createRleBlock(0.5, 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_WEIGHTED,
                1.0,
                createDoublesBlock(null, 1.0),
                createDoublesBlock(1.0, 1.0),
                createRleBlock(0.5, 2));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_WEIGHTED,
                2.0,
                createDoublesBlock(null, 1.0, 2.0, 3.0),
                createDoublesBlock(1.0, 1.0, 1.0, 1.0),
                createRleBlock(0.5, 4));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_WEIGHTED,
                2.0,
                createDoublesBlock(1.0, 2.0, 3.0),
                createDoublesBlock(1.0, 1.0, 1.0),
                createRleBlock(0.5, 3));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_WEIGHTED,
                2.75,
                createDoublesBlock(1.0, null, 2.0, null, 2.0, null, 2.0, null, 3.0, null, 3.0, null, 3.0, 4.0, 5.0, 6.0, 7.0),
                createDoublesBlock(1.0, 1.0, 2.0, 1.0, 2.0, 1.0, 2.0, 1.0, 2.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0),
                createRleBlock(0.5, 17));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_WEIGHTED,
                2.75,
                createDoublesBlock(1.0, null, 2.0, null, 2.0, null, 2.0, null, 3.0, null, 3.0, null, 3.0, 4.0, 5.0, 6.0, 7.0),
                createDoublesBlock(1.1, 1.1, 2.2, 1.1, 2.2, 1.1, 2.2, 1.1, 2.2, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1),
                createRleBlock(0.5, 17));

        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_WEIGHTED_WITH_ACCURACY,
                9900.0,
                createDoubleSequenceBlock(0, 10000),
                createDoubleRepeatBlock(1.0, 10000),
                createRleBlock(0.99, 10000),
                createRleBlock(0.001, 10000));

        // weighted + array of approx_percentile
        assertAggregation(
                FUNCTION_RESOLUTION,
                "approx_percentile",
                DOUBLE_APPROXIMATE_PERCENTILE_ARRAY_WEIGHTED,
                ImmutableList.of(1.5, 2.6000000000000005),
                createDoublesBlock(1.0, 2.0, 3.0),
                createDoublesBlock(4.0, 2.0, 1.0),
                createRleBlock(ImmutableList.of(0.5, 0.8), 3));

        // invalid inputs
        for (Double invalidValue : List.of(Double.NaN, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY)) {
            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    DOUBLE_APPROXIMATE_PERCENTILE,
                    createDoublesBlock(invalidValue),
                    createDoublesBlock(0.5))
                    .isInstanceOf(TrinoException.class)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    DOUBLE_APPROXIMATE_PERCENTILE_ARRAY,
                    createDoublesBlock(invalidValue),
                    createRleBlock(ImmutableList.of(0.5, 0.75), 1))
                    .isInstanceOf(TrinoException.class)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    DOUBLE_APPROXIMATE_PERCENTILE_WEIGHTED,
                    createDoublesBlock(invalidValue),
                    createDoublesBlock(1.0),
                    createRleBlock(0.5, 1))
                    .isInstanceOf(TrinoException.class)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    DOUBLE_APPROXIMATE_PERCENTILE_WEIGHTED,
                    createDoublesBlock(1.0),
                    createDoublesBlock(invalidValue),
                    createRleBlock(0.5, 1))
                    .isInstanceOf(TrinoException.class)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    DOUBLE_APPROXIMATE_PERCENTILE_ARRAY_WEIGHTED,
                    createDoublesBlock(1.0),
                    createDoublesBlock(invalidValue),
                    createRleBlock(ImmutableList.of(0.5, 0.75), 1))
                    .isInstanceOf(TrinoException.class)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    DOUBLE_APPROXIMATE_PERCENTILE_ARRAY_WEIGHTED,
                    createDoublesBlock(invalidValue),
                    createDoublesBlock(1.0),
                    createRleBlock(ImmutableList.of(0.5, 0.75), 1))
                    .isInstanceOf(TrinoException.class)
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

            // for deprecated approx_percentile with accuracy we only validate accuracy for backward compatibility
            assertAggregationFails(
                    FUNCTION_RESOLUTION,
                    "approx_percentile",
                    DOUBLE_APPROXIMATE_PERCENTILE_WEIGHTED_WITH_ACCURACY,
                    createDoublesBlock(1.0),
                    createDoublesBlock(1.0),
                    createDoublesBlock(0.99),
                    createDoublesBlock(invalidValue))
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT);
        }
    }

    @Test
    public void testTotalWeightOutOfRange()
    {
        for (String type : ImmutableList.of("bigint", "real", "double")) {
            for (String percentile : ImmutableList.of("0.5e0", "ARRAY[0e0, 0.5e0]")) {
                assertTotalWeightOutOfRange("SELECT approx_percentile(CAST(x AS %s), 1e308, %s) FROM (VALUES 1, 2, 3) t(x)".formatted(type, percentile));
                assertTotalWeightOutOfRange("SELECT approx_percentile(CAST(x AS %s), 6e199, %s) FROM (VALUES 1, 2) t(x)".formatted(type, percentile));
                // partial aggregation runs on each UNION ALL branch, so this covers combine
                assertTotalWeightOutOfRange("SELECT approx_percentile(CAST(x AS %s), 6e199, %s) FROM (SELECT 1 UNION ALL SELECT 2) t(x)".formatted(type, percentile));
            }
        }
    }

    private void assertTotalWeightOutOfRange(String query)
    {
        assertThat(assertions.query(query))
                .failure()
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("Total weight of values must not exceed 1e200");
    }

    @Test
    public void testLargeTotalWeight()
    {
        assertThat(assertions.query("SELECT approx_percentile((x - 2500) * 3600000000000000, 1e196, 0.5e0) BETWEEN -1e16 AND 1e16 FROM UNNEST(sequence(1, 5000)) t(x)"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT approx_percentile(CAST((x - 2500) * 1.3e35 AS real), 1e196, 0.5e0) BETWEEN -2e35 AND 2e35 FROM UNNEST(sequence(1, 5000)) t(x)"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT approx_percentile(x * 1e12, 1e196, 0.5e0) BETWEEN 2490e12 AND 2510e12 FROM UNNEST(sequence(1, 5000)) t(x)"))
                .matches("VALUES true");
    }

    private static Block createRleBlock(double percentile, int positionCount)
    {
        BlockBuilder blockBuilder = DOUBLE.createFixedSizeBlockBuilder(1);
        DOUBLE.writeDouble(blockBuilder, percentile);
        return RunLengthEncodedBlock.create(blockBuilder.build(), positionCount);
    }

    private static Block createRleBlock(Iterable<Double> percentiles, int positionCount)
    {
        ArrayBlockBuilder arrayBuilder = new ArrayType(DOUBLE).createBlockBuilder(null, 1);
        arrayBuilder.buildEntry(elementBuilder -> {
            for (double percentile : percentiles) {
                DOUBLE.writeDouble(elementBuilder, percentile);
            }
        });
        return RunLengthEncodedBlock.create(arrayBuilder.build(), positionCount);
    }
}
