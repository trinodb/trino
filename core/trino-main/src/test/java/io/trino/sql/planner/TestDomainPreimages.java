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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Bytes;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.connector.CatalogServiceProvider;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.FunctionPreimages;
import io.trino.metadata.FunctionPreimages.BoundPreimage;
import io.trino.metadata.GlobalFunctionCatalog;
import io.trino.metadata.LanguageFunctionProvider;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.DomainProjection;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.PreimageResult;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.sql.InterpretedFunctionInvoker;
import io.trino.tracing.TracingMetadata;
import io.trino.type.CharVarcharCoercion;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.concat;
import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.ALLOW_UNSAFE_PUSHDOWN;
import static io.trino.SystemSessionProperties.LEGACY_VARCHAR_TO_CHAR_COERCION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.operator.scalar.CharToVarcharCast.charToVarcharCast;
import static io.trino.operator.scalar.CharacterStringCasts.varcharToCharCast;
import static io.trino.spi.function.PreimageResult.Exactness.EXACT;
import static io.trino.spi.predicate.Domain.multipleValues;
import static io.trino.spi.predicate.Range.greaterThan;
import static io.trino.spi.predicate.Range.greaterThanOrEqual;
import static io.trino.spi.predicate.Range.lessThan;
import static io.trino.spi.predicate.Range.lessThanOrEqual;
import static io.trino.spi.predicate.Range.range;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.Chars.trimTrailingSpaces;
import static io.trino.spi.type.Chars.truncateToLengthAndTrimSpaces;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_DAY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.type.Reals.toReal;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestDomainPreimages
{
    private static final Session UNSAFE_PUSHDOWN = Session.builder(TEST_SESSION).setSystemProperty(ALLOW_UNSAFE_PUSHDOWN, "true").build();

    @Test
    public void testNone()
    {
        assertThat(castPreimage(Domain.none(BIGINT), INTEGER)).isEqualTo(Domain.none(INTEGER));
    }

    @Test
    public void testAll()
    {
        assertThat(castPreimage(Domain.all(BIGINT), INTEGER)).isEqualTo(Domain.all(INTEGER));
    }

    @Test
    public void testOnlyNull()
    {
        assertThat(castPreimage(Domain.onlyNull(BIGINT), INTEGER)).isEqualTo(Domain.onlyNull(INTEGER));
    }

    @Test
    public void testCoercedValueSameAsOriginal()
    {
        assertThat(castPreimage(multipleValues(BIGINT, ImmutableList.of(1L, 10000L, -2000L)), SMALLINT)).isEqualTo(multipleValues(SMALLINT, ImmutableList.of(1L, 10000L, -2000L)));

        Domain original = Domain.create(
                ValueSet.ofRanges(
                        lessThan(DOUBLE, 0.0),
                        range(DOUBLE, 0.0, false, 1.0, false),
                        range(DOUBLE, 2.0, true, 3.0, true),
                        greaterThan(DOUBLE, 4.0)),
                true);
        assertThat(castPreimage(original, REAL)).isEqualTo(Domain.create(
                ValueSet.ofRanges(
                        range(REAL, toReal(Float.NEGATIVE_INFINITY), true, toReal(0.0f), false),
                        range(REAL, toReal(0.0f), false, toReal(1.0f), false),
                        range(REAL, toReal(2.0f), true, toReal(3.0f), true),
                        range(REAL, toReal(4.0f), false, toReal(Float.POSITIVE_INFINITY), true)),
                true));
    }

    @Test
    public void testOutsideTargetTypeRange()
    {
        assertThat(castPreimage(multipleValues(BIGINT, ImmutableList.of(1L, 10000000000L, -2000L)), SMALLINT)).isEqualTo(multipleValues(SMALLINT, ImmutableList.of(1L, -2000L)));

        assertThat(castPreimage(
                Domain.create(
                        ValueSet.ofRanges(range(DOUBLE, 0.0, true, ((double) Float.MAX_VALUE) * 10, true)),
                        true),
                REAL)).isEqualTo(Domain.create(
                ValueSet.ofRanges(range(REAL, toReal(0.0f), true, toReal(Float.POSITIVE_INFINITY), false)),
                true));

        // low below and high above target type range
        assertThat(castPreimage(
                Domain.create(
                        ValueSet.ofRanges(
                                range(DOUBLE, ((double) Float.MAX_VALUE) * -2, true, ((double) Float.MAX_VALUE) * 10, true)),
                        true),
                REAL)).isEqualTo(Domain.create(ValueSet.ofRanges(range(REAL, toReal(Float.NEGATIVE_INFINITY), false, toReal(Float.POSITIVE_INFINITY), false)), true));

        assertThat(castPreimage(
                Domain.create(
                        ValueSet.ofRanges(
                                range(DOUBLE, Double.NEGATIVE_INFINITY, true, Double.POSITIVE_INFINITY, true)),
                        true),
                REAL)).isEqualTo(Domain.create(
                ValueSet.ofRanges(
                        range(REAL, toReal(Float.NEGATIVE_INFINITY), true, toReal(Float.POSITIVE_INFINITY), true)),
                true));

        assertThat(castPreimage(
                Domain.create(
                        ValueSet.ofRanges(
                                range(BIGINT, ((long) Integer.MAX_VALUE) * -2, false, ((long) Integer.MAX_VALUE) * 10, false)),
                        true),
                INTEGER)).isEqualTo(Domain.create(ValueSet.all(INTEGER), true));

        assertThat(castPreimage(
                Domain.create(
                        ValueSet.ofRanges(
                                range(DOUBLE, Double.NEGATIVE_INFINITY, true, Double.POSITIVE_INFINITY, true)),
                        true),
                INTEGER)).isEqualTo(Domain.create(ValueSet.all(INTEGER), true));

        // Low and high below target type range
        assertThat(castPreimage(
                Domain.create(
                        ValueSet.ofRanges(
                                range(BIGINT, ((long) Integer.MAX_VALUE) * -4, false, ((long) Integer.MAX_VALUE) * -2, false)),
                        false),
                INTEGER)).isEqualTo(Domain.none(INTEGER));

        assertThat(castPreimage(
                Domain.create(
                        ValueSet.ofRanges(
                                range(DOUBLE, ((double) Float.MAX_VALUE) * -4, true, ((double) Float.MAX_VALUE) * -2, true)),
                        true),
                REAL)).isEqualTo(Domain.onlyNull(REAL));

        // Low and high above target type range
        assertThat(castPreimage(
                Domain.create(
                        ValueSet.ofRanges(
                                range(BIGINT, ((long) Integer.MAX_VALUE) * 2, false, ((long) Integer.MAX_VALUE) * 4, false)),
                        false),
                INTEGER)).isEqualTo(Domain.none(INTEGER));

        assertThat(castPreimage(
                Domain.create(
                        ValueSet.ofRanges(
                                range(DOUBLE, ((double) Float.MAX_VALUE) * 2, true, ((double) Float.MAX_VALUE) * 4, true)),
                        true),
                REAL)).isEqualTo(Domain.onlyNull(REAL));

        // A finite lower bound excludes negative infinity and NaN.
        assertThat(castPreimage(
                Domain.create(
                        ValueSet.ofRanges(
                                greaterThanOrEqual(DOUBLE, ((double) Float.MAX_VALUE) * -4),
                                range(DOUBLE, 0.0, true, 1.0, true)),
                        true),
                REAL)).isEqualTo(Domain.create(ValueSet.ofRanges(range(REAL, toReal(Float.NEGATIVE_INFINITY), false, toReal(Float.POSITIVE_INFINITY), true)), true));
    }

    @Test
    public void testTruncatedCoercedValue()
    {
        assertThat(castPreimage(
                Domain.create(
                        ValueSet.ofRanges(
                                range(createDecimalType(6, 3), 123456L, true, 234567L, false)),
                        true),
                createDecimalType(6, 1))).isEqualTo(Domain.create(
                ValueSet.ofRanges(
                        // The cast fails beyond three integer digits, so a filter must keep those inputs
                        lessThan(createDecimalType(6, 1), -9999L),
                        range(createDecimalType(6, 1), 1235L, true, 2346L, false),
                        greaterThan(createDecimalType(6, 1), 9999L)),
                true));
    }

    @Test
    public void testIntegerRoundingFibers()
    {
        for (Type inputType : List.of(INTEGER, BIGINT)) {
            for (Type resultType : List.of(REAL, DOUBLE)) {
                long threshold = resultType.equals(REAL) || inputType.equals(INTEGER) ? 1L << 24 : 1L << 53;
                Type.Range bounds = inputType.getRange().orElseThrow();
                for (long boundary : List.of(-threshold, threshold, (long) bounds.getMin(), (long) bounds.getMax())) {
                    Object value = floatingValue(resultType, boundary);
                    for (Domain result : boundaryDomains(resultType, value)) {
                        Domain input = castPreimage(result, inputType);
                        for (long offset = -4; offset <= 4; offset++) {
                            BigInteger candidate = BigInteger.valueOf(boundary).add(BigInteger.valueOf(offset));
                            if (candidate.compareTo(BigInteger.valueOf((long) bounds.getMin())) < 0 || candidate.compareTo(BigInteger.valueOf((long) bounds.getMax())) > 0) {
                                continue;
                            }
                            assertThat(input.includesNullableValue(candidate.longValueExact()))
                                    .describedAs("%s through %s -> %s for %s", result, inputType, resultType, candidate)
                                    .isEqualTo(result.includesNullableValue(floatingValue(resultType, candidate.longValueExact())));
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testDecimalBoundaries()
    {
        // Exercise both native decimal representations, widening scale, reduced integer
        // precision, and the inverse direction of the retired decimal-to-integer operator.
        for (List<Type> types : List.<List<Type>>of(
                List.of(createDecimalType(6, 1), createDecimalType(9, 3)),
                List.of(createDecimalType(6, 1), createDecimalType(22, 3)),
                List.of(createDecimalType(19, 2), createDecimalType(22, 4)),
                List.of(createDecimalType(19, 2), createDecimalType(18, 2)),
                List.of(INTEGER, createDecimalType(12, 2)),
                List.of(BIGINT, createDecimalType(38, 3)))) {
            Type source = types.getFirst();
            DecimalType target = (DecimalType) types.getLast();
            var cast = PLANNER_CONTEXT.getMetadata().getCoercion(getCharVarcharCoercion(TEST_SESSION), source, target);
            var invoker = new InterpretedFunctionInvoker(PLANNER_CONTEXT.getFunctionManager());
            List<Object> inputs = new ArrayList<>();
            for (long value : List.of(-10001L, -10000L, -9999L, -1L, 0L, 1L, 9999L, 10000L, 10001L)) {
                inputs.add(source instanceof DecimalType decimal && !decimal.isShort() ? Int128.valueOf(value) : value);
            }
            for (Object input : inputs) {
                Object output = invoker.invoke(cast, TEST_SESSION.toConnectorSession(), input);
                BigInteger unscaled = target.isShort() ? BigInteger.valueOf((long) output) : ((Int128) output).toBigInteger();
                for (long offset : List.of(-1L, 0L, 1L)) {
                    BigInteger boundary = unscaled.add(BigInteger.valueOf(offset));
                    Object value = target.isShort() ? boundary.longValueExact() : Int128.valueOf(boundary);
                    for (Domain result : boundaryDomains(target, value)) {
                        Domain projected = castPreimage(result, source);
                        assertThat(projected.isNullAllowed()).isEqualTo(result.isNullAllowed());
                        for (Object candidate : inputs) {
                            assertThat(projected.includesNullableValue(candidate))
                                    .describedAs("%s through %s -> %s for %s", result, source, target, candidate)
                                    .isEqualTo(result.includesNullableValue(invoker.invoke(cast, TEST_SESSION.toConnectorSession(), candidate)));
                        }
                    }
                }
            }
        }
    }

    private static List<Domain> boundaryDomains(Type type, Object value)
    {
        return List.of(
                Domain.singleValue(type, value),
                Domain.create(ValueSet.ofRanges(lessThan(type, value)), true),
                Domain.create(ValueSet.ofRanges(lessThanOrEqual(type, value)), false),
                Domain.create(ValueSet.ofRanges(greaterThan(type, value)), false),
                Domain.create(ValueSet.ofRanges(greaterThanOrEqual(type, value)), true));
    }

    @Test
    public void testDoubleToRealRoundingFibers()
    {
        double floatOverflowThreshold = (double) Float.MAX_VALUE + (double) Math.ulp(Float.MAX_VALUE) / 2.0;
        List<Float> boundaries = List.of(
                Float.NEGATIVE_INFINITY,
                -Float.MAX_VALUE,
                Math.nextUp(-Float.MAX_VALUE),
                -1.0f,
                Math.nextDown(-1.0f),
                -Float.MIN_VALUE,
                -0.0f,
                0.0f,
                Float.MIN_VALUE,
                Math.nextUp(Float.MIN_VALUE),
                1.0f,
                Math.nextUp(1.0f),
                Math.nextDown(Float.MAX_VALUE),
                Float.MAX_VALUE,
                Float.POSITIVE_INFINITY);

        List<Double> inputs = new ArrayList<>(List.of(
                Double.NEGATIVE_INFINITY,
                -Double.MAX_VALUE,
                Math.nextDown(-floatOverflowThreshold),
                -floatOverflowThreshold,
                Math.nextUp(-floatOverflowThreshold),
                -Double.MIN_VALUE,
                -0.0,
                0.0,
                Double.MIN_VALUE,
                Math.nextDown(floatOverflowThreshold),
                floatOverflowThreshold,
                Math.nextUp(floatOverflowThreshold),
                Double.MAX_VALUE,
                Double.POSITIVE_INFINITY,
                Double.NaN));
        for (float boundary : boundaries) {
            if (!Float.isFinite(boundary)) {
                continue;
            }
            inputs.add((double) boundary);
            float prev = Math.nextDown(boundary);
            if (Float.isFinite(prev)) {
                double mid = ((double) prev + (double) boundary) / 2.0;
                inputs.add(Math.nextDown(mid));
                inputs.add(mid);
                inputs.add(Math.nextUp(mid));
            }
            float next = Math.nextUp(boundary);
            if (Float.isFinite(next)) {
                double mid = ((double) boundary + (double) next) / 2.0;
                inputs.add(Math.nextDown(mid));
                inputs.add(mid);
                inputs.add(Math.nextUp(mid));
            }
        }

        List<Domain> domains = new ArrayList<>();
        domains.add(Domain.all(REAL));
        domains.add(Domain.none(REAL));
        domains.add(Domain.onlyNull(REAL));
        domains.add(Domain.singleValue(REAL, toReal(Float.NaN)));
        domains.add(Domain.singleValue(REAL, toReal(Float.NaN), true));
        for (float boundary : boundaries) {
            domains.addAll(boundaryDomains(REAL, toReal(boundary)));
        }

        for (Domain domain : domains) {
            for (Domain result : List.of(domain, domain.complement())) {
                Domain projected = castPreimage(result, DOUBLE);
                assertThat(projected.isNullAllowed()).isEqualTo(result.isNullAllowed());
                for (double candidate : inputs) {
                    assertThat(projected.includesNullableValue(candidate))
                            .describedAs("%s through DOUBLE -> REAL for %s", result, candidate)
                            .isEqualTo(result.includesNullableValue(toReal((float) candidate)));
                }
            }
        }
    }

    @Test
    public void testDecimalToFloatingPointRoundingFibers()
    {
        var invoker = new InterpretedFunctionInvoker(PLANNER_CONTEXT.getFunctionManager());

        // Single-value and empty fibers on precision > 15 (DOUBLE) and precision > 7 (REAL)
        assertThat(castPreimage(Domain.singleValue(DOUBLE, 19.99), createDecimalType(18, 2)))
                .isEqualTo(Domain.singleValue(createDecimalType(18, 2), 1999L));
        assertThat(castPreimage(Domain.singleValue(DOUBLE, 1.001), createDecimalType(18, 2)))
                .isEqualTo(Domain.none(createDecimalType(18, 2)));
        assertThat(castPreimage(Domain.singleValue(REAL, toReal(19.5f)), createDecimalType(10, 2)))
                .isEqualTo(Domain.singleValue(createDecimalType(10, 2), 1950L));
        assertThat(castPreimage(Domain.singleValue(REAL, toReal(1.001f)), createDecimalType(10, 2)))
                .isEqualTo(Domain.none(createDecimalType(10, 2)));
        // Exact multi-value rounding fiber at 2^53 (even significand) and 2^53 + 2 (odd significand)
        assertThat(castPreimage(Domain.singleValue(DOUBLE, (double) (1L << 53)), createDecimalType(20, 0)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(range(createDecimalType(20, 0), Int128.valueOf(1L << 53), true, Int128.valueOf((1L << 53) + 1), true)), false));
        assertThat(castPreimage(Domain.singleValue(DOUBLE, (double) ((1L << 53) + 2)), createDecimalType(20, 0)))
                .isEqualTo(Domain.singleValue(createDecimalType(20, 0), Int128.valueOf((1L << 53) + 2)));

        for (DecimalType source : List.of(
                createDecimalType(8, 0),
                createDecimalType(10, 2),
                createDecimalType(16, 0),
                createDecimalType(18, 2),
                createDecimalType(20, 0),
                createDecimalType(20, 4),
                createDecimalType(38, 10),
                createDecimalType(38, 0),
                createDecimalType(38, 38))) {
            Type.Range bounds = source.getRange().orElseThrow();
            BigInteger maxUnscaled = source.isShort() ? BigInteger.valueOf((long) bounds.getMax()) : ((Int128) bounds.getMax()).toBigInteger();
            BigInteger minUnscaled = maxUnscaled.negate();
            List<Object> candidates = new ArrayList<>();
            for (BigInteger base : List.of(
                    minUnscaled,
                    BigInteger.valueOf(-(1L << 53)),
                    BigInteger.valueOf(-(1L << 24)),
                    BigInteger.ZERO,
                    BigInteger.valueOf(1L << 24),
                    BigInteger.valueOf(1L << 53),
                    maxUnscaled)) {
                for (long offset = -3; offset <= 3; offset++) {
                    BigInteger candidate = base.add(BigInteger.valueOf(offset));
                    if (candidate.compareTo(minUnscaled) >= 0 && candidate.compareTo(maxUnscaled) <= 0) {
                        candidates.add(source.isShort() ? candidate.longValueExact() : Int128.valueOf(candidate));
                    }
                }
            }
            for (Type target : List.of(DOUBLE, REAL)) {
                ResolvedFunction cast = PLANNER_CONTEXT.getMetadata().getCoercion(getCharVarcharCoercion(TEST_SESSION), source, target);
                List<Object> targetBoundaries = new ArrayList<>();
                if (target.equals(DOUBLE)) {
                    targetBoundaries.addAll(List.of(
                            Double.NEGATIVE_INFINITY,
                            -Double.MAX_VALUE,
                            -Double.MIN_VALUE,
                            -0.0,
                            0.0,
                            Double.MIN_VALUE,
                            Double.MAX_VALUE,
                            Double.POSITIVE_INFINITY));
                }
                else {
                    targetBoundaries.addAll(List.of(
                            toReal(Float.NEGATIVE_INFINITY),
                            toReal(-Float.MAX_VALUE),
                            toReal(-Float.MIN_VALUE),
                            toReal(-0.0f),
                            toReal(0.0f),
                            toReal(Float.MIN_VALUE),
                            toReal(Float.MAX_VALUE),
                            toReal(Float.POSITIVE_INFINITY)));
                }
                for (Object candidate : candidates) {
                    Object castValue = invoker.invoke(cast, TEST_SESSION.toConnectorSession(), candidate);
                    targetBoundaries.add(castValue);
                    target.getPreviousValue(castValue).ifPresent(targetBoundaries::add);
                    target.getNextValue(castValue).ifPresent(targetBoundaries::add);
                }

                List<Domain> domains = new ArrayList<>();
                domains.add(Domain.singleValue(target, FloatingPointValueSet.nanValue(target)));
                for (Object boundary : targetBoundaries) {
                    domains.addAll(boundaryDomains(target, boundary));
                }
                for (Domain domain : domains) {
                    for (Domain result : List.of(domain, domain.complement())) {
                        Domain projected = castPreimage(result, source);
                        assertThat(projected.isNullAllowed()).isEqualTo(result.isNullAllowed());
                        for (Object candidate : candidates) {
                            Object castValue = invoker.invoke(cast, TEST_SESSION.toConnectorSession(), candidate);
                            assertThat(projected.includesNullableValue(candidate))
                                    .describedAs("%s through %s -> %s for %s", result, source, target, candidate)
                                    .isEqualTo(result.includesNullableValue(castValue));
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testFloatingPointInfinities()
    {
        for (double value : List.of(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY)) {
            assertThat(castPreimage(Domain.singleValue(DOUBLE, value), REAL))
                    .isEqualTo(Domain.singleValue(REAL, toReal((float) value)));
        }
    }

    @Test
    public void testRealPointAndRangeMembership()
    {
        List<Double> values = List.of(
                Double.NEGATIVE_INFINITY,
                -Double.MAX_VALUE,
                (double) -Float.MAX_VALUE,
                -1.1,
                -1.0,
                -Double.MIN_VALUE,
                -0.0,
                0.0,
                Double.MIN_VALUE,
                (double) Float.MIN_VALUE,
                1.0,
                1.1,
                (double) Float.MAX_VALUE,
                Double.MAX_VALUE,
                Double.POSITIVE_INFINITY);
        List<Float> inputs = List.of(
                Float.NEGATIVE_INFINITY,
                -Float.MAX_VALUE,
                -1.1f,
                -1.0f,
                -Float.MIN_VALUE,
                -0.0f,
                0.0f,
                Float.MIN_VALUE,
                1.0f,
                1.1f,
                Float.MAX_VALUE,
                Float.POSITIVE_INFINITY,
                Float.NaN);
        List<Domain> domains = new ArrayList<>();
        domains.add(Domain.all(DOUBLE));
        domains.add(Domain.none(DOUBLE));
        domains.add(Domain.onlyNull(DOUBLE));
        domains.add(multipleValues(DOUBLE, values, true));
        for (double value : values) {
            domains.addAll(boundaryDomains(DOUBLE, value));
        }
        for (Domain domain : domains) {
            for (Domain result : List.of(domain, domain.complement())) {
                Domain projected = castPreimage(result, REAL);
                assertThat(projected.isNullAllowed()).isEqualTo(result.isNullAllowed());
                for (float input : inputs) {
                    assertThat(projected.includesNullableValue(toReal(input)))
                            .describedAs("%s through REAL -> DOUBLE for %s", result, input)
                            .isEqualTo(result.includesNullableValue((double) input));
                }
            }
        }
    }

    @Test
    public void testLargeRealPointDomain()
    {
        List<Object> resultValues = new ArrayList<>();
        List<Object> inputValues = new ArrayList<>();
        for (int value = 0; value < 10_000; value++) {
            resultValues.add((double) value);
            resultValues.add(value + 0.1);
            inputValues.add(toReal(value));
        }
        for (boolean nullAllowed : List.of(false, true)) {
            assertThat(castPreimage(multipleValues(DOUBLE, resultValues, nullAllowed), REAL))
                    .isEqualTo(multipleValues(REAL, inputValues, nullAllowed));
        }
    }

    private static Object floatingValue(Type type, long value)
    {
        if (type.equals(REAL)) {
            return toReal((float) value);
        }
        return (double) value;
    }

    @Test
    public void testNaNDomains()
    {
        for (boolean nullAllowed : List.of(false, true)) {
            Domain nan = Domain.singleValue(DOUBLE, Double.NaN, nullAllowed);
            Domain realNaN = Domain.singleValue(REAL, toReal(Float.NaN), nullAllowed);
            assertThat(castPreimage(nan, REAL)).isEqualTo(realNaN);
            assertThat(castPreimage(nan.complement(), REAL)).isEqualTo(realNaN.complement());
            Domain mixed = nan.union(Domain.create(ValueSet.ofRanges(range(DOUBLE, 1.0, true, 3.0, true)), nullAllowed));
            Domain expected = realNaN.union(Domain.create(ValueSet.ofRanges(range(REAL, toReal(1), true, toReal(3), true)), nullAllowed));
            assertThat(castPreimage(mixed, REAL)).isEqualTo(expected);
            assertThat(castPreimage(mixed.complement(), REAL)).isEqualTo(expected.complement());
            for (Type integral : List.of(INTEGER, BIGINT)) {
                assertThat(castPreimage(nan, integral)).isEqualTo(nullAllowed ? Domain.onlyNull(integral) : Domain.none(integral));
                assertThat(castPreimage(mixed, integral)).isEqualTo(Domain.create(ValueSet.ofRanges(range(integral, 1L, true, 3L, true)), nullAllowed));
            }
        }
    }

    @Test
    public void testLargeNumericDomain()
    {
        List<Object> resultValues = new ArrayList<>();
        List<Object> inputValues = new ArrayList<>();
        for (int i = 0; i < 20_000; i++) {
            long value = 2L * i;
            resultValues.add((double) value);
            inputValues.add(value);
        }
        resultValues.add(Double.MAX_VALUE);
        assertThat(castPreimage(multipleValues(DOUBLE, resultValues, true), INTEGER))
                .isEqualTo(multipleValues(INTEGER, inputValues, true));
    }

    @Test
    public void testLargeCharacterDomains()
    {
        List<Object> values = new ArrayList<>();
        for (int i = 0; i < 20_000; i++) {
            values.add(utf8Slice(Integer.toString(10_000 + i)));
        }
        Type source = createCharType(5);
        Domain result = multipleValues(createVarcharType(5), values, true);
        Domain expected = multipleValues(source, values, true);
        Type varcharSource = createVarcharType(5);
        // A longer varchar maps to a value when it starts with it
        Type longVarcharSource = createVarcharType(10);
        List<Range> prefixRanges = values.stream()
                .map(Slice.class::cast)
                .map(value -> {
                    Slice next = value.copy();
                    next.setByte(next.length() - 1, next.getByte(next.length() - 1) + 1);
                    return range(longVarcharSource, value, true, next, false);
                })
                .collect(toImmutableList());
        Domain longVarcharExpected = Domain.create(ValueSet.ofRanges(prefixRanges), true);
        Session legacySession = Session.builder(TEST_SESSION)
                .setSystemProperty(LEGACY_VARCHAR_TO_CHAR_COERCION, "true")
                .build();
        for (Session session : List.of(TEST_SESSION, legacySession)) {
            assertThat(castPreimage(session, result, source)).isEqualTo(expected);
            assertThat(castPreimage(session, result.complement(), source)).isEqualTo(expected.complement());
            assertThat(castPreimage(session, expected, varcharSource)).isEqualTo(result);
            assertThat(castPreimage(session, expected.complement(), varcharSource)).isEqualTo(result.complement());
            assertThat(castPreimage(session, expected, longVarcharSource)).isEqualTo(longVarcharExpected);
        }
    }

    @Test
    public void testUnsupportedCast()
    {
        assertThat(castPreimage(Domain.singleValue(INTEGER, 10L), BIGINT)).isEqualTo(Domain.all(BIGINT));
    }

    @Test
    public void testCharToVarchar()
    {
        Domain values = multipleValues(createVarcharType(10), ImmutableList.of(utf8Slice("I"), utf8Slice("P")));
        assertThat(castPreimage(values, createCharType(10))).isEqualTo(multipleValues(createCharType(10), ImmutableList.of(utf8Slice("I"), utf8Slice("P"))));
        // Ordering through the cast is not order-preserving, so the preimage is a superset bounded by the char floor
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(lessThan(createVarcharType(10), utf8Slice("P"))), false), createCharType(10)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(lessThan(createCharType(10), utf8Slice("P"))), false));
        // A value extending the bound with a character below the space sorts below it as a char
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(greaterThan(createVarcharType(10), utf8Slice("abc"))), false), createCharType(5)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(greaterThan(createCharType(5), utf8Slice("abb"))), false));
        // A two-sided range intersects the bounds of each side
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(range(createVarcharType(10), utf8Slice("abc"), true, utf8Slice("abd"), true)), true), createCharType(5)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(range(createCharType(5), utf8Slice("abb"), false, utf8Slice("abd"), true)), true));
        // A bound stops before a character below the space, without trailing spaces
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(range(createVarcharType(10), utf8Slice("a\u0001b"), true, utf8Slice("c"), true)), false), createCharType(5)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(range(createCharType(5), utf8Slice("`"), false, utf8Slice("c"), true)), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(lessThan(createVarcharType(10), utf8Slice("b \u0001"))), false), createCharType(5)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(lessThanOrEqual(createCharType(5), utf8Slice("b"))), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(lessThan(createVarcharType(10), utf8Slice("\u0001"))), false), createCharType(5)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(lessThanOrEqual(createCharType(5), utf8Slice(""))), false));
        // A side without a usable bound leaves that side unbounded
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(range(createVarcharType(10), utf8Slice("!"), false, utf8Slice("b\u0001"), false)), false), createCharType(5)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(lessThanOrEqual(createCharType(5), utf8Slice("b"))), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(greaterThan(createVarcharType(10), utf8Slice("\u0001a"))), false), createCharType(5)))
                .isEqualTo(Domain.all(createCharType(5)));
        // A lower bound ending in a character other than a single ASCII byte above '!' drops that character
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(range(createVarcharType(10), utf8Slice("ab!"), false, utf8Slice("b\u0001"), false)), false), createCharType(5)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(range(createCharType(5), utf8Slice("ab"), false, utf8Slice("b"), true)), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(greaterThanOrEqual(createVarcharType(10), utf8Slice("a é"))), false), createCharType(5)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(greaterThan(createCharType(5), utf8Slice("a"))), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(greaterThan(createVarcharType(10), utf8Slice("é"))), false), createCharType(5)))
                .isEqualTo(Domain.all(createCharType(5)));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(greaterThan(createVarcharType(10), Slices.wrappedBuffer((byte) 'a', (byte) ' ', (byte) 0x80))), false), createCharType(5)))
                .isEqualTo(Domain.all(createCharType(5)));
        // A full-length lower bound is included when its varchar form satisfies the comparison
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(greaterThanOrEqual(createVarcharType(10), utf8Slice("abc"))), false), createCharType(3)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(greaterThanOrEqual(createCharType(3), utf8Slice("abc"))), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(greaterThanOrEqual(createVarcharType(10), utf8Slice("abcd"))), false), createCharType(3)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(greaterThan(createCharType(3), utf8Slice("abc"))), false));
        // Single values within ranges map exactly, and a value with a trailing space has no input
        assertThat(castPreimage(
                Domain.create(ValueSet.ofRanges(
                        Range.equal(createVarcharType(10), utf8Slice("P")),
                        Range.equal(createVarcharType(10), utf8Slice("Q ")),
                        greaterThan(createVarcharType(10), utf8Slice("x"))), false),
                createCharType(5)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(
                        Range.equal(createCharType(5), utf8Slice("P")),
                        greaterThan(createCharType(5), utf8Slice("w"))), false));
        // Invalid UTF-8 is compared by its bytes
        Slice continuationAfterAscii = Slices.wrappedBuffer((byte) 'a', (byte) 0x80);
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(lessThan(createVarcharType(10), continuationAfterAscii)), false), createCharType(5)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(lessThan(createCharType(5), continuationAfterAscii)), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(range(createVarcharType(10), continuationAfterAscii, true, utf8Slice("b"), false)), false), createCharType(5)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(lessThan(createCharType(5), utf8Slice("b"))), false));
        // An upper bound cut before a byte above ASCII ends below its last byte under 0x7F incremented, or is unbounded without one
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(range(createVarcharType(10), utf8Slice("a"), true, Slices.wrappedBuffer((byte) 0xC3, (byte) 0xC3, (byte) 0xA9), true)), false), createCharType(1)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(greaterThanOrEqual(createCharType(1), utf8Slice("a"))), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(range(createVarcharType(10), utf8Slice("a"), true, utf8Slice("aaé"), true)), false), createCharType(2)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(range(createCharType(2), utf8Slice("`"), false, utf8Slice("ab"), false)), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(lessThanOrEqual(createVarcharType(10), utf8Slice("aéé"))), false), createCharType(2)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(lessThan(createCharType(2), utf8Slice("b"))), false));
        assertThat(castPreimage(Domain.onlyNull(createVarcharType(10)), createCharType(5))).isEqualTo(Domain.onlyNull(createCharType(5)));
        assertThat(castPreimage(Domain.none(createVarcharType(10)), createCharType(5))).isEqualTo(Domain.none(createCharType(5)));
    }

    @Test
    public void testCharToVarcharContainsEveryCastInput()
    {
        CharType source = createCharType(3);
        VarcharType target = createVarcharType(5);
        List<Slice> inputs = strings(4).stream()
                .filter(input -> countCodePoints(input) <= source.getLength())
                .collect(toImmutableList());
        // The legacy preimage is exact, so it gives nothing for a constant the char length cuts before a byte above ASCII
        List<Domain> withoutLegacyPreimage = ImmutableList.of(
                rangesDomain(range(target, utf8Slice("a"), true, utf8Slice("aabé"), true)),
                rangesDomain(range(target, utf8Slice("aabé"), false, utf8Slice("b"), true)),
                rangesDomain(lessThanOrEqual(target, utf8Slice("aabé"))),
                rangesDomain(lessThan(target, utf8Slice("aééé"))),
                rangesDomain(lessThanOrEqual(target, utf8Slice("a\u007f\u007fé"))),
                rangesDomain(lessThanOrEqual(target, utf8Slice("a\0bé"))));
        List<Domain> results = ImmutableList.of(
                rangesDomain(lessThan(target, utf8Slice("b"))),
                rangesDomain(greaterThan(target, utf8Slice("a"))),
                rangesDomain(range(target, utf8Slice("a"), true, utf8Slice("b"), false)),
                rangesDomain(range(target, utf8Slice("a "), false, utf8Slice("b\0"), true)),
                rangesDomain(range(target, utf8Slice("a\0"), true, utf8Slice("a!"), true)),
                rangesDomain(range(target, utf8Slice("\0"), true, utf8Slice(" "), true)),
                rangesDomain(range(target, utf8Slice("aba"), true, utf8Slice("b!a"), true)),
                rangesDomain(range(target, utf8Slice("abab"), false, utf8Slice("baba"), false)),
                rangesDomain(range(target, utf8Slice("a  "), true, utf8Slice("b  "), true)),
                rangesDomain(range(target, utf8Slice("a!"), true, utf8Slice("b"), true)),
                rangesDomain(greaterThan(target, utf8Slice("a !"))),
                rangesDomain(greaterThanOrEqual(target, utf8Slice("aé"))),
                rangesDomain(greaterThan(target, utf8Slice(" é"))),
                rangesDomain(Range.equal(target, utf8Slice("a ")), Range.equal(target, utf8Slice("b")), greaterThanOrEqual(target, utf8Slice("c"))));
        Session legacySession = Session.builder(TEST_SESSION)
                .setSystemProperty(LEGACY_VARCHAR_TO_CHAR_COERCION, "true")
                .build();
        for (Session session : ImmutableList.of(TEST_SESSION, legacySession)) {
            for (Domain result : concat(results, withoutLegacyPreimage)) {
                Domain preimage = castPreimage(session, result, source);
                assertThat(preimage.getValues().isAll())
                        .describedAs("%s %s", getCharVarcharCoercion(session), result)
                        .isEqualTo(session == legacySession && withoutLegacyPreimage.contains(result));
                for (Slice input : inputs) {
                    Slice value = trimTrailingSpaces(input);
                    if (result.includesNullableValue(charToVarcharCast(session.toConnectorSession(), source.getLength(), target.getBoundedLength(), value))) {
                        assertThat(preimage.includesNullableValue(value))
                                .describedAs("%s: %s casts into %s", getCharVarcharCoercion(session), escaped(value), result)
                                .isTrue();
                    }
                }
            }
        }
    }

    @Test
    public void testLegacyCharToVarcharInvalidUtf8()
    {
        Session legacySession = Session.builder(TEST_SESSION)
                .setSystemProperty(LEGACY_VARCHAR_TO_CHAR_COERCION, "true")
                .build();
        CharType source = createCharType(2);
        VarcharType target = createVarcharType(10);
        BoundPreimage preimage = new FunctionPreimages(PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getFunctionManager(), PLANNER_CONTEXT.getTypeManager())
                .bindCast(legacySession, source, target, EXACT)
                .orElseThrow();
        List<Slice> inputs = ImmutableList.of(utf8Slice("a"), utf8Slice("aa"), utf8Slice("ab"), Slices.wrappedBuffer((byte) 'a', (byte) 'a', (byte) 0x80));
        // A constant cut before a byte above ASCII has no exact preimage
        for (Domain result : comparisons(target, utf8Slice("aaé"))) {
            assertThat(preimage.project(result)).describedAs("preimage of %s", result).isEmpty();
        }
        // A value longer than the char length never matches
        assertThat(preimage.project(multipleValues(target, ImmutableList.of(utf8Slice("aaé"), utf8Slice("ab")))))
                .contains(new PreimageResult(Domain.singleValue(source, utf8Slice("ab")), EXACT));
        // A constant cut before an ASCII byte keeps an exact preimage
        for (Domain result : comparisons(target, utf8Slice("aab"))) {
            PreimageResult projected = preimage.project(result).orElseThrow();
            assertThat(projected.exactness()).isEqualTo(EXACT);
            for (Slice input : inputs) {
                boolean castIncluded = result.includesNullableValue(charToVarcharCast(legacySession.toConnectorSession(), source.getLength(), target.getBoundedLength(), input));
                assertThat(projected.inputDomain().includesNullableValue(input))
                        .describedAs("%s in exact preimage of %s", escaped(input), result)
                        .isEqualTo(castIncluded);
            }
        }
    }

    private static List<Domain> comparisons(Type type, Slice constant)
    {
        return ImmutableList.of(
                rangesDomain(lessThanOrEqual(type, constant)),
                rangesDomain(lessThan(type, constant)),
                rangesDomain(greaterThanOrEqual(type, constant)),
                rangesDomain(greaterThan(type, constant)));
    }

    @Test
    public void testVarcharToChar()
    {
        // A value shorter than the char length is followed by spaces up to the char length, then anything
        assertThat(castPreimage(Domain.singleValue(createCharType(3), utf8Slice("ab")), createVarcharType(10)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(range(createVarcharType(10), utf8Slice("ab"), true, utf8Slice("ab!"), false)), false));
        // A value longer than the source cannot be produced
        assertThat(castPreimage(Domain.singleValue(createCharType(5), utf8Slice("abcde")), createVarcharType(3)))
                .isEqualTo(Domain.none(createVarcharType(3)));
        assertThat(castPreimage(multipleValues(createCharType(5), ImmutableList.of(utf8Slice("abcd"), utf8Slice("abcde"))), createVarcharType(3)))
                .isEqualTo(Domain.none(createVarcharType(3)));
        // A value as long as the source is only produced by itself
        assertThat(castPreimage(multipleValues(createCharType(5), ImmutableList.of(utf8Slice("ab"), utf8Slice("abc"), utf8Slice("x"), utf8Slice("abcde"))), createVarcharType(3)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(
                        range(createVarcharType(3), utf8Slice("ab"), true, utf8Slice("ab "), true),
                        Range.equal(createVarcharType(3), utf8Slice("abc")),
                        range(createVarcharType(3), utf8Slice("x"), true, utf8Slice("x  "), true)), false));
        // Non-ASCII and empty values
        assertThat(castPreimage(multipleValues(createCharType(5), ImmutableList.of(utf8Slice("ab"), utf8Slice("é"))), createVarcharType(3)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(
                        range(createVarcharType(3), utf8Slice("ab"), true, utf8Slice("ab "), true),
                        range(createVarcharType(3), utf8Slice("é"), true, utf8Slice("é  "), true)), false));
        assertThat(castPreimage(multipleValues(createCharType(3), ImmutableList.of(utf8Slice(""), utf8Slice("ab"))), createVarcharType(10)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(
                        range(createVarcharType(10), utf8Slice(""), true, utf8Slice("  !"), false),
                        range(createVarcharType(10), utf8Slice("ab"), true, utf8Slice("ab!"), false)), false));
        // Null is kept
        assertThat(castPreimage(multipleValues(createCharType(3), ImmutableList.of(utf8Slice("ab"), utf8Slice("x")), true), createVarcharType(10)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(
                        range(createVarcharType(10), utf8Slice("ab"), true, utf8Slice("ab!"), false),
                        range(createVarcharType(10), utf8Slice("x"), true, utf8Slice("x !"), false)), true));
        assertThat(castPreimage(Domain.onlyNull(createCharType(3)), createVarcharType(10)))
                .isEqualTo(Domain.onlyNull(createVarcharType(10)));
        assertThat(castPreimage(Domain.none(createCharType(3)), createVarcharType(10)))
                .isEqualTo(Domain.none(createVarcharType(10)));
        // A value as long as the char is a prefix of every string truncated to it
        assertThat(castPreimage(multipleValues(createCharType(5), ImmutableList.of(utf8Slice("ab"), utf8Slice("abcde"))), VARCHAR))
                .isEqualTo(Domain.create(ValueSet.ofRanges(
                        range(VARCHAR, utf8Slice("ab"), true, utf8Slice("ab  !"), false),
                        range(VARCHAR, utf8Slice("abcde"), true, utf8Slice("abcdf"), false)), false));
        // The source length counts code points
        assertThat(castPreimage(multipleValues(createCharType(5), ImmutableList.of(utf8Slice("aé"), utf8Slice("aéé"), utf8Slice("x"))), createVarcharType(2)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(
                        Range.equal(createVarcharType(2), utf8Slice("aé")),
                        range(createVarcharType(2), utf8Slice("x"), true, utf8Slice("x "), true)), false));
        // The prefix bound increments the last character below DEL
        assertThat(castPreimage(multipleValues(createCharType(2), ImmutableList.of(utf8Slice("c\u007f"), utf8Slice("~\u007f"))), VARCHAR))
                .isEqualTo(Domain.create(ValueSet.ofRanges(
                        range(VARCHAR, utf8Slice("c\u007f"), true, utf8Slice("d"), false),
                        range(VARCHAR, utf8Slice("~\u007f"), true, utf8Slice("\u007f"), false)), false));
        assertThat(castPreimage(Domain.singleValue(createCharType(1), utf8Slice("é")), VARCHAR))
                .isEqualTo(Domain.create(ValueSet.ofRanges(greaterThanOrEqual(VARCHAR, utf8Slice("é"))), false));
        // Invalid UTF-8 is bounded by its bytes
        Slice continuationAfterAscii = Slices.wrappedBuffer((byte) 'a', (byte) 0x80);
        Slice continuationFirst = Slices.wrappedBuffer((byte) 0x80, (byte) 'a');
        assertThat(castPreimage(multipleValues(createCharType(1), ImmutableList.of(continuationAfterAscii, continuationFirst)), VARCHAR))
                .isEqualTo(Domain.create(ValueSet.ofRanges(
                        range(VARCHAR, continuationAfterAscii, true, utf8Slice("b"), false),
                        range(VARCHAR, continuationFirst, true, Slices.wrappedBuffer((byte) 0x80, (byte) 'b'), false)), false));
    }

    @Test
    public void testVarcharToCharRanges()
    {
        Type varchar = createVarcharType(10);
        CharType charType = createCharType(3);
        // A two-sided range keeps both bounds, and the upper bound allows trailing spaces
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(range(charType, utf8Slice("ab"), true, utf8Slice("b"), true)), true), varchar))
                .isEqualTo(Domain.create(ValueSet.ofRanges(range(varchar, utf8Slice("ab"), true, utf8Slice("b !"), false)), true));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(greaterThan(charType, utf8Slice("ab"))), false), varchar))
                .isEqualTo(Domain.create(ValueSet.ofRanges(greaterThan(varchar, utf8Slice("ab"))), false));
        // A value as long as the char bounds every string truncated to it
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(lessThan(charType, utf8Slice("abc"))), false), varchar))
                .isEqualTo(Domain.create(ValueSet.ofRanges(lessThan(varchar, utf8Slice("abd"))), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(lessThan(charType, utf8Slice("abc"))), false), createVarcharType(3)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(lessThan(createVarcharType(3), utf8Slice("abc"))), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(lessThanOrEqual(createCharType(1), utf8Slice("é"))), false), VARCHAR))
                .isEqualTo(Domain.all(VARCHAR));
        // An upper bound longer than the source is cut to the source length
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(lessThanOrEqual(createCharType(5), utf8Slice("abcde"))), false), createVarcharType(3)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(lessThanOrEqual(createVarcharType(3), utf8Slice("abc"))), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(lessThanOrEqual(charType, utf8Slice("abé"))), false), createVarcharType(2)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(lessThan(createVarcharType(2), utf8Slice("ac"))), false));
        // A lower bound stops before a character below the space, without trailing spaces
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(greaterThan(charType, utf8Slice("a \u0001"))), false), varchar))
                .isEqualTo(Domain.create(ValueSet.ofRanges(greaterThanOrEqual(varchar, utf8Slice("a"))), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(greaterThan(charType, utf8Slice(" \u0001"))), false), varchar))
                .isEqualTo(Domain.all(varchar));
        // A lower bound longer than the source is truncated and excludes its truncation
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(greaterThan(createCharType(5), utf8Slice("abcde"))), false), createVarcharType(3)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(greaterThan(createVarcharType(3), utf8Slice("abc"))), false));
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(greaterThanOrEqual(createCharType(5), utf8Slice("abcd\u0001"))), false), createVarcharType(3)))
                .isEqualTo(Domain.create(ValueSet.ofRanges(greaterThan(createVarcharType(3), utf8Slice("abc"))), false));
        // Points and ranges combine
        assertThat(castPreimage(Domain.create(ValueSet.ofRanges(Range.equal(charType, utf8Slice("ab")), greaterThan(charType, utf8Slice("x"))), false), varchar))
                .isEqualTo(Domain.create(ValueSet.ofRanges(
                        range(varchar, utf8Slice("ab"), true, utf8Slice("ab!"), false),
                        greaterThan(varchar, utf8Slice("x"))), false));
        // A complement leaves every string
        assertThat(castPreimage(Domain.create(ValueSet.of(charType, utf8Slice("ab")).complement(), false), varchar))
                .isEqualTo(Domain.all(varchar));
    }

    @Test
    public void testVarcharToCharContainsEveryCastInput()
    {
        List<Slice> inputs = strings(5);
        List<Function<CharType, Domain>> resultDomains = ImmutableList.of(
                charType -> multipleValues(charType, ImmutableList.of(utf8Slice("a"))),
                charType -> multipleValues(charType, ImmutableList.of(utf8Slice("a"), utf8Slice("b\0"))),
                charType -> multipleValues(charType, ImmutableList.of(utf8Slice("a b"), utf8Slice("\0"), utf8Slice("~\u007f"))),
                charType -> multipleValues(charType, ImmutableList.of(utf8Slice("aé"), utf8Slice("b\u007f"), utf8Slice("ab"), utf8Slice(""))),
                charType -> multipleValues(charType, ImmutableList.of(truncateToLengthAndTrimSpaces(utf8Slice("ab!ba"), charType), truncateToLengthAndTrimSpaces(utf8Slice("b\u007fa\u007f\u007f"), charType))),
                charType -> rangesDomain(range(charType, utf8Slice("a"), false, utf8Slice("b\0"), true)),
                charType -> rangesDomain(range(charType, utf8Slice("a\0"), true, utf8Slice("a!"), true)),
                charType -> rangesDomain(range(charType, utf8Slice("\0"), true, utf8Slice("a b"), true)),
                charType -> rangesDomain(range(charType, utf8Slice("ab"), false, utf8Slice("b"), false)),
                charType -> rangesDomain(range(charType, utf8Slice("aba"), true, utf8Slice("b!a"), true)),
                charType -> rangesDomain(range(charType, utf8Slice("a !"), false, utf8Slice("b\u007f\u007f"), true)),
                charType -> rangesDomain(greaterThanOrEqual(charType, utf8Slice("abé"))),
                charType -> rangesDomain(lessThan(charType, utf8Slice("éé"))),
                charType -> rangesDomain(lessThanOrEqual(charType, utf8Slice("a\u0001"))),
                charType -> rangesDomain(lessThanOrEqual(charType, utf8Slice("abé"))),
                charType -> rangesDomain(Range.equal(charType, utf8Slice("ab")), Range.equal(charType, utf8Slice("b")), greaterThanOrEqual(charType, utf8Slice("b!"))));
        List<VarcharType> sources = ImmutableList.of(createVarcharType(5), createVarcharType(3), createVarcharType(2), VARCHAR);
        for (int charLength : ImmutableList.of(3, 5)) {
            CharType charType = createCharType(charLength);
            List<Slice> casts = inputs.stream()
                    .map(input -> varcharToCharCast(charLength, input))
                    .collect(toImmutableList());
            for (VarcharType source : sources) {
                for (Function<CharType, Domain> resultDomain : resultDomains) {
                    Domain result = resultDomain.apply(charType);
                    Domain preimage = castPreimage(result, source);
                    assertThat(preimage.getValues().isAll()).describedAs("%s %s", source, result).isFalse();
                    // Printing the domain, as EXPLAIN does, requires every bound to fit the source type
                    assertThatCode(preimage::toString).describedAs("%s %s", source, result).doesNotThrowAnyException();
                    for (int index = 0; index < inputs.size(); index++) {
                        Slice input = inputs.get(index);
                        if (!source.isUnbounded() && countCodePoints(input) > source.getBoundedLength()) {
                            continue;
                        }
                        if (result.includesNullableValue(casts.get(index))) {
                            assertThat(preimage.includesNullableValue(input))
                                    .describedAs("%s casts into %s from %s", escaped(input), result, source)
                                    .isTrue();
                        }
                    }
                }
            }
        }
    }

    /// Every string of up to the given number of symbols from a small alphabet, which includes a stray continuation byte
    private static List<Slice> strings(int maxSymbols)
    {
        List<Slice> symbols = ImmutableList.of(
                utf8Slice("a"),
                utf8Slice("b"),
                utf8Slice(" "),
                utf8Slice("!"),
                utf8Slice("\0"),
                utf8Slice("\u007f"),
                utf8Slice("é"),
                Slices.wrappedBuffer((byte) 0x80));
        List<Slice> inputs = new ArrayList<>();
        List<Slice> previous = ImmutableList.of(utf8Slice(""));
        inputs.addAll(previous);
        for (int count = 1; count <= maxSymbols; count++) {
            List<Slice> longer = new ArrayList<>();
            for (Slice input : previous) {
                for (Slice symbol : symbols) {
                    longer.add(Slices.wrappedBuffer(Bytes.concat(input.getBytes(), symbol.getBytes())));
                }
            }
            inputs.addAll(longer);
            previous = longer;
        }
        return inputs;
    }

    private static Domain rangesDomain(Range first, Range... rest)
    {
        return Domain.create(ValueSet.ofRanges(first, rest), false);
    }

    /// Prints bytes outside printable ASCII as hex escapes
    private static String escaped(Slice value)
    {
        StringBuilder builder = new StringBuilder();
        for (int position = 0; position < value.length(); position++) {
            int current = value.getUnsignedByte(position);
            if (current >= ' ' && current < 0x7F) {
                builder.append((char) current);
            }
            else {
                builder.append("\\x%02X".formatted(current));
            }
        }
        return builder.toString();
    }

    @Test
    public void testCastPreimagesKeepFailingInputs()
    {
        // DATE to TIMESTAMP fails beyond the microseconds of a timestamp, so a filter keeps those dates
        long day = LocalDate.of(2020, 1, 1).toEpochDay();
        long lastDefinedDay = Long.MAX_VALUE / MICROSECONDS_PER_DAY;
        Domain dates = castPreimage(Domain.singleValue(createTimestampType(6), day * MICROSECONDS_PER_DAY), DATE);
        assertThat(dates.includesNullableValue(day)).isTrue();
        assertThat(dates.includesNullableValue(day + 1)).isFalse();
        assertThat(dates.includesNullableValue(lastDefinedDay)).isFalse();
        assertThat(dates.includesNullableValue(lastDefinedDay + 1)).isTrue();
        assertThat(dates.includesNullableValue(-lastDefinedDay - 1)).isTrue();

        // TIMESTAMP(3) to TIMESTAMP(3) WITH TIME ZONE fails beyond the packed milliseconds
        Session utc = Session.builder(TEST_SESSION).setTimeZoneKey(UTC_KEY).build();
        TimestampType timestamp = createTimestampType(3);
        long micros = day * MICROSECONDS_PER_DAY;
        Domain timestamps = castPreimage(utc, Domain.singleValue(createTimestampWithTimeZoneType(3), packDateTimeWithZone(micros / 1000, UTC_KEY)), timestamp);
        assertThat(timestamps.includesNullableValue(micros)).isTrue();
        assertThat(timestamps.includesNullableValue(micros + 1000)).isFalse();
        assertThat(timestamps.includesNullableValue((long) timestamp.getRange().orElseThrow().getMax())).isTrue();
        assertThat(timestamps.includesNullableValue((long) timestamp.getRange().orElseThrow().getMin())).isTrue();

        // TIMESTAMP(6) to TIMESTAMP(6) WITH TIME ZONE fails beyond the same milliseconds, so the preimage keeps the
        // extreme inputs on which it fails
        Domain longTimestamps = castPreimage(utc, Domain.singleValue(createTimestampWithTimeZoneType(6), LongTimestampWithTimeZone.fromEpochMillisAndFraction(micros / 1000, 0, UTC_KEY)), createTimestampType(6));
        assertThat(longTimestamps.includesNullableValue(micros)).isTrue();
        assertThat(longTimestamps.includesNullableValue(micros + 1)).isFalse();
        assertThat(longTimestamps.includesNullableValue((long) createTimestampType(6).getRange().orElseThrow().getMax())).isTrue();
        assertThat(longTimestamps.includesNullableValue((long) createTimestampType(6).getRange().orElseThrow().getMin())).isTrue();
    }

    @Test
    public void testVarcharToDateAllowingUnsafePushdown()
    {
        // Allowing unsafe pushdown accepts pruning strings on which the cast fails
        Type varchar = createVarcharType(20);
        long date = LocalDate.of(2005, 9, 10).toEpochDay();
        // The common spellings of one date, plus strings starting with whitespace, a sign, or a leading zero
        assertThat(castPreimage(UNSAFE_PUSHDOWN, Domain.singleValue(DATE, date), varchar)).isEqualTo(Domain.create(ValueSet.ofRanges(
                lessThan(varchar, utf8Slice("1")),
                range(varchar, utf8Slice("2005-09-10"), true, utf8Slice("2005-09-11"), false),
                range(varchar, utf8Slice("2005-9-10"), true, utf8Slice("2005-9-11"), false),
                greaterThanOrEqual(varchar, utf8Slice(":"))), false));

        // A bounded range includes the strings of every year it touches
        Domain decade = castPreimage(UNSAFE_PUSHDOWN, Domain.create(ValueSet.ofRanges(range(DATE, LocalDate.of(2000, 1, 1).toEpochDay(), true, LocalDate.of(2010, 12, 31).toEpochDay(), true)), false), varchar);
        assertThat(decade).isEqualTo(Domain.create(ValueSet.ofRanges(
                lessThan(varchar, utf8Slice("1")),
                range(varchar, utf8Slice("2000-"), true, utf8Slice("2010."), false),
                greaterThanOrEqual(varchar, utf8Slice(":"))), false));
        // Years of different lengths sort apart, so a range across lengths includes each of them
        Domain acrossLengths = castPreimage(UNSAFE_PUSHDOWN, Domain.create(ValueSet.ofRanges(range(DATE, LocalDate.of(950, 1, 1).toEpochDay(), true, LocalDate.of(1005, 1, 1).toEpochDay(), true)), false), varchar);
        assertThat(acrossLengths.includesNullableValue(utf8Slice("999-12-31"))).isTrue();
        assertThat(acrossLengths.includesNullableValue(utf8Slice("1004-06-07"))).isTrue();
        assertThat(acrossLengths.includesNullableValue(utf8Slice("1999-01-01"))).isFalse();

        // String order does not follow year order across lengths: '305-01-01' sorts between '2299' and '2301'.
        // A range unbounded on either side would include nearly every string, so the provider declines it.
        assertThat(castPreimage(UNSAFE_PUSHDOWN, Domain.create(ValueSet.ofRanges(lessThan(DATE, LocalDate.of(2300, 1, 1).toEpochDay())), false), varchar))
                .isEqualTo(Domain.all(varchar));
        assertThat(castPreimage(UNSAFE_PUSHDOWN, Domain.create(ValueSet.ofRanges(greaterThan(DATE, LocalDate.of(2300, 1, 1).toEpochDay())), false), varchar))
                .isEqualTo(Domain.all(varchar));

        // Excluding a date removes only its spellings that cannot cast to another date
        Domain excluded = castPreimage(UNSAFE_PUSHDOWN, Domain.create(ValueSet.of(DATE, date).complement(), false), varchar);
        assertThat(excluded.includesNullableValue(utf8Slice("2005-09-10"))).isFalse();
        assertThat(excluded.includesNullableValue(utf8Slice("2005-09-11"))).isTrue();
        // A one-digit day is a prefix of other days, so it cannot be excluded
        long singleDigitDay = LocalDate.of(2005, 9, 1).toEpochDay();
        Domain excludedSingleDigit = castPreimage(UNSAFE_PUSHDOWN, Domain.create(ValueSet.of(DATE, singleDigitDay).complement(), false), varchar);
        assertThat(excludedSingleDigit.includesNullableValue(utf8Slice("2005-9-1"))).isTrue();
        assertThat(excludedSingleDigit.includesNullableValue(utf8Slice("2005-09-01"))).isFalse();

        // An excluded spelling longer than the source type is skipped: shortened to fit, it would also remove
        // '2005-09-1', which casts to 2005-09-01
        Domain excludedShort = castPreimage(UNSAFE_PUSHDOWN, Domain.create(ValueSet.of(DATE, date).complement(), false), createVarcharType(9));
        assertThat(excludedShort.includesNullableValue(utf8Slice("2005-09-1"))).isTrue();
        assertThat(excludedShort.includesNullableValue(utf8Slice("2005-9-10"))).isFalse();

        // The only value of varchar(0) never casts successfully, so only null membership remains
        for (Domain domain : List.of(
                Domain.singleValue(DATE, date),
                Domain.create(ValueSet.of(DATE, date), true),
                Domain.create(ValueSet.of(DATE, date).complement(), false),
                Domain.create(ValueSet.ofRanges(range(DATE, date, true, date + 400, true)), true))) {
            assertThat(castPreimage(UNSAFE_PUSHDOWN, domain, createVarcharType(0))).isEqualTo(Domain.create(ValueSet.none(createVarcharType(0)), domain.isNullAllowed()));
        }

        // A bound longer than the source type keeps every value of the type in range
        assertThat(castPreimage(UNSAFE_PUSHDOWN, Domain.singleValue(DATE, date), createVarcharType(9)).includesNullableValue(utf8Slice("2005-9-10"))).isTrue();
    }

    @Test
    public void testVarcharToDate()
    {
        // Strings that are not dates make the cast fail, and any string range that excludes dates
        // also excludes such strings, so no input can be pruned
        Type varchar = createVarcharType(20);
        long date = LocalDate.of(2005, 9, 10).toEpochDay();
        assertThat(castPreimage(Domain.singleValue(DATE, date), varchar)).isEqualTo(Domain.all(varchar));
    }

    @Test
    public void testShapesResolveOnce()
    {
        AtomicInteger implementations = new AtomicInteger();
        AtomicInteger coercions = new AtomicInteger();
        AtomicInteger projections = new AtomicInteger();
        FunctionManager delegate = PLANNER_CONTEXT.getFunctionManager();
        GlobalFunctionCatalog unusedCatalog = new GlobalFunctionCatalog(
                () -> { throw new UnsupportedOperationException(); },
                () -> { throw new UnsupportedOperationException(); },
                () -> { throw new UnsupportedOperationException(); });
        FunctionManager functionManager = new FunctionManager(CatalogServiceProvider.fail(), unusedCatalog, LanguageFunctionProvider.DISABLED)
        {
            @Override
            public ScalarFunctionImplementation getScalarFunctionImplementation(ResolvedFunction function, InvocationConvention convention)
            {
                implementations.incrementAndGet();
                return delegate.getScalarFunctionImplementation(function, convention);
            }
        };
        Metadata metadata = new TracingMetadata(noopTracer(), PLANNER_CONTEXT.getMetadata())
        {
            @Override
            public ResolvedFunction getCoercion(CharVarcharCoercion charVarcharCoercion, Type fromType, Type toType)
            {
                coercions.incrementAndGet();
                return super.getCoercion(charVarcharCoercion, fromType, toType);
            }

            @Override
            public Optional<DomainProjection> getDomainProjection(Session session, ResolvedFunction function)
            {
                projections.incrementAndGet();
                return super.getDomainProjection(session, function);
            }
        };
        FunctionPreimages preimages = new FunctionPreimages(metadata, functionManager, PLANNER_CONTEXT.getTypeManager());

        for (long value = 0; value < 10; value++) {
            Domain domain = Domain.create(ValueSet.ofRanges(greaterThan(DOUBLE, value + 0.5)), false);
            assertThat(preimages.castPreimage(TEST_SESSION, domain, BIGINT))
                    .isEqualTo(Domain.create(ValueSet.ofRanges(greaterThanOrEqual(BIGINT, value + 1)), false));
        }
        int resolvedImplementations = implementations.get();
        int resolvedCoercions = coercions.get();
        assertThat(projections.get()).isEqualTo(1);
        assertThat(resolvedImplementations).isPositive();
        assertThat(resolvedCoercions).isPositive();

        // Another call with the same shape resolves nothing.
        preimages.castPreimage(TEST_SESSION, Domain.create(ValueSet.ofRanges(lessThan(DOUBLE, -3.5)), false), BIGINT);
        assertThat(projections.get()).isEqualTo(1);
        assertThat(implementations.get()).isEqualTo(resolvedImplementations);
        assertThat(coercions.get()).isEqualTo(resolvedCoercions);
    }

    @Test
    public void testDefinedInputsFollowSessionTimeZone()
    {
        // TIMESTAMP to TIMESTAMP WITH TIME ZONE reads the timestamp in the session zone, so the inputs on which the
        // cast overflows shift with the zone. The same preimages instance serves both zones, so the defined inputs
        // must not be shared between them.
        FunctionPreimages preimages = new FunctionPreimages(PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getFunctionManager(), PLANNER_CONTEXT.getTypeManager());
        Type timestamp = createTimestampType(3);
        Type target = createTimestampWithTimeZoneType(3);
        ValueSet utc = definedInputs(preimages, Session.builder(TEST_SESSION).setTimeZoneKey(UTC_KEY).build(), timestamp, target);
        ValueSet kiritimati = definedInputs(preimages, Session.builder(TEST_SESSION).setTimeZoneKey(getTimeZoneKey("Pacific/Kiritimati")).build(), timestamp, target);
        assertThat(kiritimati).isNotEqualTo(utc);
        // The zone is 14 hours ahead of UTC, so the local timestamp of the last representable instant is later
        long utcMaximum = (long) utc.getRanges().getSpan().getHighBoundedValue();
        long kiritimatiMaximum = (long) kiritimati.getRanges().getSpan().getHighBoundedValue();
        assertThat(kiritimatiMaximum - utcMaximum).isEqualTo(14 * 3_600_000_000L);
    }

    private static ValueSet definedInputs(FunctionPreimages preimages, Session session, Type source, Type target)
    {
        return preimages.bindCast(session, source, target, EXACT).orElseThrow().definedInputs();
    }

    @Test
    public void testDefinedInputBoundsAreRepresentable()
    {
        // Each finite bound of the defined inputs is a value of the source type on which the function succeeds,
        // and the next value of the type beyond it fails
        Session utc = Session.builder(TEST_SESSION).setTimeZoneKey(UTC_KEY).build();
        FunctionPreimages preimages = new FunctionPreimages(PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getFunctionManager(), PLANNER_CONTEXT.getTypeManager());
        InterpretedFunctionInvoker invoker = new InterpretedFunctionInvoker(PLANNER_CONTEXT.getFunctionManager());
        for (int precision : new int[] {0, 3, 6, 7, 9, 11, 12}) {
            Type timestamp = createTimestampType(precision);
            for (int targetPrecision : new int[] {precision, 12}) {
                Type target = createTimestampWithTimeZoneType(targetPrecision);
                ResolvedFunction cast = PLANNER_CONTEXT.getMetadata().getCoercion(getCharVarcharCoercion(utc), timestamp, target);
                Optional<BoundPreimage> bound = preimages.bindCast(utc, timestamp, target, EXACT);
                assertThat(bound).describedAs("%s -> %s", timestamp, target).isPresent();
                ValueSet defined = bound.get().definedInputs();
                assertBoundsRepresentable(defined, timestamp, value -> invoker.invoke(cast, utc.toConnectorSession(), value));
            }
            ResolvedFunction dateTrunc = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(utc), "date_trunc", List.of(VARCHAR, timestamp));
            ValueSet defined = preimages.bind(utc, dateTrunc, 1, List.of(Optional.of(new NullableValue(VARCHAR, utf8Slice("year"))), Optional.empty()), EXACT).orElseThrow().definedInputs();
            assertBoundsRepresentable(defined, timestamp, value -> invoker.invoke(dateTrunc, utc.toConnectorSession(), utf8Slice("year"), value));
        }
    }

    private static void assertBoundsRepresentable(ValueSet defined, Type type, Function<Object, Object> function)
    {
        assertThat(defined.isAll()).describedAs("%s may fail on some inputs", type).isFalse();
        for (Range range : defined.getRanges().getOrderedRanges()) {
            if (!range.isLowUnbounded()) {
                Object low = range.getLowBoundedValue();
                assertThat(type.getPreviousValue(low).flatMap(previous -> type.getPreviousValue(type.getNextValue(previous).orElseThrow()).map(_ -> previous)))
                        .describedAs("%s low bound %s is a value of the type", type, low).isPresent();
                assertDefined(function, type, low, true);
                assertDefined(function, type, type.getPreviousValue(low).orElseThrow(), false);
            }
            if (!range.isHighUnbounded()) {
                Object high = range.getHighBoundedValue();
                assertThat(type.getNextValue(type.getPreviousValue(high).orElseThrow())).describedAs("%s high bound %s is a value of the type", type, high).contains(high);
                assertDefined(function, type, high, true);
                assertDefined(function, type, type.getNextValue(high).orElseThrow(), false);
            }
        }
    }

    private static void assertDefined(Function<Object, Object> function, Type type, Object value, boolean expected)
    {
        if (expected) {
            assertThatCode(() -> function.apply(value)).describedAs("%s %s", type, value).doesNotThrowAnyException();
        }
        else {
            assertThatThrownBy(() -> function.apply(value)).describedAs("%s %s", type, value).isInstanceOf(RuntimeException.class);
        }
    }

    private static Domain castPreimage(Domain domain, Type inputType)
    {
        return castPreimage(TEST_SESSION, domain, inputType);
    }

    private static Domain castPreimage(Session session, Domain domain, Type inputType)
    {
        return new FunctionPreimages(PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getFunctionManager(), PLANNER_CONTEXT.getTypeManager())
                .castPreimage(session, domain, inputType);
    }
}
