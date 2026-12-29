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
package io.trino.type;

import com.google.common.collect.ImmutableList;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.IntervalField;
import io.trino.spi.type.MapType;
import io.trino.spi.type.NumberType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.RowType.Field;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeParameter;
import io.trino.spi.type.VarcharType;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.Decimals.longTenToNth;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.createTimeType;
import static io.trino.spi.type.TimeWithTimeZoneType.createTimeWithTimeZoneType;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.type.CharVarcharCoercion.LEGACY;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static io.trino.type.CodePointsType.CODE_POINTS;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;
import static io.trino.type.IntervalYearMonthType.createIntervalYearMonthType;
import static io.trino.type.JoniRegexpType.JONI_REGEXP;
import static io.trino.type.JsonPathType.JSON_PATH;
import static io.trino.type.Re2JRegexpType.RE2J_REGEXP_SIGNATURE;
import static io.trino.type.RegulatorRegexpType.REGULATOR_REGEXP;
import static java.util.Objects.requireNonNull;

public final class TypeCoercion
{
    private final Function<TypeDescriptor, Type> lookupType;
    private final CharVarcharCoercion charVarcharCoercion;

    public TypeCoercion(Function<TypeDescriptor, Type> lookupType, CharVarcharCoercion charVarcharCoercion)
    {
        this.lookupType = requireNonNull(lookupType, "lookupType is null");
        this.charVarcharCoercion = requireNonNull(charVarcharCoercion, "charVarcharCoercion is null");
    }

    public boolean isTypeOnlyCoercion(Type source, Type result)
    {
        if (source.equals(result)) {
            return true;
        }

        if (!canCoerce(source, result)) {
            return false;
        }

        if (source instanceof VarcharType && result instanceof VarcharType) {
            return true;
        }

        if (source instanceof DecimalType sourceDecimal && result instanceof DecimalType resultDecimal) {
            boolean sameDecimalSubtype = (sourceDecimal.isShort() && resultDecimal.isShort())
                    || (!sourceDecimal.isShort() && !resultDecimal.isShort());
            boolean sameScale = sourceDecimal.getScale() == resultDecimal.getScale();
            boolean sourcePrecisionIsLessOrEqualToResultPrecision = sourceDecimal.getPrecision() <= resultDecimal.getPrecision();
            return sameDecimalSubtype && sameScale && sourcePrecisionIsLessOrEqualToResultPrecision;
        }

        // Widening an interval to a coarser qualifier in the same class keeps the same physical value
        if (source instanceof IntervalYearMonthType && result instanceof IntervalYearMonthType) {
            return true;
        }
        // A day-time interval keeps its physical value only while it stays on the same side of the
        // short/long fractional-precision boundary; crossing it re-encodes micros as (micros, picos).
        if (source instanceof IntervalDayTimeType sourceInterval && result instanceof IntervalDayTimeType resultInterval) {
            return sourceInterval.isShort() == resultInterval.isShort();
        }

        if (source instanceof RowType sourceType && result instanceof RowType resultType) {
            List<Field> sourceFields = sourceType.getFields();
            List<Field> resultFields = resultType.getFields();
            if (sourceFields.size() != resultFields.size()) {
                return false;
            }

            for (int i = 0; i < sourceFields.size(); i++) {
                if (!isTypeOnlyCoercion(sourceFields.get(i).getType(), resultFields.get(i).getType())) {
                    return false;
                }
            }

            return true;
        }

        String sourceTypeBase = source.getBaseName();
        String resultTypeBase = result.getBaseName();

        if (sourceTypeBase.equals(resultTypeBase) && isCovariantParametrizedType(source)) {
            List<Type> sourceTypeParameters = source.getTypeParameters();
            List<Type> resultTypeParameters = result.getTypeParameters();
            checkState(sourceTypeParameters.size() == resultTypeParameters.size());
            for (int i = 0; i < sourceTypeParameters.size(); i++) {
                if (!isTypeOnlyCoercion(sourceTypeParameters.get(i), resultTypeParameters.get(i))) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    // based on `the comparison-preimage cast eligibility rules`
    public boolean isInjectiveCoercion(Type source, Type result)
    {
        // Identity and null-only coercions are injective
        if (source.equals(result) || source.equals(UnknownType.UNKNOWN)) {
            return true;
        }

        // A container coercion is injective only when every field, element, key, and value coercion is injective
        if (source instanceof RowType sourceType && result instanceof RowType resultType) {
            List<Field> sourceFields = sourceType.getFields();
            List<Field> resultFields = resultType.getFields();
            if (sourceFields.size() != resultFields.size()) {
                return false;
            }
            for (int i = 0; i < sourceFields.size(); i++) {
                if (!isInjectiveCoercion(sourceFields.get(i).getType(), resultFields.get(i).getType())) {
                    return false;
                }
            }
            return true;
        }
        if (source.getBaseName().equals(result.getBaseName()) && isCovariantParametrizedType(source)) {
            List<Type> sourceTypeParameters = source.getTypeParameters();
            List<Type> resultTypeParameters = result.getTypeParameters();
            checkState(sourceTypeParameters.size() == resultTypeParameters.size());
            for (int i = 0; i < sourceTypeParameters.size(); i++) {
                if (!isInjectiveCoercion(sourceTypeParameters.get(i), resultTypeParameters.get(i))) {
                    return false;
                }
            }
            return true;
        }

        // Values that differ only in trailing spaces are equal once padded to char
        if (source instanceof VarcharType && result instanceof CharType) {
            return false;
        }

        // Widening the precision of a zoned value keeps it, but adding a time zone does not
        if (result instanceof TimestampWithTimeZoneType) {
            return source instanceof TimestampWithTimeZoneType && canCoerce(source, result);
        }
        if (result instanceof TimeWithTimeZoneType) {
            return source instanceof TimeWithTimeZoneType && canCoerce(source, result);
        }

        if ((source.equals(BIGINT) && result.equals(DOUBLE)) ||
                (source.equals(BIGINT) && result.equals(REAL)) ||
                (source.equals(INTEGER) && result.equals(REAL))) {
            return false;
        }

        if (source instanceof DecimalType decimalType) {
            int precision = decimalType.getPrecision();
            if (precision > 15 && result.equals(DOUBLE)) {
                return false;
            }
            if (precision > 7 && result.equals(REAL)) {
                return false;
            }
        }

        return canCoerce(source, result);
    }

    public Optional<Type> getCommonSuperType(Type firstType, Type secondType)
    {
        TypeCompatibility compatibility = compatibility(firstType, secondType);
        if (!compatibility.isCompatible()) {
            return Optional.empty();
        }
        return Optional.of(compatibility.getCommonSuperType());
    }

    public boolean isCompatible(Type fromType, Type toType)
    {
        TypeCompatibility typeCompatibility = compatibility(fromType, toType);
        return typeCompatibility.isCompatible();
    }

    /// Whether a value of `sourceType` may be assigned to a column of `targetType` in a store-assignment
    /// context such as `INSERT`, `UPDATE` or `MERGE`.
    ///
    /// Store assignment is broader than implicit coercion: a value may be assignable even when its type does
    /// not implicitly coerce to the target. A positive result means only that the assignment is permitted,
    /// not that it always succeeds — at execution it may fail rather than silently lose data (for example,
    /// storing a longer string into a shorter character column).
    public boolean isStoreAssignable(Type sourceType, Type targetType)
    {
        return isCompatible(sourceType, targetType);
    }

    public boolean canCoerce(Type fromType, Type toType)
    {
        TypeCompatibility typeCompatibility = compatibility(fromType, toType);
        return typeCompatibility.isCoercible();
    }

    private TypeCompatibility compatibility(Type fromType, Type toType)
    {
        if (fromType.equals(toType)) {
            return TypeCompatibility.compatible(toType, true);
        }

        if (fromType.equals(UnknownType.UNKNOWN)) {
            return TypeCompatibility.compatible(toType, true);
        }

        if (toType.equals(UnknownType.UNKNOWN)) {
            return TypeCompatibility.compatible(fromType, false);
        }

        String fromTypeBaseName = fromType.getBaseName();
        String toTypeBaseName = toType.getBaseName();
        if (fromTypeBaseName.equals(toTypeBaseName)) {
            if (fromTypeBaseName.equals(StandardTypes.DECIMAL)) {
                Type commonSuperType = getCommonSuperTypeForDecimal((DecimalType) fromType, (DecimalType) toType);
                return TypeCompatibility.compatible(commonSuperType, commonSuperType.equals(toType));
            }
            if (fromTypeBaseName.equals(StandardTypes.VARCHAR)) {
                Type commonSuperType = getCommonSuperTypeForVarchar((VarcharType) fromType, (VarcharType) toType);
                return TypeCompatibility.compatible(commonSuperType, commonSuperType.equals(toType));
            }
            if (fromTypeBaseName.equals(StandardTypes.CHAR)) {
                Type commonSuperType = getCommonSuperTypeForChar((CharType) fromType, (CharType) toType);
                return TypeCompatibility.compatible(commonSuperType, commonSuperType.equals(toType));
            }
            if (fromTypeBaseName.equals(StandardTypes.ROW)) {
                return typeCompatibilityForRow((RowType) fromType, (RowType) toType);
            }
            if (fromTypeBaseName.equals(StandardTypes.TIMESTAMP)) {
                Type commonSuperType = createTimestampType(Math.max(((TimestampType) fromType).getPrecision(), ((TimestampType) toType).getPrecision()));
                return TypeCompatibility.compatible(commonSuperType, commonSuperType.equals(toType));
            }
            if (fromTypeBaseName.equals(StandardTypes.TIMESTAMP_WITH_TIME_ZONE)) {
                Type commonSuperType = createTimestampWithTimeZoneType(Math.max(((TimestampWithTimeZoneType) fromType).getPrecision(), ((TimestampWithTimeZoneType) toType).getPrecision()));
                return TypeCompatibility.compatible(commonSuperType, commonSuperType.equals(toType));
            }
            if (fromTypeBaseName.equals(StandardTypes.TIME)) {
                Type commonSuperType = createTimeType(Math.max(((TimeType) fromType).getPrecision(), ((TimeType) toType).getPrecision()));
                return TypeCompatibility.compatible(commonSuperType, commonSuperType.equals(toType));
            }
            if (fromTypeBaseName.equals(StandardTypes.TIME_WITH_TIME_ZONE)) {
                Type commonSuperType = createTimeWithTimeZoneType(Math.max(((TimeWithTimeZoneType) fromType).getPrecision(), ((TimeWithTimeZoneType) toType).getPrecision()));
                return TypeCompatibility.compatible(commonSuperType, commonSuperType.equals(toType));
            }
            if (fromTypeBaseName.equals(StandardTypes.INTERVAL_YEAR_TO_MONTH)) {
                Type commonSuperType = getCommonSuperTypeForIntervalYearMonth((IntervalYearMonthType) fromType, (IntervalYearMonthType) toType);
                return TypeCompatibility.compatible(commonSuperType, commonSuperType.equals(toType));
            }
            if (fromTypeBaseName.equals(StandardTypes.INTERVAL_DAY_TO_SECOND)) {
                Type commonSuperType = getCommonSuperTypeForIntervalDayTime((IntervalDayTimeType) fromType, (IntervalDayTimeType) toType);
                return TypeCompatibility.compatible(commonSuperType, commonSuperType.equals(toType));
            }

            if (isCovariantParametrizedType(fromType)) {
                return typeCompatibilityForCovariantParametrizedType(fromType, toType);
            }
            return TypeCompatibility.incompatible();
        }

        Optional<Type> coercedType = coerceTypeBase(fromType, toType.getBaseName());
        if (coercedType.isPresent()) {
            return compatibility(coercedType.get(), toType);
        }

        coercedType = coerceTypeBase(toType, fromType.getBaseName());
        if (coercedType.isPresent()) {
            TypeCompatibility typeCompatibility = compatibility(fromType, coercedType.get());
            if (!typeCompatibility.isCompatible()) {
                return TypeCompatibility.incompatible();
            }
            return TypeCompatibility.compatible(typeCompatibility.getCommonSuperType(), false);
        }

        return TypeCompatibility.incompatible();
    }

    private static Type getCommonSuperTypeForIntervalYearMonth(IntervalYearMonthType firstType, IntervalYearMonthType secondType)
    {
        IntervalField startField = mostSignificant(firstType.getStartField(), secondType.getStartField());
        IntervalField endField = leastSignificant(firstType.getEndField(), secondType.getEndField());
        // Size each operand in the result leading field using the actual unit conversion.
        int leadingPrecision = Math.max(
                leadingPrecisionIn(firstType, startField),
                leadingPrecisionIn(secondType, startField));
        return createIntervalYearMonthType(startField, endField, leadingPrecision);
    }

    private static Type getCommonSuperTypeForIntervalDayTime(IntervalDayTimeType firstType, IntervalDayTimeType secondType)
    {
        IntervalField startField = mostSignificant(firstType.getStartField(), secondType.getStartField());
        IntervalField endField = leastSignificant(firstType.getEndField(), secondType.getEndField());
        // The supertype takes the wider leading and fractional-seconds precision, so a narrower interval
        // coerces to a wider one (day(1) to day(2)), matching timestamp(p)/decimal(p). Convert each
        // operand's leading range into the result field before comparing its decimal width.
        int leadingPrecision = Math.max(
                leadingPrecisionIn(firstType, startField),
                leadingPrecisionIn(secondType, startField));
        int fractionalPrecision = endField == IntervalField.SECOND ? Math.max(firstType.getFractionalPrecision(), secondType.getFractionalPrecision()) : 0;
        return createIntervalDayTimeType(startField, endField, leadingPrecision, fractionalPrecision);
    }

    private static int leadingPrecisionIn(IntervalDayTimeType type, IntervalField supertypeStartField)
    {
        return convertedLeadingPrecision(type.getLeadingPrecision(), unitsPerDay(type.getStartField()) / unitsPerDay(supertypeStartField), IntervalDayTimeType.maxLeadingPrecision(supertypeStartField));
    }

    private static int leadingPrecisionIn(IntervalYearMonthType type, IntervalField supertypeStartField)
    {
        return convertedLeadingPrecision(type.getLeadingPrecision(), type.getStartField() == supertypeStartField ? 1 : 12, IntervalYearMonthType.maxLeadingPrecision(supertypeStartField));
    }

    private static int convertedLeadingPrecision(int precision, long unitsPerTargetUnit, int maximumPrecision)
    {
        // Trailing fields are less than one source leading unit, so they cannot increase this bound.
        long maximumLeadingValue = (longTenToNth(precision) - 1) / unitsPerTargetUnit;
        return Math.min(maximumPrecision, Long.toString(maximumLeadingValue).length());
    }

    private static long unitsPerDay(IntervalField field)
    {
        return switch (field) {
            case DAY -> 1;
            case HOUR -> 24;
            case MINUTE -> 24 * 60;
            case SECOND -> 24 * 60 * 60;
            default -> throw new IllegalArgumentException("Not a day-time field: " + field);
        };
    }

    private static IntervalField mostSignificant(IntervalField first, IntervalField second)
    {
        return first.code() <= second.code() ? first : second;
    }

    private static IntervalField leastSignificant(IntervalField first, IntervalField second)
    {
        return first.code() >= second.code() ? first : second;
    }

    private static Type getCommonSuperTypeForDecimal(DecimalType firstType, DecimalType secondType)
    {
        int targetScale = Math.max(firstType.getScale(), secondType.getScale());
        int targetPrecision = Math.max(firstType.getPrecision() - firstType.getScale(), secondType.getPrecision() - secondType.getScale()) + targetScale;
        // we allow potential loss of precision here. Overflow checking is done in operators.
        targetPrecision = Math.min(38, targetPrecision);
        return createDecimalType(targetPrecision, targetScale);
    }

    private static Type getCommonSuperTypeForVarchar(VarcharType firstType, VarcharType secondType)
    {
        if (firstType.isUnbounded() || secondType.isUnbounded()) {
            return createUnboundedVarcharType();
        }

        return createVarcharType(Math.max(firstType.getBoundedLength(), secondType.getBoundedLength()));
    }

    private static Type getCommonSuperTypeForChar(CharType firstType, CharType secondType)
    {
        return createCharType(Math.max(firstType.getLength(), secondType.getLength()));
    }

    private TypeCompatibility typeCompatibilityForRow(RowType firstType, RowType secondType)
    {
        List<Field> firstFields = firstType.getFields();
        List<Field> secondFields = secondType.getFields();
        if (firstFields.size() != secondFields.size()) {
            return TypeCompatibility.incompatible();
        }

        ImmutableList.Builder<Field> fields = ImmutableList.builder();
        boolean coercible = true;
        for (int i = 0; i < firstFields.size(); i++) {
            Type firstFieldType = firstFields.get(i).getType();
            Type secondFieldType = secondFields.get(i).getType();
            TypeCompatibility typeCompatibility = compatibility(firstFieldType, secondFieldType);
            if (!typeCompatibility.isCompatible()) {
                return TypeCompatibility.incompatible();
            }
            Type commonParameterType = typeCompatibility.getCommonSuperType();

            Optional<String> firstParameterName = firstFields.get(i).getName();
            Optional<String> secondParameterName = secondFields.get(i).getName();
            Optional<String> commonName = firstParameterName.equals(secondParameterName) ? firstParameterName : Optional.empty();

            // ignore parameter name for coercible
            coercible &= typeCompatibility.isCoercible();
            fields.add(new Field(commonName, commonParameterType));
        }

        return TypeCompatibility.compatible(RowType.from(fields.build()), coercible);
    }

    private TypeCompatibility typeCompatibilityForCovariantParametrizedType(Type fromType, Type toType)
    {
        checkState(fromType.getClass().equals(toType.getClass()));
        ImmutableList.Builder<TypeParameter> commonParameterTypes = ImmutableList.builder();
        List<Type> fromTypeParameters = fromType.getTypeParameters();
        List<Type> toTypeParameters = toType.getTypeParameters();

        if (fromTypeParameters.size() != toTypeParameters.size()) {
            return TypeCompatibility.incompatible();
        }

        boolean coercible = true;
        for (int i = 0; i < fromTypeParameters.size(); i++) {
            TypeCompatibility compatibility = compatibility(fromTypeParameters.get(i), toTypeParameters.get(i));
            if (!compatibility.isCompatible()) {
                return TypeCompatibility.incompatible();
            }
            coercible &= compatibility.isCoercible();
            commonParameterTypes.add(TypeParameter.typeParameter(compatibility.getCommonSuperType().getTypeDescriptor()));
        }
        String typeBase = fromType.getBaseName();
        return TypeCompatibility.compatible(lookupType.apply(new TypeDescriptor(typeBase, commonParameterTypes.build())), coercible);
    }

    /**
     * coerceTypeBase and isCovariantParametrizedType defines all hand-coded rules for type coercion.
     * Other methods should reference these two functions instead of hand-code new rules.
     */
    @SuppressWarnings("SwitchStatementWithTooFewBranches")
    public Optional<Type> coerceTypeBase(Type sourceType, String resultTypeBase)
    {
        String sourceTypeName = sourceType.getBaseName();
        if (sourceTypeName.equals(resultTypeBase)) {
            return Optional.of(sourceType);
        }

        return switch (sourceTypeName) {
            case UnknownType.NAME -> switch (resultTypeBase) {
                case StandardTypes.BOOLEAN,
                     StandardTypes.BIGINT,
                     StandardTypes.INTEGER,
                     StandardTypes.DOUBLE,
                     StandardTypes.REAL,
                     StandardTypes.VARBINARY,
                     StandardTypes.DATE,
                     StandardTypes.TIME,
                     StandardTypes.TIME_WITH_TIME_ZONE,
                     StandardTypes.TIMESTAMP,
                     StandardTypes.TIMESTAMP_WITH_TIME_ZONE,
                     StandardTypes.HYPER_LOG_LOG,
                     StandardTypes.SET_DIGEST,
                     StandardTypes.P4_HYPER_LOG_LOG,
                     StandardTypes.JSON,
                     StandardTypes.INTERVAL_YEAR_TO_MONTH,
                     StandardTypes.INTERVAL_DAY_TO_SECOND,
                     JoniRegexpType.NAME,
                     RegulatorRegexpType.NAME,
                     JsonPathType.NAME,
                     ColorType.NAME,
                     CodePointsType.NAME -> Optional.of(lookupType.apply(new TypeDescriptor(resultTypeBase)));
                case StandardTypes.VARCHAR -> Optional.of(createVarcharType(0));
                case StandardTypes.CHAR -> Optional.of(createCharType(0));
                case StandardTypes.DECIMAL -> Optional.of(createDecimalType(1, 0));
                default -> Optional.empty();
            };
            case StandardTypes.TINYINT -> switch (resultTypeBase) {
                case StandardTypes.SMALLINT -> Optional.of(SMALLINT);
                case StandardTypes.INTEGER -> Optional.of(INTEGER);
                case StandardTypes.BIGINT -> Optional.of(BIGINT);
                case StandardTypes.REAL -> Optional.of(REAL);
                case StandardTypes.DOUBLE -> Optional.of(DOUBLE);
                case StandardTypes.DECIMAL -> Optional.of(createDecimalType(3, 0));
                case StandardTypes.NUMBER -> Optional.of(NumberType.NUMBER);
                default -> Optional.empty();
            };
            case StandardTypes.SMALLINT -> switch (resultTypeBase) {
                case StandardTypes.INTEGER -> Optional.of(INTEGER);
                case StandardTypes.BIGINT -> Optional.of(BIGINT);
                case StandardTypes.REAL -> Optional.of(REAL);
                case StandardTypes.DOUBLE -> Optional.of(DOUBLE);
                case StandardTypes.DECIMAL -> Optional.of(createDecimalType(5, 0));
                case StandardTypes.NUMBER -> Optional.of(NumberType.NUMBER);
                default -> Optional.empty();
            };
            case StandardTypes.INTEGER -> switch (resultTypeBase) {
                case StandardTypes.BIGINT -> Optional.of(BIGINT);
                case StandardTypes.REAL -> Optional.of(REAL);
                case StandardTypes.DOUBLE -> Optional.of(DOUBLE);
                case StandardTypes.DECIMAL -> Optional.of(createDecimalType(10, 0));
                case StandardTypes.NUMBER -> Optional.of(NumberType.NUMBER);
                default -> Optional.empty();
            };
            case StandardTypes.BIGINT -> switch (resultTypeBase) {
                case StandardTypes.REAL -> Optional.of(REAL);
                case StandardTypes.DOUBLE -> Optional.of(DOUBLE);
                case StandardTypes.DECIMAL -> Optional.of(createDecimalType(19, 0));
                case StandardTypes.NUMBER -> Optional.of(NumberType.NUMBER);
                default -> Optional.empty();
            };
            case StandardTypes.DECIMAL -> switch (resultTypeBase) {
                case StandardTypes.REAL -> Optional.of(REAL);
                case StandardTypes.DOUBLE -> Optional.of(DOUBLE);
                case StandardTypes.NUMBER -> Optional.of(NumberType.NUMBER);
                default -> Optional.empty();
            };
            case StandardTypes.REAL -> switch (resultTypeBase) {
                case StandardTypes.DOUBLE -> Optional.of(DOUBLE);
                default -> Optional.empty();
            };
            case StandardTypes.DATE -> switch (resultTypeBase) {
                case StandardTypes.TIMESTAMP -> Optional.of(createTimestampType(0));
                case StandardTypes.TIMESTAMP_WITH_TIME_ZONE -> Optional.of(createTimestampWithTimeZoneType(0));
                default -> Optional.empty();
            };
            case StandardTypes.TIME -> switch (resultTypeBase) {
                case StandardTypes.TIME_WITH_TIME_ZONE -> Optional.of(createTimeWithTimeZoneType(((TimeType) sourceType).getPrecision()));
                default -> Optional.empty();
            };
            case StandardTypes.TIMESTAMP -> switch (resultTypeBase) {
                case StandardTypes.TIMESTAMP_WITH_TIME_ZONE -> Optional.of(createTimestampWithTimeZoneType(((TimestampType) sourceType).getPrecision()));
                default -> Optional.empty();
            };
            case StandardTypes.VARCHAR -> switch (resultTypeBase) {
                case StandardTypes.CHAR -> {
                    if (charVarcharCoercion == SQL_STANDARD) {
                        yield Optional.empty();
                    }
                    VarcharType varcharType = (VarcharType) sourceType;
                    if (varcharType.isUnbounded()) {
                        yield Optional.of(createCharType(CharType.MAX_LENGTH));
                    }
                    yield Optional.of(createCharType(Math.min(CharType.MAX_LENGTH, varcharType.getBoundedLength())));
                }
                case JoniRegexpType.NAME -> Optional.of(JONI_REGEXP);
                case RegulatorRegexpType.NAME -> Optional.of(REGULATOR_REGEXP);
                case Re2JRegexpType.NAME -> Optional.of(lookupType.apply(RE2J_REGEXP_SIGNATURE));
                case JsonPathType.NAME -> Optional.of(JSON_PATH);
                case CodePointsType.NAME -> Optional.of(CODE_POINTS);
                default -> Optional.empty();
            };
            case StandardTypes.CHAR -> switch (resultTypeBase) {
                case StandardTypes.VARCHAR -> {
                    if (charVarcharCoercion == LEGACY) {
                        yield Optional.empty();
                    }
                    yield Optional.of(createVarcharType(((CharType) sourceType).getLength()));
                }
                case JoniRegexpType.NAME -> Optional.of(JONI_REGEXP);
                case RegulatorRegexpType.NAME -> Optional.of(REGULATOR_REGEXP);
                case Re2JRegexpType.NAME -> Optional.of(lookupType.apply(RE2J_REGEXP_SIGNATURE));
                case JsonPathType.NAME -> Optional.of(JSON_PATH);
                case CodePointsType.NAME -> Optional.of(CODE_POINTS);
                default -> Optional.empty();
            };
            case StandardTypes.P4_HYPER_LOG_LOG -> switch (resultTypeBase) {
                case StandardTypes.HYPER_LOG_LOG -> Optional.of(HYPER_LOG_LOG);
                default -> Optional.empty();
            };
            default -> Optional.empty();
        };
    }

    public static boolean isCovariantTypeBase(String typeBase)
    {
        return typeBase.equals(StandardTypes.ARRAY) || typeBase.equals(StandardTypes.MAP);
    }

    private static boolean isCovariantParametrizedType(Type type)
    {
        // if we ever introduce contravariant, this function should be changed to return an enumeration: INVARIANT, COVARIANT, CONTRAVARIANT
        return type instanceof MapType || type instanceof ArrayType;
    }

    public static class TypeCompatibility
    {
        private final Optional<Type> commonSuperType;
        private final boolean coercible;

        // Do not call constructor directly. Use factory methods.
        private TypeCompatibility(Optional<Type> commonSuperType, boolean coercible)
        {
            // Assert that: coercible => commonSuperType.isPresent
            // The factory API is designed such that this is guaranteed.
            checkArgument(!coercible || commonSuperType.isPresent());

            this.commonSuperType = commonSuperType;
            this.coercible = coercible;
        }

        private static TypeCompatibility compatible(Type commonSuperType, boolean coercible)
        {
            return new TypeCompatibility(Optional.of(commonSuperType), coercible);
        }

        private static TypeCompatibility incompatible()
        {
            return new TypeCompatibility(Optional.empty(), false);
        }

        public boolean isCompatible()
        {
            return commonSuperType.isPresent();
        }

        public Type getCommonSuperType()
        {
            checkState(commonSuperType.isPresent(), "Types are not compatible");
            return commonSuperType.get();
        }

        public boolean isCoercible()
        {
            return coercible;
        }
    }
}
