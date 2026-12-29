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
package io.trino.jdbc;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.DoubleAccumulator;
import java.util.concurrent.atomic.DoubleAdder;

import static java.lang.Byte.parseByte;
import static java.lang.Double.parseDouble;
import static java.lang.Float.parseFloat;
import static java.lang.Integer.parseInt;
import static java.lang.Long.parseLong;
import static java.lang.Short.parseShort;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Locale.ENGLISH;

final class ObjectCasts
{
    private ObjectCasts() {}

    public static boolean castToBoolean(Object x, int targetSqlType)
            throws SQLException
    {
        if (x instanceof Boolean) {
            return (Boolean) x;
        }
        try {
            if (x instanceof Number) {
                return isNonZero((Number) x);
            }
            if (x instanceof String) {
                switch (((String) x).toLowerCase(ENGLISH)) {
                    case "0":
                    case "false":
                        return false;
                    case "1":
                    case "true":
                        return true;
                }
                throw new IllegalArgumentException("Invalid boolean value: " + x);
            }
        }
        catch (RuntimeException e) {
            throw invalidConversion(x, targetSqlType, e);
        }
        throw invalidConversion(x, targetSqlType);
    }

    public static byte castToByte(Object x, int targetSqlType)
            throws SQLException
    {
        if (x instanceof Boolean) {
            return (byte) (((Boolean) x) ? 1 : 0);
        }
        try {
            if (x instanceof Number) {
                return (byte) toIntegral((Number) x, Byte.MIN_VALUE, Byte.MAX_VALUE, "SQL type " + targetSqlType);
            }
            if (x instanceof String) {
                return parseByte((String) x);
            }
        }
        catch (RuntimeException e) {
            throw invalidConversion(x, targetSqlType, e);
        }
        throw invalidConversion(x, targetSqlType);
    }

    public static short castToShort(Object x, int targetSqlType)
            throws SQLException
    {
        if (x instanceof Boolean) {
            return (short) (((Boolean) x) ? 1 : 0);
        }
        try {
            if (x instanceof Number) {
                return (short) toIntegral((Number) x, Short.MIN_VALUE, Short.MAX_VALUE, "SQL type " + targetSqlType);
            }
            if (x instanceof String) {
                return parseShort((String) x);
            }
        }
        catch (RuntimeException e) {
            throw invalidConversion(x, targetSqlType, e);
        }
        throw invalidConversion(x, targetSqlType);
    }

    public static int castToInt(Object x, int targetSqlType)
            throws SQLException
    {
        if (x instanceof Boolean) {
            return (((Boolean) x) ? 1 : 0);
        }
        try {
            if (x instanceof Number) {
                return (int) toIntegral((Number) x, Integer.MIN_VALUE, Integer.MAX_VALUE, "SQL type " + targetSqlType);
            }
            if (x instanceof String) {
                return parseInt((String) x);
            }
        }
        catch (RuntimeException e) {
            throw invalidConversion(x, targetSqlType, e);
        }
        throw invalidConversion(x, targetSqlType);
    }

    public static long castToBigint(Object x, int targetSqlType)
            throws SQLException
    {
        if (x instanceof Boolean) {
            return (((Boolean) x) ? 1 : 0);
        }
        try {
            if (x instanceof Number) {
                return toIntegral((Number) x, Long.MIN_VALUE, Long.MAX_VALUE, "SQL type " + targetSqlType);
            }
            if (x instanceof String) {
                return parseLong((String) x);
            }
        }
        catch (RuntimeException e) {
            throw invalidConversion(x, targetSqlType, e);
        }
        throw invalidConversion(x, targetSqlType);
    }

    public static float castToFloat(Object x, int targetSqlType)
            throws SQLException
    {
        if (x instanceof Boolean) {
            return (((Boolean) x) ? 1 : 0);
        }
        try {
            if (x instanceof Number) {
                return ((Number) x).floatValue();
            }
            if (x instanceof String) {
                return parseFloat((String) x);
            }
        }
        catch (RuntimeException e) {
            throw invalidConversion(x, targetSqlType, e);
        }
        throw invalidConversion(x, targetSqlType);
    }

    public static double castToDouble(Object x, int targetSqlType)
            throws SQLException
    {
        if (x instanceof Boolean) {
            return (((Boolean) x) ? 1 : 0);
        }
        try {
            if (x instanceof Number) {
                return ((Number) x).doubleValue();
            }
            if (x instanceof String) {
                return parseDouble((String) x);
            }
        }
        catch (RuntimeException e) {
            throw invalidConversion(x, targetSqlType, e);
        }
        throw invalidConversion(x, targetSqlType);
    }

    public static BigDecimal castToBigDecimal(Object x, int targetSqlType)
            throws SQLException
    {
        if (x instanceof Boolean) {
            return BigDecimal.valueOf(((Boolean) x) ? 1 : 0);
        }
        if (x instanceof BigInteger) {
            return new BigDecimal((BigInteger) x);
        }
        if (x instanceof BigDecimal) {
            return (BigDecimal) x;
        }
        try {
            if ((x instanceof Byte) || (x instanceof Short) || (x instanceof Integer) || (x instanceof Long)) {
                return BigDecimal.valueOf(((Number) x).longValue());
            }
            if ((x instanceof Float) || (x instanceof Double)) {
                return BigDecimal.valueOf(((Number) x).doubleValue());
            }
            if (x instanceof String) {
                return new BigDecimal((String) x);
            }
        }
        catch (RuntimeException e) {
            throw invalidConversion(x, targetSqlType, e);
        }
        throw invalidConversion(x, targetSqlType);
    }

    public static byte[] castToBinary(Object x, int targetSqlType)
            throws SQLException
    {
        if (x instanceof byte[]) {
            return (byte[]) x;
        }
        if (x instanceof String) {
            return ((String) x).getBytes(UTF_8);
        }
        throw invalidConversion(x, targetSqlType);
    }

    private static boolean isNonZero(Number x)
    {
        if (isFixedWidthInteger(x)) {
            return x.longValue() != 0;
        }
        if (x instanceof BigInteger) {
            return ((BigInteger) x).signum() != 0;
        }
        if (isFloatingPoint(x)) {
            return x.doubleValue() != 0;
        }
        return toBigDecimal(x).signum() != 0;
    }

    /**
     * Returns the value with any fraction truncated toward zero, failing when it is NaN,
     * infinite, or outside {@code [min, max]}.
     */
    static long toIntegral(Number value, long min, long max, String typeName)
            throws SQLException
    {
        long result;
        if (isFixedWidthInteger(value)) {
            result = value.longValue();
        }
        else if (isFloatingPoint(value)) {
            double doubleValue = value.doubleValue();
            // Long.MAX_VALUE widens to 2^63, so this rejects NaN, infinities, and values the cast would saturate
            if (!(doubleValue >= Long.MIN_VALUE && doubleValue < Long.MAX_VALUE)) {
                throw outOfRange(typeName, value);
            }
            result = (long) doubleValue;
        }
        else if ((value instanceof BigDecimal) || (value instanceof BigInteger)) {
            result = decimalToLong(toBigDecimal(value), typeName, value);
        }
        else {
            result = otherNumberToLong(value, typeName);
        }
        if (result < min || max < result) {
            throw outOfRange(typeName, value);
        }
        return result;
    }

    /**
     * Converts a Number of a class this driver does not know, such as Guava's AtomicDouble or UnsignedLong. A class
     * that holds a double or float, as AtomicDouble does, prints the shortest decimal that rounds to it, whose integer
     * part can differ from the exact value's, so such a value is converted from its double value. It is recognized by
     * its string form being exactly what Double.toString or Float.toString prints for it, and its longValue agreeing.
     * Any other value is converted from its string form, and fails when that conversion and its longValue disagree
     * about a string printed like a double or float.
     */
    private static long otherNumberToLong(Number value, String typeName)
            throws SQLException
    {
        String string = value.toString();
        BigDecimal decimal;
        try {
            decimal = new BigDecimal(string);
        }
        catch (NumberFormatException e) {
            throw new SQLException("Value is not a number: " + value, e);
        }
        double doubleValue = value.doubleValue();
        if (isPrintedBinary(string, doubleValue) && (long) doubleValue == value.longValue()) {
            // Long.MAX_VALUE widens to 2^63, so this rejects values the cast would saturate, such as a float 2^63, which prints below it
            if (!(doubleValue >= Long.MIN_VALUE && doubleValue < Long.MAX_VALUE)) {
                throw outOfRange(typeName, value);
            }
            return (long) doubleValue;
        }
        long result = decimalToLong(decimal, typeName, value);
        // A string printed as a double or float may be the rounded form of a value that changed before the reads that
        // followed it, such as an AtomicDouble set by another thread, so it is not taken as exact unless longValue agrees
        if (isPrintedBinary(string) && result != value.longValue()) {
            throw new SQLException("Value converts inconsistently to " + typeName + ": " + value);
        }
        return result;
    }

    /**
     * Returns whether the string is exactly what Double.toString or Float.toString prints for some value.
     */
    private static boolean isPrintedBinary(String string)
    {
        try {
            return string.equals(Double.toString(Double.parseDouble(string))) || string.equals(Float.toString(Float.parseFloat(string)));
        }
        catch (NumberFormatException e) {
            // BigDecimal also accepts digits outside ASCII, which Java never prints for a double or float
            return false;
        }
    }

    /**
     * Returns whether the string is exactly what Double.toString prints for the value, or Float.toString when the value is a float.
     */
    private static boolean isPrintedBinary(String string, double value)
    {
        return string.equals(Double.toString(value)) || ((float) value == value && string.equals(Float.toString((float) value)));
    }

    private static long decimalToLong(BigDecimal decimal, String typeName, Number value)
            throws SQLException
    {
        // decide from the digit count first, as rescaling a value with a huge scale is slow or overflows
        long integerDigits = (long) decimal.precision() - decimal.scale();
        if (decimal.signum() == 0 || integerDigits <= 0) {
            return 0;
        }
        if (integerDigits > 19) {
            throw outOfRange(typeName, value);
        }
        try {
            return decimal.toBigInteger().longValueExact();
        }
        catch (ArithmeticException e) {
            throw outOfRange(typeName, value);
        }
    }

    private static boolean isFixedWidthInteger(Number x)
    {
        return (x instanceof Byte) || (x instanceof Short) || (x instanceof Integer) || (x instanceof Long) || (x instanceof AtomicInteger) || (x instanceof AtomicLong);
    }

    /**
     * Returns whether the value holds a binary floating-point number, whose string form is the shortest decimal that rounds to it, not its exact value.
     */
    private static boolean isFloatingPoint(Number x)
    {
        return (x instanceof Float) || (x instanceof Double) || (x instanceof DoubleAdder) || (x instanceof DoubleAccumulator);
    }

    /**
     * Returns a BigDecimal as is, and any other Number parsed from its string form, which throws when that is not a decimal number.
     */
    private static BigDecimal toBigDecimal(Number x)
    {
        if (x instanceof BigDecimal) {
            return (BigDecimal) x;
        }
        return new BigDecimal(x.toString());
    }

    private static SQLException outOfRange(String typeName, Number value)
    {
        return new SQLException("Value out of range for " + typeName + ": " + value);
    }

    private static SQLException invalidConversion(Object x, int sqlType)
    {
        return invalidConversion(x, sqlType, null);
    }

    private static SQLException invalidConversion(Object x, int sqlType, Exception e)
    {
        return new SQLException(format("Cannot convert instance of %s to SQL type %s", x.getClass().getName(), sqlType), e);
    }

    static SQLException invalidConversion(Object x, String toType)
    {
        return new SQLException(format("Cannot convert instance of %s to %s", x.getClass().getName(), toType));
    }
}
