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
package io.trino.client.columnar;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.LocalDate;

import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.US_ASCII;

/**
 * Formats values the way the server formats them in the JSON protocol.
 */
final class ValueFormatter
{
    private static final long SECONDS_PER_DAY = 86_400;
    private static final long PICOSECONDS_PER_SECOND = 1_000_000_000_000L;
    private static final int MAX_PRECISION = 12;
    private static final long[] POWERS_OF_TEN = new long[MAX_PRECISION + 1];

    static {
        long power = 1;
        for (int i = 0; i < POWERS_OF_TEN.length; i++) {
            POWERS_OF_TEN[i] = power;
            power *= 10;
        }
    }

    // Results hold few distinct dates, so most dates are formatted once. Entries are immutable, which makes races harmless.
    private static final int DATE_CACHE_SIZE = 4096;
    private final FormattedDate[] dates = new FormattedDate[DATE_CACHE_SIZE];

    public String formatDate(long epochDay)
    {
        return date(epochDay).text;
    }

    private FormattedDate date(long epochDay)
    {
        int slot = (int) epochDay & (DATE_CACHE_SIZE - 1);
        FormattedDate date = dates[slot];
        if (date == null || date.epochDay != epochDay) {
            date = new FormattedDate(epochDay);
            dates[slot] = date;
        }
        return date;
    }

    /**
     * @param picosOfSecond the fraction of the second, of which the digits beyond the precision are dropped
     */
    public String formatTimestamp(int precision, long epochSecond, long picosOfSecond)
    {
        return formatTimestamp(precision, epochSecond, picosOfSecond, new byte[0]);
    }

    /**
     * @param epochSecond seconds since the epoch in the time zone of the value
     * @param zone the name of the time zone
     */
    public String formatTimestampWithTimeZone(int precision, long epochSecond, long picosOfSecond, byte[] zone)
    {
        return formatTimestamp(precision, epochSecond, picosOfSecond, zone);
    }

    private String formatTimestamp(int precision, long epochSecond, long picosOfSecond, byte[] zone)
    {
        byte[] date = date(floorDiv(epochSecond, SECONDS_PER_DAY)).ascii;
        byte[] buffer = new byte[date.length + 1 + timeLength(precision) + (zone.length == 0 ? 0 : 1 + zone.length)];
        System.arraycopy(date, 0, buffer, 0, date.length);
        buffer[date.length] = ' ';
        int end = writeTime(buffer, date.length + 1, precision, floorMod(epochSecond, SECONDS_PER_DAY), picosOfSecond);
        if (zone.length > 0) {
            buffer[end] = ' ';
            System.arraycopy(zone, 0, buffer, end + 1, zone.length);
        }
        return new String(buffer, ISO_8859_1);
    }

    public static String formatTime(int precision, long picosOfDay)
    {
        byte[] buffer = new byte[timeLength(precision)];
        writeTime(buffer, 0, precision, picosOfDay / PICOSECONDS_PER_SECOND, picosOfDay % PICOSECONDS_PER_SECOND);
        return new String(buffer, ISO_8859_1);
    }

    private static int timeLength(int precision)
    {
        return 8 + (precision == 0 ? 0 : 1 + precision);
    }

    private static int writeTime(byte[] buffer, int offset, int precision, long secondOfDay, long picosOfSecond)
    {
        int second = (int) secondOfDay;
        writeDigits(buffer, offset, second / 3600, 2);
        buffer[offset + 2] = ':';
        writeDigits(buffer, offset + 3, second / 60 % 60, 2);
        buffer[offset + 5] = ':';
        writeDigits(buffer, offset + 6, second % 60, 2);
        if (precision == 0) {
            return offset + 8;
        }
        buffer[offset + 8] = '.';
        writeDigits(buffer, offset + 9, picosOfSecond / POWERS_OF_TEN[MAX_PRECISION - precision], precision);
        return offset + 9 + precision;
    }

    private static void writeDigits(byte[] buffer, int offset, long value, int digits)
    {
        for (int i = offset + digits - 1; i >= offset; i--) {
            buffer[i] = (byte) ('0' + value % 10);
            value /= 10;
        }
    }

    public static String formatDecimal(long unscaledValue, int scale)
    {
        // Nineteen digits, or a leading zero and up to eighteen fraction digits, with decimal point and sign
        byte[] buffer = new byte[Math.max(19, scale + 1) + 2];
        int start = buffer.length;
        // Count down from zero, because the smallest long has no positive counterpart
        long remaining = unscaledValue > 0 ? -unscaledValue : unscaledValue;
        int digits = 0;
        do {
            if (digits == scale && scale > 0) {
                buffer[--start] = '.';
            }
            long quotient = remaining / 10;
            buffer[--start] = (byte) ('0' + (quotient * 10 - remaining));
            remaining = quotient;
            digits++;
        }
        while (remaining != 0 || digits <= scale);
        if (unscaledValue < 0) {
            buffer[--start] = '-';
        }
        return new String(buffer, start, buffer.length - start, ISO_8859_1);
    }

    public static String formatDecimal(long high, long low, int scale)
    {
        if (high == low >> 63) {
            return formatDecimal(low, scale);
        }
        byte[] bigEndian = ByteBuffer.allocate(2 * Long.BYTES).putLong(high).putLong(low).array();
        return new BigDecimal(new BigInteger(bigEndian), scale).toPlainString();
    }

    private static final class FormattedDate
    {
        private final long epochDay;
        private final String text;
        private final byte[] ascii;

        private FormattedDate(long epochDay)
        {
            this.epochDay = epochDay;
            this.text = LocalDate.ofEpochDay(epochDay).toString();
            this.ascii = text.getBytes(US_ASCII);
        }
    }
}
