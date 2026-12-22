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
package io.trino.operator.scalar;

import com.google.common.primitives.Ints;
import io.airlift.slice.InvalidCodePointException;
import io.airlift.slice.InvalidUtf8Exception;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceUtf8;
import io.airlift.slice.Slices;
import io.trino.operator.scalar.TrimBlockProjection.Trim;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.ColumnarScalar;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.Constraint;
import io.trino.spi.function.Description;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.function.PartialEvaluator;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.Chars;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;
import io.trino.type.CodePoints;
import io.trino.type.CodePointsType;
import io.trino.util.Soundex;
import it.unimi.dsi.fastutil.ints.Int2IntOpenHashMap;
import jakarta.annotation.Nullable;

import java.text.Normalizer;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.IntUnaryOperator;

import static com.google.common.math.LongMath.saturatedAdd;
import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.airlift.slice.SliceUtf8.getCodePointAt;
import static io.airlift.slice.SliceUtf8.isAscii;
import static io.airlift.slice.SliceUtf8.lengthOfCodePoint;
import static io.airlift.slice.SliceUtf8.lengthOfCodePointSafe;
import static io.airlift.slice.SliceUtf8.offsetOfCodePoint;
import static io.airlift.slice.SliceUtf8.setCodePointAt;
import static io.airlift.slice.SliceUtf8.toLowerCase;
import static io.airlift.slice.SliceUtf8.toUpperCase;
import static io.airlift.slice.SliceUtf8.tryGetCodePointAt;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.Chars.byteCountWithoutTrailingSpace;
import static io.trino.spi.type.Chars.padSpaces;
import static io.trino.spi.type.Chars.trimTrailingSpaces;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.util.Failures.checkCondition;
import static java.lang.Character.MAX_CODE_POINT;
import static java.lang.Character.SURROGATE;
import static java.lang.Math.max;
import static java.lang.Math.toIntExact;

/**
 * Current implementation is based on code points from Unicode and does ignore grapheme cluster boundaries.
 * Therefore only some methods work correctly with grapheme cluster boundaries.
 */
public final class StringFunctions
{
    public static final String OVERLAY_FUNCTION_NAME = "$overlay";
    public static final String SPACE_TRIMMED_LENGTH_FUNCTION_NAME = "$space_trimmed_length";

    private static final byte[] ASCII_IDENTITY = new byte[128];

    static {
        for (int i = 0; i < ASCII_IDENTITY.length; i++) {
            ASCII_IDENTITY[i] = (byte) i;
        }
    }

    private StringFunctions() {}

    @Description("Convert Unicode code point to a string")
    @ScalarFunction
    @SqlType("varchar(1)")
    public static Slice chr(@SqlType(StandardTypes.BIGINT) long codepoint)
    {
        try {
            return SliceUtf8.codePointToUtf8(Ints.saturatedCast(codepoint));
        }
        catch (InvalidCodePointException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Not a valid Unicode code point: " + codepoint, e);
        }
    }

    @Description("Returns Unicode code point of a single character string")
    @ScalarFunction("codepoint")
    @SqlType(StandardTypes.INTEGER)
    public static long codepoint(@SqlType("varchar(1)") Slice slice)
    {
        checkCondition(countCodePoints(slice) == 1, INVALID_FUNCTION_ARGUMENT, "Input string must be a single character string");

        return getCodePointAt(slice, 0);
    }

    @ColumnarScalar
    @ScalarFunction("length")
    @LiteralParameters("x")
    @SqlType(StandardTypes.BIGINT)
    public static Block lengthColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column)
    {
        return LengthBlockProjection.codePointLength(selectedPositions, column);
    }

    @Description("Count of code points of the given string")
    @ScalarFunction(neverFails = true)
    @LiteralParameters("x")
    @SqlType(StandardTypes.BIGINT)
    public static long length(@SqlType("varchar(x)") Slice slice)
    {
        return countCodePoints(slice);
    }

    @ScalarFunction("length")
    @LiteralParameters("x")
    @SqlType(StandardTypes.BIGINT)
    public static long length(
            @BlockPosition @SqlType(value = "varchar(x)", nativeContainerType = Slice.class) VariableWidthBlock block,
            @BlockIndex int position)
    {
        return countCodePoints(block.getRawSlice(), block.getRawSliceOffset(position), block.getSliceLength(position));
    }

    @Description("Count of code points of the given string")
    @ScalarFunction(value = "length", neverFails = true)
    @LiteralParameters("x")
    @SqlType(StandardTypes.BIGINT)
    public static long charLength(@LiteralParameter("x") int x, @SqlType("char(x)") Slice slice)
    {
        return x;
    }

    @Description("Returns length of a character string without trailing spaces")
    @ScalarFunction(value = SPACE_TRIMMED_LENGTH_FUNCTION_NAME, hidden = true, neverFails = true)
    @SqlType(StandardTypes.BIGINT)
    public static long spaceTrimmedLength(@SqlType("varchar") Slice slice)
    {
        return countCodePoints(slice, 0, byteCountWithoutTrailingSpace(slice, 0, slice.length()));
    }

    @ColumnarScalar
    @ScalarFunction("replace")
    @LiteralParameters({"x", "y"})
    @SqlType("varchar(x)")
    public static Block replaceColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column, @SqlType("varchar(y)") Block search)
    {
        return ReplaceBlockProjection.project(selectedPositions, column, search, null);
    }

    @ColumnarScalar
    @ScalarFunction("replace")
    @LiteralParameters({"x", "y", "z", "u"})
    @Constraint(variable = "u", expression = "min(2147483647, x + z * (x + 1))")
    @SqlType("varchar(u)")
    public static Block replaceColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column, @SqlType("varchar(y)") Block search, @SqlType("varchar(z)") Block replace)
    {
        return ReplaceBlockProjection.project(selectedPositions, column, search, replace);
    }

    @Description("Greedily removes occurrences of a pattern in a string")
    @ScalarFunction(neverFails = true)
    @LiteralParameters({"x", "y"})
    @SqlType("varchar(x)")
    public static Slice replace(@SqlType("varchar(x)") Slice str, @SqlType("varchar(y)") Slice search)
    {
        return replace(str, search, Slices.EMPTY_SLICE);
    }

    @Description("Greedily replaces occurrences of a pattern with a string")
    @ScalarFunction(neverFails = true)
    @LiteralParameters({"x", "y", "z", "u"})
    @Constraint(variable = "u", expression = "min(2147483647, x + z * (x + 1))")
    @SqlType("varchar(u)")
    public static Slice replace(@SqlType("varchar(x)") Slice str, @SqlType("varchar(y)") Slice search, @SqlType("varchar(z)") Slice replace)
    {
        // Empty search?
        if (search.length() == 0) {
            // With empty `search` we insert `replace` in front of every character and the end
            Slice buffer = Slices.allocate((countCodePoints(str) + 1) * replace.length() + str.length());
            // Always start with replace
            buffer.setBytes(0, replace);
            int indexBuffer = replace.length();
            // After every code point insert `replace`
            int index = 0;
            while (index < str.length()) {
                int codePointLength = lengthOfCodePointSafe(str, index);
                // Append current code point
                buffer.setBytes(indexBuffer, str, index, codePointLength);
                indexBuffer += codePointLength;
                // Append `replace`
                buffer.setBytes(indexBuffer, replace);
                indexBuffer += replace.length();
                // Advance pointer to current code point
                index += codePointLength;
            }

            return buffer;
        }
        // Allocate a reasonable buffer
        Slice buffer = Slices.allocate(str.length());

        int index = 0;
        int indexBuffer = 0;
        while (index < str.length()) {
            int matchIndex = str.indexOf(search, index);
            // Found a match?
            if (matchIndex < 0) {
                // No match found so copy the rest of string
                int bytesToCopy = str.length() - index;
                buffer = Slices.ensureSize(buffer, indexBuffer + bytesToCopy);
                buffer.setBytes(indexBuffer, str, index, bytesToCopy);
                indexBuffer += bytesToCopy;

                break;
            }

            int bytesToCopy = matchIndex - index;
            buffer = Slices.ensureSize(buffer, indexBuffer + bytesToCopy + replace.length());
            // Non empty match?
            if (bytesToCopy > 0) {
                buffer.setBytes(indexBuffer, str, index, bytesToCopy);
                indexBuffer += bytesToCopy;
            }
            // Non empty replace?
            if (replace.length() > 0) {
                buffer.setBytes(indexBuffer, replace);
                indexBuffer += replace.length();
            }
            // Continue searching after match
            index = matchIndex + search.length();
        }

        return buffer.slice(0, indexBuffer);
    }

    @ColumnarScalar
    @ScalarFunction("reverse")
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Block reverseColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column)
    {
        return ReverseBlockProjection.reverseVarchar(selectedPositions, column);
    }

    @Description("Reverse all code points in a given string")
    @ScalarFunction(neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice reverse(@SqlType("varchar(x)") Slice slice)
    {
        return SliceUtf8.reverse(slice);
    }

    @Description("Reverse all code points in a given string")
    @ScalarFunction(value = "reverse", neverFails = true)
    @LiteralParameters("x")
    @SqlType("char(x)")
    public static Slice charReverse(@LiteralParameter("x") int x, @SqlType("char(x)") Slice slice)
    {
        return trimTrailingSpaces(SliceUtf8.reverse(padSpaces(slice, x)));
    }

    @Description("Returns index of first occurrence of a substring (or 0 if not found)")
    @ScalarFunction(value = "strpos", neverFails = true)
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.BIGINT)
    public static long stringPosition(@SqlType("varchar(x)") Slice string, @SqlType("varchar(y)") Slice substring)
    {
        return stringPosition(string, 0, string.length(), substring, 1);
    }

    @ScalarFunction("strpos")
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.BIGINT)
    public static long stringPosition(
            @BlockPosition @SqlType(value = "varchar(x)", nativeContainerType = Slice.class) VariableWidthBlock stringBlock,
            @BlockIndex int position,
            @SqlType("varchar(y)") Slice substring)
    {
        return stringPosition(stringBlock.getRawSlice(), stringBlock.getRawSliceOffset(position), stringBlock.getSliceLength(position), substring, 1);
    }

    @Description("Returns index of n-th occurrence of a substring (or 0 if not found)")
    @ScalarFunction(value = "strpos", neverFails = false /* for instance==0 */)
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.BIGINT)
    public static long stringPosition(@SqlType("varchar(x)") Slice string, @SqlType("varchar(y)") Slice substring, @SqlType(StandardTypes.BIGINT) long instance)
    {
        return stringPosition(string, 0, string.length(), substring, instance);
    }

    @ScalarFunction("strpos")
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.BIGINT)
    public static long stringPosition(
            @BlockPosition @SqlType(value = "varchar(x)", nativeContainerType = Slice.class) VariableWidthBlock stringBlock,
            @BlockIndex int position,
            @SqlType("varchar(y)") Slice substring,
            @SqlType(StandardTypes.BIGINT) long instance)
    {
        return stringPosition(stringBlock.getRawSlice(), stringBlock.getRawSliceOffset(position), stringBlock.getSliceLength(position), substring, instance);
    }

    private static long stringPosition(Slice string, int stringOffset, int stringLength, Slice substring, long instance)
    {
        if (instance == 0) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "'instance' must be a positive or negative number.");
        }
        int substringLength = substring.length();
        if (substringLength == 0) {
            return 1;
        }
        if (substringLength > stringLength) {
            return 0;
        }

        if (instance < 0) {
            // Negate, clamping Long.MIN_VALUE, whose negation overflows. No string has Long.MAX_VALUE
            // occurrences of a substring, so the clamp does not change the result.
            long instanceFromEnd = -max(instance, -Long.MAX_VALUE);
            return stringPositionFromEnd(string, stringOffset, stringLength, substring, instanceFromEnd);
        }
        return stringPositionFromStart(string, stringOffset, stringLength, substring, instance);
    }

    private static long stringPositionFromStart(Slice string, int stringOffset, int stringLength, Slice substring, long instance)
    {
        int stringEnd = stringOffset + stringLength;
        int foundInstances = 0;
        int searchStart = stringOffset;
        while (true) {
            int index = string.indexOf(substring, searchStart, stringEnd - searchStart);
            if (index < 0) {
                return 0;
            }
            foundInstances++;
            if (foundInstances == instance) {
                return countCodePoints(string, stringOffset, index - stringOffset) + 1;
            }
            searchStart = index + 1;
        }
    }

    private static long stringPositionFromEnd(Slice string, int stringOffset, int stringLength, Slice substring, long instance)
    {
        // Slice.lastIndexOf has no range-bounded overload; bound the row slice to keep word-at-a-time search without scanning past the row
        Slice searchSlice = stringOffset == 0 && stringLength == string.length()
                ? string
                : string.slice(stringOffset, stringLength);
        int foundInstances = 0;
        int index = stringLength;
        do {
            // step backwards through string
            index = searchSlice.lastIndexOf(substring, index - 1);
            if (index < 0) {
                return 0;
            }
            foundInstances++;
        }
        while (foundInstances < instance);

        return countCodePoints(searchSlice, 0, index) + 1;
    }

    @ColumnarScalar
    @ScalarFunction(value = "substring", alias = "substr")
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Block substringColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column, @SqlType(StandardTypes.BIGINT) Block start)
    {
        return SubstringBlockProjection.project(selectedPositions, column, start, null);
    }

    @ColumnarScalar
    @ScalarFunction(value = "substring", alias = "substr")
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Block substringColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column, @SqlType(StandardTypes.BIGINT) Block start, @SqlType(StandardTypes.BIGINT) Block length)
    {
        return SubstringBlockProjection.project(selectedPositions, column, start, length);
    }

    @Description("Suffix starting at given index")
    @ScalarFunction(alias = "substr", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice substring(@SqlType("varchar(x)") Slice utf8, @SqlType(StandardTypes.BIGINT) long start)
    {
        if ((start == 0) || utf8.length() == 0) {
            return Slices.EMPTY_SLICE;
        }

        int startCodePoint = Ints.saturatedCast(start);

        if (startCodePoint > 0) {
            int indexStart = offsetOfCodePoint(utf8, startCodePoint - 1);
            if (indexStart < 0) {
                // before beginning of string
                return Slices.EMPTY_SLICE;
            }
            int indexEnd = utf8.length();

            return utf8.slice(indexStart, indexEnd - indexStart);
        }

        // negative start is relative to end of string
        int codePoints = countCodePoints(utf8);
        startCodePoint += codePoints;

        // before beginning of string
        if (startCodePoint < 0) {
            return Slices.EMPTY_SLICE;
        }

        int indexStart = offsetOfCodePoint(utf8, startCodePoint);
        int indexEnd = utf8.length();

        return utf8.slice(indexStart, indexEnd - indexStart);
    }

    @Description("Suffix starting at given index")
    @ScalarFunction(value = "substring", alias = "substr", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice charSubstring(@LiteralParameter("x") int x, @SqlType("char(x)") Slice utf8, @SqlType(StandardTypes.BIGINT) long start)
    {
        return substring(padSpaces(utf8, x), start);
    }

    @Description("Substring of given length starting at an index")
    @ScalarFunction(alias = "substr", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice substring(@SqlType("varchar(x)") Slice utf8, @SqlType(StandardTypes.BIGINT) long start, @SqlType(StandardTypes.BIGINT) long length)
    {
        if (start == 0 || (length <= 0) || (utf8.length() == 0)) {
            return Slices.EMPTY_SLICE;
        }

        int startCodePoint = Ints.saturatedCast(start);
        int lengthCodePoints = Ints.saturatedCast(length);

        if (startCodePoint > 0) {
            int indexStart = offsetOfCodePoint(utf8, startCodePoint - 1);
            if (indexStart < 0) {
                // before beginning of string
                return Slices.EMPTY_SLICE;
            }
            int indexEnd = offsetOfCodePoint(utf8, indexStart, lengthCodePoints);
            if (indexEnd < 0) {
                // after end of string
                indexEnd = utf8.length();
            }

            return utf8.slice(indexStart, indexEnd - indexStart);
        }

        // negative start is relative to end of string
        int codePoints = countCodePoints(utf8);
        startCodePoint += codePoints;

        // before beginning of string
        if (startCodePoint < 0) {
            return Slices.EMPTY_SLICE;
        }

        int indexStart = offsetOfCodePoint(utf8, startCodePoint);
        int indexEnd;
        if ((long) startCodePoint + lengthCodePoints < codePoints) {
            indexEnd = offsetOfCodePoint(utf8, indexStart, lengthCodePoints);
        }
        else {
            indexEnd = utf8.length();
        }

        return utf8.slice(indexStart, indexEnd - indexStart);
    }

    @Description("Substring of given length starting at an index")
    @ScalarFunction(value = "substring", alias = "substr", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice charSubstr(@LiteralParameter("x") int x, @SqlType("char(x)") Slice utf8, @SqlType(StandardTypes.BIGINT) long start, @SqlType(StandardTypes.BIGINT) long length)
    {
        return substring(padSpaces(utf8, x), start, length);
    }

    @ColumnarScalar
    @ScalarFunction(value = OVERLAY_FUNCTION_NAME, hidden = true)
    @LiteralParameters({"x", "y", "u"})
    @Constraint(variable = "u", expression = "min(2147483647, x + y)")
    @SqlType("varchar(u)")
    public static Block overlayColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block source, @SqlType("varchar(y)") Block replacement, @SqlType(StandardTypes.BIGINT) Block start)
    {
        return OverlayBlockProjection.project(selectedPositions, source, replacement, start, null);
    }

    @ColumnarScalar
    @ScalarFunction(value = OVERLAY_FUNCTION_NAME, hidden = true)
    @LiteralParameters({"x", "y", "u"})
    @Constraint(variable = "u", expression = "min(2147483647, x + y)")
    @SqlType("varchar(u)")
    public static Block overlayColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block source, @SqlType("varchar(y)") Block replacement, @SqlType(StandardTypes.BIGINT) Block start, @SqlType(StandardTypes.BIGINT) Block length)
    {
        return OverlayBlockProjection.project(selectedPositions, source, replacement, start, length);
    }

    @ScalarFunction(value = OVERLAY_FUNCTION_NAME, hidden = true)
    @LiteralParameters({"x", "y", "u"})
    @Constraint(variable = "u", expression = "min(2147483647, x + y)")
    @SqlType("varchar(u)")
    public static Slice overlay(@SqlType("varchar(x)") Slice source, @SqlType("varchar(y)") Slice replacement, @SqlType(StandardTypes.BIGINT) long start)
    {
        return overlay(source, replacement, start, countCodePoints(replacement));
    }

    @ScalarFunction(value = OVERLAY_FUNCTION_NAME, hidden = true)
    @LiteralParameters({"x", "y", "u"})
    @Constraint(variable = "u", expression = "min(2147483647, x + y)")
    @SqlType("varchar(u)")
    public static Slice overlay(@SqlType("varchar(x)") Slice source, @SqlType("varchar(y)") Slice replacement, @SqlType(StandardTypes.BIGINT) long start, @SqlType(StandardTypes.BIGINT) long length)
    {
        validateOverlayStart(start);

        // Positions are 1-based; reuse substring() so out-of-range positions are clamped consistently with it. A non-positive
        // length removes nothing, so the replacement is inserted at start (matching PostgreSQL).
        Slice prefix = substring(source, 1, start - 1);
        Slice suffix = substring(source, saturatedAdd(start, max(0, length)));

        Slice result = Slices.allocate(prefix.length() + replacement.length() + suffix.length());
        result.setBytes(0, prefix);
        result.setBytes(prefix.length(), replacement);
        result.setBytes(prefix.length() + replacement.length(), suffix);
        return result;
    }

    static void validateOverlayStart(long start)
    {
        // SQL OVERLAY is defined as: SUBSTRING(source FROM 1 FOR start - 1) || replacement || SUBSTRING(source FROM start + length).
        // The prefix SUBSTRING(source FROM 1 FOR start - 1) ends at position E = start, and the standard raises a substring error
        // when E < S (here S = 1), i.e. when start < 1. Reject that case rather than silently clamping it to a valid position.
        checkCondition(start >= 1, INVALID_FUNCTION_ARGUMENT, "OVERLAY start position must be greater than 0, got: %s", start);
    }

    @ColumnarScalar
    @ScalarFunction("split")
    @LiteralParameters({"x", "y"})
    @SqlType("array(varchar(x))")
    public static Block splitColumnar(
            @TypeParameter("array(varchar(x))") Type returnType,
            SelectedPositions selectedPositions,
            @SqlType("varchar(x)") Block column,
            @SqlType("varchar(y)") Block delimiter)
    {
        return SplitBlockProjection.project(returnType, selectedPositions, column, delimiter, null);
    }

    @ColumnarScalar
    @ScalarFunction("split")
    @LiteralParameters({"x", "y"})
    @SqlType("array(varchar(x))")
    public static Block splitColumnar(
            @TypeParameter("array(varchar(x))") Type returnType,
            SelectedPositions selectedPositions,
            @SqlType("varchar(x)") Block column,
            @SqlType("varchar(y)") Block delimiter,
            @SqlType(StandardTypes.BIGINT) Block limit)
    {
        return SplitBlockProjection.project(returnType, selectedPositions, column, delimiter, limit);
    }

    @ScalarFunction
    @LiteralParameters({"x", "y"})
    @SqlType("array(varchar(x))")
    public static Block split(@SqlType("varchar(x)") Slice string, @SqlType("varchar(y)") Slice delimiter)
    {
        return split(string, delimiter, string.length() + 1);
    }

    @ScalarFunction
    @LiteralParameters({"x", "y"})
    @SqlType("array(varchar(x))")
    public static Block split(@SqlType("varchar(x)") Slice string, @SqlType("varchar(y)") Slice delimiter, @SqlType(StandardTypes.BIGINT) long limit)
    {
        validateSplitArguments(limit, delimiter);
        int expectedEntries = 1;
        int index = 0;
        while (expectedEntries < limit && index < string.length()) {
            int splitIndex = string.indexOf(delimiter, index);
            if (splitIndex < 0) {
                break;
            }
            expectedEntries++;
            index = splitIndex + delimiter.length();
        }

        int expectedBytes = string.length() - (expectedEntries - 1) * delimiter.length();
        BlockBuilder parts = new VariableWidthBlockBuilder(null, expectedEntries, expectedBytes);
        index = 0;
        for (int part = 1; part < expectedEntries; part++) {
            int splitIndex = string.indexOf(delimiter, index);
            VARCHAR.writeSlice(parts, string, index, splitIndex - index);
            index = splitIndex + delimiter.length();
        }
        // The last part includes any remaining delimiters when the limit is reached.
        VARCHAR.writeSlice(parts, string, index, string.length() - index);
        return parts.build();
    }

    static void validateSplitArguments(long limit, Slice delimiter)
    {
        checkCondition(limit > 0, INVALID_FUNCTION_ARGUMENT, "Limit must be positive");
        checkCondition(limit <= Integer.MAX_VALUE, INVALID_FUNCTION_ARGUMENT, "Limit is too large");
        checkCondition(delimiter.length() > 0, INVALID_FUNCTION_ARGUMENT, "The delimiter may not be the empty string");
    }

    @ColumnarScalar
    @ScalarFunction("split_part")
    @LiteralParameters({"x", "y"})
    @SqlType("varchar(x)")
    public static Block splitPartColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column, @SqlType("varchar(y)") Block delimiter, @SqlType(StandardTypes.BIGINT) Block index)
    {
        return SplitPartBlockProjection.project(selectedPositions, column, delimiter, index);
    }

    @SqlNullable
    @Description("Splits a string by a delimiter and returns the specified field (counting from one)")
    @ScalarFunction
    @LiteralParameters({"x", "y"})
    @SqlType("varchar(x)")
    public static Slice splitPart(@SqlType("varchar(x)") Slice string, @SqlType("varchar(y)") Slice delimiter, @SqlType(StandardTypes.BIGINT) long index)
    {
        checkCondition(index > 0, INVALID_FUNCTION_ARGUMENT, "Index must be greater than zero");
        // Empty delimiter? Then every character will be a split
        if (delimiter.length() == 0) {
            if (index > string.length()) {
                // the byte length is an upper bound on the code point count, so this also keeps toIntExact below in range
                return null;
            }
            int startCodePoint = toIntExact(index);

            int indexStart = offsetOfCodePoint(string, startCodePoint - 1);
            if (indexStart < 0) {
                // index too big
                return null;
            }
            int length = lengthOfCodePoint(string, indexStart);
            if (indexStart + length > string.length()) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid UTF-8 encoding");
            }
            return string.slice(indexStart, length);
        }

        int matchCount = 0;

        int previousIndex = 0;
        while (previousIndex < string.length()) {
            int matchIndex = string.indexOf(delimiter, previousIndex);
            // No match
            if (matchIndex < 0) {
                break;
            }
            // Reached the requested part?
            if (++matchCount == index) {
                return string.slice(previousIndex, matchIndex - previousIndex);
            }
            // Continue searching after the delimiter
            previousIndex = matchIndex + delimiter.length();
        }

        if (matchCount == index - 1) {
            // returns last section of the split
            return string.slice(previousIndex, string.length() - previousIndex);
        }

        // index is too big, null is returned
        return null;
    }

    @ColumnarScalar
    @ScalarFunction("ltrim")
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Block leftTrimColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column)
    {
        return TrimBlockProjection.project(selectedPositions, column, Trim.LEFT);
    }

    @Description("Removes whitespace from the beginning of a string")
    @ScalarFunction(value = "ltrim", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice leftTrim(@SqlType("varchar(x)") Slice slice)
    {
        return SliceUtf8.leftTrim(slice);
    }

    // TODO remove once legacy_varchar_to_char_coercion is gone https://github.com/trinodb/trino/issues/31297
    @Description("Removes whitespace from the beginning of a string")
    @ScalarFunction(value = "ltrim", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice charLeftTrim(@SqlType("char(x)") Slice slice)
    {
        return SliceUtf8.leftTrim(slice);
    }

    @ColumnarScalar
    @ScalarFunction("rtrim")
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Block rightTrimColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column)
    {
        return TrimBlockProjection.project(selectedPositions, column, Trim.RIGHT);
    }

    @Description("Removes whitespace from the end of a string")
    @ScalarFunction(value = "rtrim", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice rightTrim(@SqlType("varchar(x)") Slice slice)
    {
        return SliceUtf8.rightTrim(slice);
    }

    // TODO remove once legacy_varchar_to_char_coercion is gone https://github.com/trinodb/trino/issues/31297
    @Description("Removes whitespace from the end of a string")
    @ScalarFunction(value = "rtrim", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice charRightTrim(@SqlType("char(x)") Slice slice)
    {
        return rightTrim(slice);
    }

    @ColumnarScalar
    @ScalarFunction("trim")
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Block trimColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column)
    {
        return TrimBlockProjection.project(selectedPositions, column, Trim.BOTH);
    }

    @Description("Removes whitespace from the beginning and end of a string")
    @ScalarFunction(neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice trim(@SqlType("varchar(x)") Slice slice)
    {
        return SliceUtf8.trim(slice);
    }

    // TODO remove once legacy_varchar_to_char_coercion is gone https://github.com/trinodb/trino/issues/31297
    @Description("Removes whitespace from the beginning and end of a string")
    @ScalarFunction(value = "trim", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice charTrim(@SqlType("char(x)") Slice slice)
    {
        return trim(slice);
    }

    @ColumnarScalar
    @ScalarFunction("ltrim")
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Block leftTrimColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column, @SqlType(CodePointsType.NAME) Block codePointsToTrim)
    {
        return TrimBlockProjection.project(selectedPositions, column, codePointsToTrim, Trim.LEFT);
    }

    @Description("Remove the longest string containing only given characters from the beginning of a string")
    @ScalarFunction(value = "ltrim", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice leftTrim(@SqlType("varchar(x)") Slice slice, @SqlType(CodePointsType.NAME) CodePoints codePointsToTrim)
    {
        return SliceUtf8.leftTrim(slice, codePointsToTrim.codePoints());
    }

    // TODO remove once legacy_varchar_to_char_coercion is gone https://github.com/trinodb/trino/issues/31297
    @Description("Remove the longest string containing only given characters from the beginning of a string")
    @ScalarFunction(value = "ltrim", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice charLeftTrim(@SqlType("char(x)") Slice slice, @SqlType(CodePointsType.NAME) CodePoints codePointsToTrim)
    {
        return leftTrim(slice, codePointsToTrim);
    }

    @ColumnarScalar
    @ScalarFunction("rtrim")
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Block rightTrimColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column, @SqlType(CodePointsType.NAME) Block codePointsToTrim)
    {
        return TrimBlockProjection.project(selectedPositions, column, codePointsToTrim, Trim.RIGHT);
    }

    @Description("Remove the longest string containing only given characters from the end of a string")
    @ScalarFunction(value = "rtrim", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice rightTrim(@SqlType("varchar(x)") Slice slice, @SqlType(CodePointsType.NAME) CodePoints codePointsToTrim)
    {
        return SliceUtf8.rightTrim(slice, codePointsToTrim.codePoints());
    }

    // TODO remove once legacy_varchar_to_char_coercion is gone https://github.com/trinodb/trino/issues/31297
    @Description("Remove the longest string containing only given characters from the end of a string")
    @ScalarFunction(value = "rtrim", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice charRightTrim(@SqlType("char(x)") Slice slice, @SqlType(CodePointsType.NAME) CodePoints codePointsToTrim)
    {
        return rightTrim(slice, codePointsToTrim);
    }

    @ColumnarScalar
    @ScalarFunction("trim")
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Block trimColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column, @SqlType(CodePointsType.NAME) Block codePointsToTrim)
    {
        return TrimBlockProjection.project(selectedPositions, column, codePointsToTrim, Trim.BOTH);
    }

    @Description("Remove the longest string containing only given characters from the beginning and end of a string")
    @ScalarFunction(value = "trim", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice trim(@SqlType("varchar(x)") Slice slice, @SqlType(CodePointsType.NAME) CodePoints codePointsToTrim)
    {
        return SliceUtf8.trim(slice, codePointsToTrim.codePoints());
    }

    // TODO remove once legacy_varchar_to_char_coercion is gone https://github.com/trinodb/trino/issues/31297
    @Description("Remove the longest string containing only given characters from the beginning and end of a string")
    @ScalarFunction(value = "trim", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice charTrim(@SqlType("char(x)") Slice slice, @SqlType(CodePointsType.NAME) CodePoints codePointsToTrim)
    {
        return trim(slice, codePointsToTrim);
    }

    @ScalarOperator(OperatorType.CAST)
    @LiteralParameters("x")
    @SqlType(CodePointsType.NAME)
    public static CodePoints castVarcharToCodePoints(@SqlType("varchar(x)") Slice slice)
    {
        return new CodePoints(castToCodePoints(slice));
    }

    @ScalarOperator(OperatorType.CAST)
    @SqlType(CodePointsType.NAME)
    @LiteralParameters("x")
    public static CodePoints castCharToCodePoints(@LiteralParameter("x") int x, @SqlType("char(x)") Slice slice)
    {
        return new CodePoints(castToCodePoints(padSpaces(slice, x)));
    }

    static int[] castToCodePoints(Slice slice)
    {
        int[] codePoints = new int[safeCountCodePoints(slice)];
        int position = 0;
        for (int index = 0; index < codePoints.length; index++) {
            codePoints[index] = getCodePointAt(slice, position);
            position += lengthOfCodePoint(slice, position);
        }
        return codePoints;
    }

    private static int safeCountCodePoints(Slice slice)
    {
        int codePoints = 0;
        for (int position = 0; position < slice.length(); ) {
            int codePoint = tryGetCodePointAt(slice, position);
            if (codePoint < 0) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid UTF-8 encoding in characters: " + slice.toStringUtf8());
            }
            position += lengthOfCodePoint(codePoint);
            codePoints++;
        }
        return codePoints;
    }

    @ColumnarScalar
    @ScalarFunction("lower")
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Block lowerColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column)
    {
        return CaseConversionBlockProjection.toLowerCase(selectedPositions, column);
    }

    @Description("Converts the string to lower case")
    @ScalarFunction(neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice lower(@SqlType("varchar(x)") Slice slice)
    {
        return toLowerCase(slice);
    }

    @Description("Converts the string to lower case")
    @ScalarFunction(value = "lower", neverFails = true)
    @LiteralParameters("x")
    @SqlType("char(x)")
    public static Slice charLower(@SqlType("char(x)") Slice slice)
    {
        return lower(slice);
    }

    @ColumnarScalar
    @ScalarFunction("upper")
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Block upperColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column)
    {
        return CaseConversionBlockProjection.toUpperCase(selectedPositions, column);
    }

    @Description("Converts the string to upper case")
    @ScalarFunction(neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice upper(@SqlType("varchar(x)") Slice slice)
    {
        return toUpperCase(slice);
    }

    @Description("Converts the string to upper case")
    @ScalarFunction(value = "upper", neverFails = true)
    @LiteralParameters("x")
    @SqlType("char(x)")
    public static Slice charUpper(@SqlType("char(x)") Slice slice)
    {
        return upper(slice);
    }

    @ColumnarScalar
    @ScalarFunction("title_case")
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Block titleCaseColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column)
    {
        return CaseConversionBlockProjection.toTitleCase(selectedPositions, column);
    }

    @Description("Converts the string to title case")
    @ScalarFunction(value = "title_case", neverFails = true)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice titleCase(@SqlType("varchar(x)") Slice utf8)
    {
        return SliceUtf8.toTitleCase(utf8);
    }

    @Description("Converts the string to title case")
    @ScalarFunction(value = "title_case", neverFails = true)
    @LiteralParameters("x")
    @SqlType("char(x)")
    public static Slice charTitleCase(@SqlType("char(x)") Slice utf8)
    {
        return SliceUtf8.toTitleCase(utf8);
    }

    private static Slice pad(Slice text, long targetLength, Slice padString, int paddingOffset)
    {
        validatePadArguments(targetLength, padString);

        int textLength = countCodePoints(text);
        int resultLength = (int) targetLength;

        // if our target length is the same as our string then return our string
        if (textLength == resultLength) {
            return text;
        }

        // if our string is bigger than requested then truncate
        if (textLength > resultLength) {
            return SliceUtf8.substring(text, 0, resultLength);
        }

        // number of bytes in each code point
        int padStringLength = countCodePoints(padString);
        int[] padStringCounts = new int[padStringLength];
        for (int i = 0; i < padStringLength; ++i) {
            padStringCounts[i] = lengthOfCodePointSafe(padString, offsetOfCodePoint(padString, i));
        }

        // preallocate the result
        int bufferSize = text.length();
        for (int i = 0; i < resultLength - textLength; ++i) {
            bufferSize += padStringCounts[i % padStringLength];
        }

        Slice buffer = Slices.allocate(bufferSize);

        // fill in the existing string
        int countBytes = bufferSize - text.length();
        int startPointOfExistingText = (paddingOffset + countBytes) % bufferSize;
        buffer.setBytes(startPointOfExistingText, text);

        // assign the pad string while there's enough space for it
        int byteIndex = paddingOffset;
        for (int i = 0; i < countBytes / padString.length(); ++i) {
            buffer.setBytes(byteIndex, padString);
            byteIndex += padString.length();
        }

        // handle the tail: at most we assign padStringLength - 1 code points
        buffer.setBytes(byteIndex, padString.getBytes(0, paddingOffset + countBytes - byteIndex));
        return buffer;
    }

    @Description("Pads a string on the left")
    @ScalarFunction("lpad")
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.VARCHAR)
    public static Slice leftPad(@LiteralParameter("x") int x, @SqlType("char(x)") Slice text, @SqlType(StandardTypes.BIGINT) long targetLength, @SqlType("varchar(y)") Slice padString)
    {
        text = padSpaces(text, x);
        return leftPad(text, targetLength, padString);
    }

    static void validatePadArguments(long targetLength, Slice padString)
    {
        checkCondition(
                0 <= targetLength && targetLength <= Integer.MAX_VALUE,
                INVALID_FUNCTION_ARGUMENT,
                "Target length must be in the range [0.." + Integer.MAX_VALUE + "]");
        checkCondition(padString.length() > 0, INVALID_FUNCTION_ARGUMENT, "Padding string must not be empty");
    }

    @ColumnarScalar
    @ScalarFunction("lpad")
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.VARCHAR)
    public static Block leftPadColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block text, @SqlType(StandardTypes.BIGINT) Block targetLength, @SqlType("varchar(y)") Block padString)
    {
        return PadBlockProjection.lpadVarchar(selectedPositions, text, targetLength, padString);
    }

    @Description("Pads a string on the left")
    @ScalarFunction("lpad")
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.VARCHAR)
    public static Slice leftPad(@SqlType("varchar(x)") Slice text, @SqlType(StandardTypes.BIGINT) long targetLength, @SqlType("varchar(y)") Slice padString)
    {
        return pad(text, targetLength, padString, 0);
    }

    @ColumnarScalar
    @ScalarFunction("rpad")
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.VARCHAR)
    public static Block rightPadColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block text, @SqlType(StandardTypes.BIGINT) Block targetLength, @SqlType("varchar(y)") Block padString)
    {
        return PadBlockProjection.rpadVarchar(selectedPositions, text, targetLength, padString);
    }

    @Description("Pads a string on the right")
    @ScalarFunction("rpad")
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.VARCHAR)
    public static Slice rightPad(@SqlType("varchar(x)") Slice text, @SqlType(StandardTypes.BIGINT) long targetLength, @SqlType("varchar(y)") Slice padString)
    {
        return pad(text, targetLength, padString, text.length());
    }

    @Description("Computes Levenshtein distance between two strings")
    @ScalarFunction
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.BIGINT)
    public static long levenshteinDistance(@SqlType("varchar(x)") Slice left, @SqlType("varchar(y)") Slice right)
    {
        int[] leftCodePoints = castToCodePoints(left);
        int[] rightCodePoints = castToCodePoints(right);

        if (leftCodePoints.length < rightCodePoints.length) {
            int[] tempCodePoints = leftCodePoints;
            leftCodePoints = rightCodePoints;
            rightCodePoints = tempCodePoints;
        }

        if (rightCodePoints.length == 0) {
            return leftCodePoints.length;
        }

        checkCondition(
                (leftCodePoints.length * (rightCodePoints.length - 1)) <= 1_000_000,
                INVALID_FUNCTION_ARGUMENT,
                "The combined inputs for Levenshtein distance are too large");

        int[] distances = new int[rightCodePoints.length];
        for (int i = 0; i < rightCodePoints.length; i++) {
            distances[i] = i + 1;
        }

        for (int i = 0; i < leftCodePoints.length; i++) {
            int leftUpDistance = distances[0];
            if (leftCodePoints[i] == rightCodePoints[0]) {
                distances[0] = i;
            }
            else {
                distances[0] = Math.min(i, distances[0]) + 1;
            }
            for (int j = 1; j < rightCodePoints.length; j++) {
                int leftUpDistanceNext = distances[j];
                if (leftCodePoints[i] == rightCodePoints[j]) {
                    distances[j] = leftUpDistance;
                }
                else {
                    distances[j] = Math.min(distances[j - 1], Math.min(leftUpDistance, distances[j])) + 1;
                }
                leftUpDistance = leftUpDistanceNext;
            }
        }

        return distances[rightCodePoints.length - 1];
    }

    @Description("Computes Hamming distance between two strings")
    @ScalarFunction
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.BIGINT)
    public static long hammingDistance(@SqlType("varchar(x)") Slice left, @SqlType("varchar(y)") Slice right)
    {
        int distance = 0;
        int leftPosition = 0;
        int rightPosition = 0;
        while (leftPosition < left.length() && rightPosition < right.length()) {
            int codePointLeft = tryGetCodePointAt(left, leftPosition);
            int codePointRight = tryGetCodePointAt(right, rightPosition);

            // if both code points are invalid, we do not care if they are equal
            // the following code treats them as equal if they happen to be of the same length
            if (codePointLeft != codePointRight) {
                distance++;
            }

            // a valid code point is non-negative (NUL is the valid code point 0); an invalid sequence is encoded as a negative length
            leftPosition += codePointLeft >= 0 ? lengthOfCodePoint(codePointLeft) : -codePointLeft;
            rightPosition += codePointRight >= 0 ? lengthOfCodePoint(codePointRight) : -codePointRight;
        }

        checkCondition(
                leftPosition == left.length() && rightPosition == right.length(),
                INVALID_FUNCTION_ARGUMENT,
                "The input strings to hamming_distance function must have the same length");

        return distance;
    }

    @ColumnarScalar
    @ScalarFunction("normalize")
    @LiteralParameters("x")
    @SqlType(StandardTypes.VARCHAR)
    public static Block normalizeColumnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column, @SqlType(StandardTypes.VARCHAR) Block form)
    {
        return NormalizeBlockProjection.project(selectedPositions, column, form);
    }

    @Description("Transforms the string to normalized form")
    @ScalarFunction
    @LiteralParameters("x")
    @SqlType(StandardTypes.VARCHAR)
    public static Slice normalize(@SqlType("varchar(x)") Slice slice, @SqlType(StandardTypes.VARCHAR) Slice form)
    {
        return normalize(slice, parseNormalizationForm(form));
    }

    static Normalizer.Form parseNormalizationForm(Slice form)
    {
        try {
            return Normalizer.Form.valueOf(form.toStringUtf8());
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Normalization form must be one of [NFD, NFC, NFKD, NFKC]");
        }
    }

    private static Slice normalize(Slice slice, Normalizer.Form form)
    {
        return utf8Slice(Normalizer.normalize(slice.toStringUtf8(), form));
    }

    @ScalarFunction("normalize")
    @PartialEvaluation(neverFails = true)
    public record ConstantNormalize(Normalizer.Form form)
    {
        public ConstantNormalize(@ConstantArgument(1) Slice form)
        {
            this(parseNormalizationForm(form));
        }

        @LiteralParameters("x")
        @SqlType(StandardTypes.VARCHAR)
        public Slice normalize(@SqlType("varchar(x)") Slice slice)
        {
            return StringFunctions.normalize(slice, form);
        }
    }

    @ColumnarScalar
    @ScalarFunction("from_utf8")
    @SqlType(StandardTypes.VARCHAR)
    public static Block fromUtf8Columnar(SelectedPositions selectedPositions, @SqlType(StandardTypes.VARBINARY) Block column)
    {
        return FromUtf8BlockProjection.project(selectedPositions, column);
    }

    @ColumnarScalar
    @ScalarFunction("from_utf8")
    @LiteralParameters("x")
    @SqlType(StandardTypes.VARCHAR)
    public static Block fromUtf8Columnar(SelectedPositions selectedPositions, @SqlType(StandardTypes.VARBINARY) Block column, @SqlType("varchar(x)") Block replacementCharacter)
    {
        return FromUtf8BlockProjection.projectWithStringReplacement(selectedPositions, column, replacementCharacter);
    }

    @ColumnarScalar
    @ScalarFunction("from_utf8")
    @SqlType(StandardTypes.VARCHAR)
    public static Block fromUtf8CodePointColumnar(SelectedPositions selectedPositions, @SqlType(StandardTypes.VARBINARY) Block column, @SqlType(StandardTypes.BIGINT) Block replacementCodePoint)
    {
        return FromUtf8BlockProjection.projectWithCodePointReplacement(selectedPositions, column, replacementCodePoint);
    }

    @Description("Decodes the UTF-8 encoded string")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.VARCHAR)
    public static Slice fromUtf8(@SqlType(StandardTypes.VARBINARY) Slice slice)
    {
        return SliceUtf8.fixInvalidUtf8(slice);
    }

    @Description("Decodes the UTF-8 encoded string")
    @ScalarFunction
    @LiteralParameters("x")
    @SqlType(StandardTypes.VARCHAR)
    public static Slice fromUtf8(@SqlType(StandardTypes.VARBINARY) Slice slice, @SqlType("varchar(x)") Slice replacementCharacter)
    {
        return SliceUtf8.fixInvalidUtf8(slice, parseFromUtf8StringReplacement(replacementCharacter));
    }

    static OptionalInt parseFromUtf8StringReplacement(Slice replacementCharacter)
    {
        int count = countCodePoints(replacementCharacter);
        if (count > 1) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Replacement character string must empty or a single character");
        }
        if (count == 1) {
            try {
                return OptionalInt.of(getCodePointAt(replacementCharacter, 0));
            }
            catch (InvalidUtf8Exception e) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid replacement character");
            }
        }
        return OptionalInt.empty();
    }

    @ScalarFunction("from_utf8")
    @PartialEvaluation(neverFails = true)
    public record ConstantFromUtf8WithReplacement(OptionalInt replacementCodePoint)
    {
        public ConstantFromUtf8WithReplacement(@ConstantArgument(1) Slice replacementCharacter)
        {
            this(parseFromUtf8StringReplacement(replacementCharacter));
        }

        @SqlType(StandardTypes.VARCHAR)
        public Slice fromUtf8(@SqlType(StandardTypes.VARBINARY) Slice slice)
        {
            return SliceUtf8.fixInvalidUtf8(slice, replacementCodePoint);
        }
    }

    @Description("Decodes the UTF-8 encoded string")
    @ScalarFunction
    @SqlType(StandardTypes.VARCHAR)
    public static Slice fromUtf8(@SqlType(StandardTypes.VARBINARY) Slice slice, @SqlType(StandardTypes.BIGINT) long replacementCodePoint)
    {
        return SliceUtf8.fixInvalidUtf8(slice, parseFromUtf8CodePointReplacement(replacementCodePoint));
    }

    static OptionalInt parseFromUtf8CodePointReplacement(long replacementCodePoint)
    {
        if (replacementCodePoint < 0 || replacementCodePoint > MAX_CODE_POINT || Character.getType((int) replacementCodePoint) == SURROGATE) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid replacement character");
        }
        return OptionalInt.of((int) replacementCodePoint);
    }

    @ScalarFunction("from_utf8")
    @PartialEvaluation(neverFails = true)
    public record ConstantFromUtf8WithCodePoint(OptionalInt replacementCodePoint)
    {
        public ConstantFromUtf8WithCodePoint(@ConstantArgument(1) long replacementCodePoint)
        {
            this(parseFromUtf8CodePointReplacement(replacementCodePoint));
        }

        @SqlType(StandardTypes.VARCHAR)
        public Slice fromUtf8(@SqlType(StandardTypes.VARBINARY) Slice slice)
        {
            return SliceUtf8.fixInvalidUtf8(slice, replacementCodePoint);
        }
    }

    @ColumnarScalar
    @ScalarFunction("to_utf8")
    @LiteralParameters("x")
    @SqlType(StandardTypes.VARBINARY)
    public static Block toUtf8Columnar(SelectedPositions selectedPositions, @SqlType("varchar(x)") Block column)
    {
        return selectedPositions.select(column);
    }

    @Description("Encodes the string to UTF-8")
    @ScalarFunction(neverFails = true)
    @LiteralParameters("x")
    @SqlType(StandardTypes.VARBINARY)
    public static Slice toUtf8(@SqlType("varchar(x)") Slice slice)
    {
        return slice;
    }

    @Description("Encodes the string to UTF-8")
    @ScalarFunction(neverFails = true)
    @LiteralParameters("x")
    @SqlType(StandardTypes.VARBINARY)
    public static Slice toUtf8(@LiteralParameter("x") int x, @SqlType("char(x)") Slice slice)
    {
        return Chars.padSpaces(slice, x);
    }

    @Description("Concatenates given character strings")
    // Given CHAR type max length, if the result type is valid, allocation cannot fail.
    @ScalarFunction(neverFails = true)
    @LiteralParameters({"x", "y", "u"})
    @Constraint(variable = "u", expression = "x + y")
    @SqlType("char(u)")
    public static Slice concat(@LiteralParameter("x") int x, @SqlType("char(x)") Slice left, @SqlType("char(y)") Slice right)
    {
        int rightLength = right.length();
        if (rightLength == 0) {
            return left;
        }

        Slice paddedLeft = padSpaces(left, x);
        int leftLength = paddedLeft.length();

        Slice result = Slices.allocate(leftLength + rightLength);
        result.setBytes(0, paddedLeft);
        result.setBytes(leftLength, right);

        return result;
    }

    @Description("Determine whether source starts with prefix or not")
    @ScalarFunction(neverFails = true)
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean startsWith(@SqlType("varchar(x)") Slice source, @SqlType("varchar(y)") Slice prefix)
    {
        return startsWith(source, 0, source.length(), prefix);
    }

    @ScalarFunction("starts_with")
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean startsWith(
            @BlockPosition @SqlType(value = "varchar(x)", nativeContainerType = Slice.class) VariableWidthBlock sourceBlock,
            @BlockIndex int position,
            @SqlType("varchar(y)") Slice prefix)
    {
        return startsWith(sourceBlock.getRawSlice(), sourceBlock.getRawSliceOffset(position), sourceBlock.getSliceLength(position), prefix);
    }

    private static boolean startsWith(Slice source, int sourceOffset, int sourceLength, Slice prefix)
    {
        int prefixLength = prefix.length();
        return sourceLength >= prefixLength && source.equals(sourceOffset, prefixLength, prefix, 0, prefixLength);
    }

    @Description("Determine whether source ends with suffix or not")
    @ScalarFunction(neverFails = true)
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean endsWith(@SqlType("varchar(x)") Slice source, @SqlType("varchar(y)") Slice suffix)
    {
        return endsWith(source, 0, source.length(), suffix);
    }

    @ScalarFunction("ends_with")
    @LiteralParameters({"x", "y"})
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean endsWith(
            @BlockPosition @SqlType(value = "varchar(x)", nativeContainerType = Slice.class) VariableWidthBlock sourceBlock,
            @BlockIndex int position,
            @SqlType("varchar(y)") Slice suffix)
    {
        return endsWith(sourceBlock.getRawSlice(), sourceBlock.getRawSliceOffset(position), sourceBlock.getSliceLength(position), suffix);
    }

    private static boolean endsWith(Slice source, int sourceOffset, int sourceLength, Slice suffix)
    {
        int suffixLength = suffix.length();
        return sourceLength >= suffixLength && source.equals(sourceOffset + sourceLength - suffixLength, suffixLength, suffix, 0, suffixLength);
    }

    @ColumnarScalar
    @ScalarFunction("translate")
    @LiteralParameters("x")
    @SqlType(StandardTypes.VARCHAR)
    public static Block translateColumnar(
            SelectedPositions selectedPositions,
            @SqlType("varchar(x)") Block source,
            @SqlType(StandardTypes.VARCHAR) Block from,
            @SqlType(StandardTypes.VARCHAR) Block to)
    {
        return TranslateBlockProjection.project(selectedPositions, source, from, to);
    }

    @Description("Translate characters from the source string based on original and translations strings")
    @ScalarFunction
    @LiteralParameters("x")
    @SqlType(StandardTypes.VARCHAR)
    public static Slice translate(@SqlType("varchar(x)") Slice source, @SqlType(StandardTypes.VARCHAR) Slice from, @SqlType(StandardTypes.VARCHAR) Slice to)
    {
        if (from.length() == 0) {
            return source;
        }
        if (isAscii(from) && isAscii(to) && isAscii(source)) {
            return translateAscii(source, asciiTranslationTable(from, to));
        }

        return translateWithMap(source, translationMap(from, to));
    }

    private static Int2IntOpenHashMap translationMap(Slice from, Slice to)
    {
        int[] fromCodePoints = castToCodePoints(from);
        int[] toCodePoints = castToCodePoints(to);

        Int2IntOpenHashMap map = new Int2IntOpenHashMap(fromCodePoints.length);
        map.defaultReturnValue(TRANSLATE_UNCHANGED);
        for (int index = 0; index < fromCodePoints.length; index++) {
            int fromCodePoint = fromCodePoints[index];
            map.putIfAbsent(fromCodePoint, index < toCodePoints.length ? toCodePoints[index] : TRANSLATE_DELETED);
        }
        return map;
    }

    static final int TRANSLATE_UNCHANGED = -2;
    static final int TRANSLATE_DELETED = -1;

    static Slice translateWithMap(Slice source, Int2IntOpenHashMap map)
    {
        return translateCodePoints(source, codePoint -> {
            int translatedCodePoint = map.get(codePoint);
            if (translatedCodePoint == TRANSLATE_UNCHANGED) {
                return codePoint;
            }
            return translatedCodePoint;
        });
    }

    private static Slice translateWithAsciiTable(Slice source, byte[] translations)
    {
        return translateCodePoints(source, codePoint -> codePoint < 128 ? translations[codePoint] : codePoint);
    }

    private static Slice translateCodePoints(Slice source, IntUnaryOperator translator)
    {
        int[] sourceCodePoints = castToCodePoints(source);
        int[] targetCodePoints = new int[sourceCodePoints.length];
        int targetPositions = 0;
        int targetBytes = 0;
        for (int codePoint : sourceCodePoints) {
            int translatedCodePoint = translator.applyAsInt(codePoint);
            if (translatedCodePoint == TRANSLATE_DELETED) {
                continue;
            }
            targetCodePoints[targetPositions++] = translatedCodePoint;
            targetBytes += lengthOfCodePoint(translatedCodePoint);
        }

        Slice target = Slices.allocate(targetBytes);
        int offset = 0;
        for (int index = 0; index < targetPositions; index++) {
            offset += setCodePointAt(targetCodePoints[index], target, offset);
        }

        return target;
    }

    private static byte[] asciiTranslationTable(Slice from, Slice to)
    {
        // the translation of each ASCII character, or -1 to delete it
        byte[] translations = ASCII_IDENTITY.clone();
        // go backwards, so that the first occurrence of a character in from wins
        for (int index = from.length() - 1; index >= 0; index--) {
            translations[from.getByte(index)] = index < to.length() ? to.getByte(index) : -1;
        }
        return translations;
    }

    private static Slice translateAscii(Slice source, byte[] translations)
    {
        byte[] sourceBytes = source.byteArray();
        int sourceOffset = source.byteArrayOffset();
        byte[] target = new byte[source.length()];
        int targetLength = 0;
        for (int index = 0; index < source.length(); index++) {
            byte translation = translations[sourceBytes[sourceOffset + index]];
            if (translation >= 0) {
                target[targetLength++] = translation;
            }
        }
        return Slices.wrappedBuffer(target, 0, targetLength);
    }

    @ScalarFunction("translate")
    @PartialEvaluation
    public static final class ConstantTranslate
    {
        @Nullable
        private final byte[] asciiTranslations;
        @Nullable
        private final Int2IntOpenHashMap map;

        public ConstantTranslate(@ConstantArgument(1) Slice from, @ConstantArgument(2) Slice to)
        {
            if (from.length() == 0) {
                this.asciiTranslations = null;
                this.map = null;
            }
            else if (isAscii(from) && isAscii(to)) {
                this.asciiTranslations = asciiTranslationTable(from, to);
                this.map = null;
            }
            else {
                this.asciiTranslations = null;
                this.map = translationMap(from, to);
            }
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(
                BoundSignature boundSignature,
                @ConstantArgument(1) Slice from,
                @ConstantArgument(2) Slice to)
        {
            if (from.length() == 0 && boundSignature.getArgumentType(0).equals(boundSignature.getReturnType())) {
                return Optional.of(new PartialEvaluationResult.Identity(0));
            }
            return Optional.empty();
        }

        @LiteralParameters("x")
        @SqlType(StandardTypes.VARCHAR)
        public Slice translate(@SqlType("varchar(x)") Slice source)
        {
            if (asciiTranslations != null) {
                if (isAscii(source)) {
                    return translateAscii(source, asciiTranslations);
                }
                return translateWithAsciiTable(source, asciiTranslations);
            }
            if (map != null) {
                return translateWithMap(source, map);
            }
            return source;
        }
    }

    @Description("Encodes a string into a Soundex value")
    @ScalarFunction
    @SqlType("varchar(4)")
    public static Slice soundex(@SqlType(StandardTypes.VARCHAR) Slice slice)
    {
        try {
            return Soundex.soundex(slice);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }
}
