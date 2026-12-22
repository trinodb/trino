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

import io.airlift.jcodings.specific.NonStrictUTF8Encoding;
import io.airlift.joni.Matcher;
import io.airlift.joni.Option;
import io.airlift.joni.Regex;
import io.airlift.joni.Region;
import io.airlift.joni.Syntax;
import io.airlift.joni.exception.ValueException;
import io.airlift.slice.ByteSet;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceOutput;
import io.airlift.slice.SliceUtf8;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BufferedArrayValueBuilder;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.sql.gen.lambda.UnaryFunctionInterface;

import java.nio.charset.StandardCharsets;

import static io.airlift.slice.SliceUtf8.lengthOfCodePointFromStartByte;
import static io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public final class JoniRegexp
        implements Regexp
{
    private static final ByteSet REPLACEMENT_SPECIAL_BYTES = ByteSet.of((byte) '$', (byte) '\\');

    private final Slice pattern;
    private final Regex regex;

    public static JoniRegexp compile(Slice pattern)
    {
        Regex regex;
        try {
            // When normal UTF8 encoding instead of non-strict UTF8 is used, joni can infinite loop when invalid UTF8 slice is supplied to it.
            regex = new Regex(pattern.getBytes(), 0, pattern.length(), Option.DEFAULT, NonStrictUTF8Encoding.INSTANCE, Syntax.Java);
        }
        catch (Exception e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
        return new JoniRegexp(pattern, regex);
    }

    public JoniRegexp(Slice pattern, Regex regex)
    {
        this.pattern = requireNonNull(pattern, "pattern is null");
        this.regex = requireNonNull(regex, "regex is null");
    }

    public Regex regex()
    {
        return regex;
    }

    @Override
    public boolean like(Slice source)
    {
        Matcher matcher = matcher(source);
        return search(matcher, source, 0) != -1;
    }

    @Override
    public boolean like(VariableWidthBlock block, int position)
    {
        Slice rawSlice = block.getRawSlice();
        int base = rawSlice.byteArrayOffset() + block.getRawSliceOffset(position);
        int end = base + block.getSliceLength(position);
        Matcher matcher = regex.matcher(rawSlice.byteArray(), base, end);
        return getSearchingOffset(matcher, base, end) != -1;
    }

    @Override
    public Slice replace(Slice source, Slice replacement)
    {
        Matcher matcher = matcher(source);
        if (search(matcher, source, 0) == -1) {
            return source;
        }

        SliceOutput sliceOutput = new DynamicSliceOutput(source.length() + replacement.length() * 5);
        boolean literalReplacement = replacement.indexOfAnyByte(REPLACEMENT_SPECIAL_BYTES) < 0;
        int lastEnd = 0;
        int nextStart; // nextStart is the same as lastEnd, unless the last match was zero-width. In such case, nextStart is lastEnd + 1.
        do {
            nextStart = getNextStart(source, matcher);
            sliceOutput.writeBytes(source, lastEnd, matcher.getBegin() - lastEnd);
            lastEnd = matcher.getEnd();
            if (literalReplacement) {
                sliceOutput.appendBytes(replacement);
            }
            else {
                appendReplacement(sliceOutput, source, regex, matcher.getEagerRegion(), replacement);
            }
        }
        while (search(matcher, source, nextStart) != -1);
        sliceOutput.writeBytes(source, lastEnd, source.length() - lastEnd);

        return sliceOutput.slice();
    }

    @Override
    public Slice replace(Slice source, UnaryFunctionInterface replacer, BufferedArrayValueBuilder arrayValueBuilder)
    {
        Matcher matcher = matcher(source);
        // If there is no match we can simply return the original source without doing copy.
        if (search(matcher, source, 0) == -1) {
            return source;
        }

        SliceOutput output = new DynamicSliceOutput(source.length());

        int groupCount = regex.numberOfCaptures();
        int appendPosition = 0;
        int nextStart;

        do {
            nextStart = getNextStart(source, matcher);

            // Append the un-matched part
            Slice unmatched = source.slice(appendPosition, matcher.getBegin() - appendPosition);
            appendPosition = matcher.getEnd();
            output.appendBytes(unmatched);

            // Append the capturing groups to the target block that will be passed to lambda
            Region matchedRegion = matcher.getEagerRegion();
            Block target = arrayValueBuilder.build(groupCount, elementBuilder -> {
                for (int i = 1; i <= groupCount; i++) {
                    // Add to the block builder if the matched region is not null. In Joni null is represented as [-1, -1]
                    if (matchedRegion.beg[i] >= 0 && matchedRegion.end[i] >= 0) {
                        VARCHAR.writeSlice(elementBuilder, source, matchedRegion.beg[i], matchedRegion.end[i] - matchedRegion.beg[i]);
                    }
                    else {
                        elementBuilder.appendNull();
                    }
                }
            });

            // Call the lambda function to replace the block, and append the result to output
            Slice replaced = (Slice) replacer.apply(target);
            if (replaced == null) {
                // replacing a substring with null (unknown) makes the entire string null
                return null;
            }
            output.appendBytes(replaced);
        }
        while (search(matcher, source, nextStart) != -1);
        // Append the last un-matched part
        output.writeBytes(source, appendPosition, source.length() - appendPosition);
        return output.slice();
    }

    @Override
    public Block extractAll(Slice source, long groupIndex)
    {
        Matcher matcher = matcher(source);
        validateGroup(groupIndex, matcher.getEagerRegion());
        BlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, 32);
        int group = toIntExact(groupIndex);

        int nextStart = 0;
        while (true) {
            if (search(matcher, source, nextStart) == -1) {
                break;
            }
            nextStart = getNextStart(source, matcher);
            Region region = matcher.getEagerRegion();
            int beg = region.beg[group];
            int end = region.end[group];
            if (beg == -1 || end == -1) {
                blockBuilder.appendNull();
            }
            else {
                Slice slice = source.slice(beg, end - beg);
                VARCHAR.writeSlice(blockBuilder, slice);
            }
        }
        return blockBuilder.build();
    }

    @Override
    public Slice extract(Slice source, long groupIndex)
    {
        Matcher matcher = matcher(source);
        validateGroup(groupIndex, matcher.getEagerRegion());
        int group = toIntExact(groupIndex);

        if (search(matcher, source, 0) == -1) {
            return null;
        }
        Region region = matcher.getEagerRegion();
        int beg = region.beg[group];
        int end = region.end[group];
        if (beg == -1) {
            // end == -1 must be true
            return null;
        }

        return source.slice(beg, end - beg);
    }

    @Override
    public Block split(Slice source)
    {
        Matcher matcher = matcher(source);
        BlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, 32);

        int lastEnd = 0;
        int nextStart = 0;
        while (true) {
            if (search(matcher, source, nextStart) == -1) {
                break;
            }
            nextStart = getNextStart(source, matcher);
            Slice slice = source.slice(lastEnd, matcher.getBegin() - lastEnd);
            lastEnd = matcher.getEnd();
            VARCHAR.writeSlice(blockBuilder, slice);
        }
        VARCHAR.writeSlice(blockBuilder, source.slice(lastEnd, source.length() - lastEnd));

        return blockBuilder.build();
    }

    @Override
    public long position(Slice source, long start, long occurrence)
    {
        // start position cannot be smaller than 1
        if (start < 1) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "start position cannot be smaller than 1");
        }
        // occurrence cannot be smaller than 1
        if (occurrence < 1) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "occurrence cannot be smaller than 1");
        }
        // returns -1 if start is greater than the length of source
        if (start > SliceUtf8.countCodePoints(source)) {
            return -1;
        }

        Matcher matcher = matcher(source);
        long count = 0;
        // convert char position to byte position
        // subtract 1 because codePointCount starts from zero
        int nextStart = SliceUtf8.offsetOfCodePoint(source, (int) start - 1);
        while (true) {
            // Check whether offset is negative, offset is -1 if no pattern was found
            if (search(matcher, source, nextStart) < 0) {
                return -1;
            }

            if (++count == occurrence) {
                // Plus 1 because position returned start from 1
                return SliceUtf8.countCodePoints(source, 0, matcher.getBegin()) + 1;
            }

            nextStart = getNextStart(source, matcher);
        }
    }

    @Override
    public long count(Slice source)
    {
        Matcher matcher = matcher(source);

        int count = 0;
        // Start from zero, implies the first byte
        int nextStart = 0;
        while (true) {
            // search returns `source.length` if `nextStart` equals `source.length - 1`.
            // It should return -1 if `nextStart` is greater than `source.length - 1`.
            if (search(matcher, source, nextStart) < 0) {
                break;
            }

            nextStart = getNextStart(source, matcher);
            count++;
        }

        return count;
    }

    // Compares pattern bytes only; instances created by compile() use fixed syntax and options.
    @Override
    public boolean equals(Object obj)
    {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        JoniRegexp other = (JoniRegexp) obj;
        return pattern.equals(other.pattern);
    }

    @Override
    public int hashCode()
    {
        return pattern.hashCode();
    }

    @Override
    public String toString()
    {
        return pattern.toStringUtf8();
    }

    private Matcher matcher(Slice source)
    {
        int base = source.byteArrayOffset();
        return regex.matcher(source.byteArray(), base, base + source.length());
    }

    /**
     * Searches from {@code at}, a position within the source.
     * <p>
     * Joni takes the search bounds as offsets into the array it was given, so they are shifted by
     * {@link Slice#byteArrayOffset}, while the positions it reports back, including the return value
     * here, are relative to the start of the source.
     */
    private static int search(Matcher matcher, Slice source, int at)
    {
        int base = source.byteArrayOffset();
        return getSearchingOffset(matcher, base + at, base + source.length());
    }

    private static int getNextStart(Slice source, Matcher matcher)
    {
        if (matcher.getEnd() == matcher.getBegin()) {
            if (matcher.getBegin() < source.length()) {
                return matcher.getEnd() + lengthOfCodePointFromStartByte(source.getByte(matcher.getBegin()));
            }
            // last match is empty and we matched end of source, move past the source length to terminate the loop
            return matcher.getEnd() + 1;
        }
        return matcher.getEnd();
    }

    private static void appendReplacement(SliceOutput result, Slice source, Regex pattern, Region region, Slice replacement)
    {
        // Handle the following items:
        // 1. ${name};
        // 2. $0, $1, $123 (group 123, if exists; or group 12, if exists; or group 1);
        // 3. \\, \$, \t (literal 't').
        // 4. Anything that doesn't starts with \ or $ is considered regular bytes

        int idx = 0;

        while (idx < replacement.length()) {
            int nextSpecial = replacement.indexOfAnyByte(REPLACEMENT_SPECIAL_BYTES, idx);
            if (nextSpecial < 0) {
                result.writeBytes(replacement, idx, replacement.length() - idx);
                return;
            }
            if (nextSpecial > idx) {
                result.writeBytes(replacement, idx, nextSpecial - idx);
                idx = nextSpecial;
            }
            byte nextByte = replacement.getByte(idx);
            if (nextByte == '$') {
                idx++;
                if (idx == replacement.length()) { // not using checkArgument because `.toStringUtf8` is expensive
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Illegal replacement sequence: " + replacement.toStringUtf8());
                }
                nextByte = replacement.getByte(idx);
                int backref;
                if (nextByte == '{') { // case 1 in the above comment
                    idx++;
                    int startCursor = idx;
                    while (idx < replacement.length()) {
                        nextByte = replacement.getByte(idx);
                        if (nextByte == '}') {
                            break;
                        }
                        idx++;
                    }
                    byte[] groupName = replacement.getBytes(startCursor, idx - startCursor);
                    try {
                        backref = pattern.nameToBackrefNumber(groupName, 0, groupName.length, region);
                    }
                    catch (ValueException e) {
                        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Illegal replacement sequence: unknown group { " + new String(groupName, StandardCharsets.UTF_8) + " }");
                    }
                    idx++;
                }
                else { // case 2 in the above comment
                    backref = nextByte - '0';
                    if (backref < 0 || backref > 9) { // not using checkArgument because `.toStringUtf8` is expensive
                        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Illegal replacement sequence: " + replacement.toStringUtf8());
                    }
                    if (region.numRegs <= backref) {
                        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Illegal replacement sequence: unknown group " + backref);
                    }
                    idx++;
                    while (idx < replacement.length()) { // Adaptive group number: find largest group num that is not greater than actual number of groups
                        int nextDigit = replacement.getByte(idx) - '0';
                        if (nextDigit < 0 || nextDigit > 9) {
                            break;
                        }
                        int newBackref = (backref * 10) + nextDigit;
                        if (region.numRegs <= newBackref) {
                            break;
                        }
                        backref = newBackref;
                        idx++;
                    }
                }
                int beg = region.beg[backref];
                int end = region.end[backref];
                if (beg != -1 && end != -1) { // the specific group doesn't exist in the current match, skip
                    result.appendBytes(source.slice(beg, end - beg));
                }
            }
            else { // case 3 in the above comment ('\\')
                idx++;
                if (idx == replacement.length()) { // not using checkArgument because `.toStringUtf8` is expensive
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Illegal replacement sequence: " + replacement.toStringUtf8());
                }
                result.appendByte(replacement.getByte(idx));
                idx++;
            }
        }
    }

    private static void validateGroup(long group, Region region)
    {
        if (group < 0) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Group cannot be negative");
        }
        if (group > region.numRegs - 1) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Pattern has %d groups. Cannot access group %d", region.numRegs - 1, group));
        }
    }

    private static int getSearchingOffset(Matcher matcher, int at, int range)
    {
        try {
            return matcher.searchInterruptible(at, range, Option.DEFAULT);
        }
        catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            throw new TrinoException(GENERIC_USER_ERROR, "" +
                    "Regular expression matching was interrupted, likely because it took too long. " +
                    "Regular expression in the worst case can have a catastrophic amount of backtracking and having exponential time complexity");
        }
    }
}
