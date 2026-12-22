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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.operator.FlatSortRowLayout.SHORT_STRING_MAX_LENGTH;
import static io.trino.operator.FlatSortRowLayout.isByteString;
import static io.trino.operator.FlatSortRowLayout.stringLength;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static java.util.Objects.requireNonNull;

/**
 * Plans the 96-bit key segments of a sort specification. Segment 0 is encoded for every row at ingest; a later
 * segment is encoded only for the entries of a bucket whose keys are equal in the segment before it.
 * <ul>
 * <li>A prefix segment packs sort keys left to right. Each key gets a null indicator bit (0 for null with
 * NULLS FIRST, 1 for null with NULLS LAST, value bits 0 for null) and up to its declared sort key prefix bits
 * of the ascending prefix, inverted for DESC. Packing continues past a key only if its prefix is exact and all of its
 * bits fit; a key that did not fit starts the next segment, and a key whose prefix is not exact is followed by a
 * comparator segment.</li>
 * <li>A string segment covers one VARCHAR or VARBINARY key: a null indicator bit, {@link #STRING_SEGMENT_BYTES}
 * data bytes (zero padded) and the 4-bit length of the data left, clamped to {@link #STRING_CONTINUES}, with the
 * data and the length inverted for DESC. A clamped length of {@link #STRING_CONTINUES} continues with a segment of
 * the next data bytes of the same string. A string that ends within a segment has zero padding and a smaller length
 * than the strings it is a prefix of, so it sorts before them.</li>
 * <li>A comparator segment orders an equal bucket by comparing rows with the type comparison operators from a key
 * onward, for keys without a sort key prefix and after keys whose prefix is not exact.</li>
 * </ul>
 * Instances are immutable and shared by every buffer of a sort specification.
 */
final class FlatSortKeyLayout
{
    static final int KEY_BITS = 96;
    static final int STRING_SEGMENT_BYTES = 11;
    // the clamped length of a string segment whose string continues past the segment's data bytes
    static final int STRING_CONTINUES = 12;

    private static final VarHandle LONG_BE_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, BIG_ENDIAN);
    private static final long STRING_NULL_INDICATOR = 1L << 63;
    // below the last bit of the first 8 data bytes, word1 of a string segment holds the tail, the data bytes after
    // the first 8, and then the clamped length
    private static final int STRING_TAIL_BYTES = STRING_SEGMENT_BYTES - Long.BYTES;
    private static final int STRING_TAIL_BITS = STRING_TAIL_BYTES * Byte.SIZE;
    private static final long STRING_TAIL_MASK = (1L << STRING_TAIL_BITS) - 1;
    private static final int STRING_TAIL_SHIFT = Long.SIZE - 1 - STRING_TAIL_BITS;
    private static final int STRING_LENGTH_BITS = 4;
    private static final int STRING_LENGTH_MASK = (1 << STRING_LENGTH_BITS) - 1;
    private static final int STRING_LENGTH_SHIFT = STRING_TAIL_SHIFT - STRING_LENGTH_BITS;

    enum KeyKind
    {
        PREFIX,
        STRING,
        COMPARATOR,
    }

    record SortKey(int channel, Type type, SortOrder sortOrder, KeyKind kind, int prefixBits, boolean prefixExact)
    {
        SortKey
        {
            requireNonNull(type, "type is null");
            requireNonNull(sortOrder, "sortOrder is null");
            requireNonNull(kind, "kind is null");
        }
    }

    private final List<SortKey> keys;
    private final List<KeySegment> startSegments;
    private final List<KeySegment> comparatorSegments;

    FlatSortKeyLayout(List<Type> types, List<Integer> sortChannels, List<SortOrder> sortOrders, TypeOperators typeOperators)
    {
        checkArgument(sortChannels.size() == sortOrders.size(), "sortChannels and sortOrders differ in size: %s and %s", sortChannels.size(), sortOrders.size());
        ImmutableList.Builder<SortKey> keys = ImmutableList.builder();
        for (int key = 0; key < sortChannels.size(); key++) {
            int channel = sortChannels.get(key);
            Type type = types.get(channel);
            SortOrder sortOrder = sortOrders.get(key);
            keys.add(switch (keyKind(type, typeOperators)) {
                case PREFIX -> new SortKey(channel, type, sortOrder, KeyKind.PREFIX, typeOperators.getSortKeyPrefixBits(type), typeOperators.isSortKeyPrefixExact(type));
                case STRING -> new SortKey(channel, type, sortOrder, KeyKind.STRING, 0, true);
                case COMPARATOR -> new SortKey(channel, type, sortOrder, KeyKind.COMPARATOR, 0, false);
            });
        }
        this.keys = keys.build();
        ImmutableList.Builder<KeySegment> comparatorSegments = ImmutableList.builder();
        for (int key = 0; key < this.keys.size(); key++) {
            comparatorSegments.add(KeySegment.comparator(key));
        }
        this.comparatorSegments = comparatorSegments.build();
        ImmutableList.Builder<KeySegment> startSegments = ImmutableList.builder();
        for (int key = 0; key < this.keys.size(); key++) {
            startSegments.add(planSegment(key));
        }
        this.startSegments = startSegments.build();
    }

    private static KeyKind keyKind(Type type, TypeOperators typeOperators)
    {
        // a string key is stored in a string slot, which its string segments are encoded from
        if (isByteString(type)) {
            return KeyKind.STRING;
        }
        if (typeOperators.isSortKeyPrefixSupported(type)) {
            return KeyKind.PREFIX;
        }
        return KeyKind.COMPARATOR;
    }

    public List<SortKey> keys()
    {
        return keys;
    }

    /**
     * The segment encoded at ingest, or empty when there are no sort keys.
     */
    public Optional<KeySegment> firstSegment()
    {
        if (keys.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(startSegments.getFirst());
    }

    /**
     * The segment that starts at each key; prefix segments among them are encoded from rows when a bucket is
     * extended.
     */
    public List<KeySegment> startSegments()
    {
        return startSegments;
    }

    /**
     * The segment that orders a bucket of entries whose keys are equal in {@code segment}, which is not the last, or
     * null when they are true ties. {@code word1} is that of any entry in the bucket; for a string segment, its clamped
     * length tells whether the next segment continues the same string.
     */
    public KeySegment next(KeySegment segment, long word1)
    {
        return switch (segment.kind()) {
            case PREFIX -> {
                if (segment.nextComparator()) {
                    yield comparatorSegments.get(segment.nextKey());
                }
                yield startSegment(segment.nextKey());
            }
            case STRING -> {
                if (decodeStringLength(segment, word1) == STRING_CONTINUES) {
                    SortKey sortKey = keys.get(segment.startKey());
                    yield KeySegment.string(segment.startKey(), sortKey.channel(), segment.stringByteOffset() + STRING_SEGMENT_BYTES, sortKey.sortOrder());
                }
                yield startSegment(segment.startKey() + 1);
            }
            case COMPARATOR -> throw new IllegalArgumentException("a comparator segment is the last segment");
        };
    }

    private KeySegment startSegment(int key)
    {
        if (key == keys.size()) {
            return null;
        }
        return startSegments.get(key);
    }

    private KeySegment planSegment(int startKey)
    {
        SortKey startSortKey = keys.get(startKey);
        return switch (startSortKey.kind()) {
            case PREFIX -> planPrefixSegment(startKey);
            case STRING -> KeySegment.string(startKey, startSortKey.channel(), 0, startSortKey.sortOrder());
            case COMPARATOR -> comparatorSegments.get(startKey);
        };
    }

    private KeySegment planPrefixSegment(int startKey)
    {
        List<KeyField> fields = new ArrayList<>();
        int position = 0;
        int key = startKey;
        while (key < keys.size()) {
            SortKey sortKey = keys.get(key);
            // a string or comparator key starts its own segment; a field needs a null bit and one value bit
            if (sortKey.kind() != KeyKind.PREFIX || position + 2 > KEY_BITS) {
                break;
            }
            int valueBits = min(sortKey.prefixBits(), KEY_BITS - position - 1);
            fields.add(KeyField.create(key, sortKey.channel(), sortKey.sortOrder(), position, valueBits));
            position += 1 + valueBits;
            if (valueBits < sortKey.prefixBits()) {
                // the next segment encodes this key again with all of its bits
                return KeySegment.prefixBeforeSegment(startKey, fields, key);
            }
            if (!sortKey.prefixExact()) {
                // equal prefixes of this key may still differ under the comparison operator
                return KeySegment.prefixBeforeComparator(startKey, fields, key);
            }
            key++;
        }
        if (key == keys.size()) {
            return KeySegment.lastPrefix(startKey, fields, key);
        }
        return KeySegment.prefixBeforeSegment(startKey, fields, key);
    }

    /**
     * ORs the string segment at {@code byteOffset} of the value {@code bytes[offset, offset + length)} into an entry
     * whose key bits are zero.
     */
    private static void encodeString(byte[] bytes, int offset, int length, int byteOffset, boolean descending, boolean nullsFirst, long[] chunk, int index)
    {
        int remaining = max(0, length - byteOffset);
        long data = loadBigEndian(bytes, offset + byteOffset, min(Long.BYTES, remaining));
        long tail = loadBigEndian(bytes, offset + byteOffset + Long.BYTES, min(STRING_TAIL_BYTES, max(0, remaining - Long.BYTES))) >>> (Long.SIZE - STRING_TAIL_BITS);
        long clampedLength = min(remaining, STRING_CONTINUES);
        if (descending) {
            data = ~data;
            tail = ~tail & STRING_TAIL_MASK;
            clampedLength = ~clampedLength & STRING_LENGTH_MASK;
        }
        long nonNullBit = 0;
        if (nullsFirst) {
            nonNullBit = STRING_NULL_INDICATOR;
        }
        // key bit 0: null indicator, bits 1-88: data bytes, bits 89-92: clamped length
        chunk[index] |= nonNullBit | (data >>> 1);
        chunk[index + 1] |= (data << 63) | (tail << STRING_TAIL_SHIFT) | (clampedLength << STRING_LENGTH_SHIFT);
    }

    /**
     * ORs the string segment at {@code byteOffset} of the string at {@code position} of {@code block} into an entry
     * whose key bits are zero.
     */
    @UsedByGeneratedCode
    static void encodeString(VariableWidthBlock block, int position, int byteOffset, boolean descending, boolean nullsFirst, long[] chunk, int index)
    {
        Slice raw = block.getRawSlice();
        int offset = raw.byteArrayOffset() + block.getRawSliceOffset(position);
        encodeString(raw.byteArray(), offset, block.getSliceLength(position), byteOffset, descending, nullsFirst, chunk, index);
    }

    /**
     * ORs the string segment at {@code byteOffset} of the string in the string slot at {@code slot} of {@code slab},
     * whose bytes, unless it is short, are at {@code variableOffset} of {@code variableChunk}, into an entry whose key
     * bits are zero.
     */
    static void encodeString(byte[] slab, int slot, byte[] variableChunk, int variableOffset, int byteOffset, boolean descending, boolean nullsFirst, long[] chunk, int index)
    {
        int length = stringLength(slab, slot);
        if (length <= SHORT_STRING_MAX_LENGTH) {
            encodeString(slab, slot + 1, length, byteOffset, descending, nullsFirst, chunk, index);
            return;
        }
        encodeString(variableChunk, variableOffset, length, byteOffset, descending, nullsFirst, chunk, index);
    }

    @UsedByGeneratedCode
    static void encodeNullString(boolean nullsFirst, long[] chunk, int index)
    {
        if (!nullsFirst) {
            chunk[index] |= STRING_NULL_INDICATOR;
        }
    }

    private static int decodeStringLength(KeySegment segment, long word1)
    {
        int clampedLength = (int) (word1 >>> STRING_LENGTH_SHIFT) & STRING_LENGTH_MASK;
        if (segment.stringDescending()) {
            clampedLength = ~clampedLength & STRING_LENGTH_MASK;
        }
        return clampedLength;
    }

    private static long loadBigEndian(byte[] bytes, int offset, int length)
    {
        if (length == Long.BYTES) {
            return (long) LONG_BE_HANDLE.get(bytes, offset);
        }
        long value = 0;
        for (int i = 0; i < length; i++) {
            value |= (bytes[offset + i] & 0xFFL) << (56 - 8 * i);
        }
        return value;
    }

    /**
     * ORs a key field for a non-null value with the ascending sort key {@code prefix} into an entry; the other
     * arguments are the field's constants.
     */
    @UsedByGeneratedCode
    static void encodeField(
            long[] chunk,
            int index,
            long prefix,
            long invert,
            int extractShift,
            long nonNullBits0,
            int leftShift0,
            int rightShift0,
            long mask0,
            long nonNullBits1,
            int shift1,
            long mask1)
    {
        long value = (prefix ^ invert) >>> extractShift;
        chunk[index] |= nonNullBits0 | (((value << leftShift0) >>> rightShift0) & mask0);
        chunk[index + 1] |= nonNullBits1 | ((value << shift1) & mask1);
    }

    @UsedByGeneratedCode
    static void encodeNullField(long[] chunk, int index, long nullBits0, long nullBits1)
    {
        chunk[index] |= nullBits0;
        chunk[index + 1] |= nullBits1;
    }

    /**
     * Orders a null against another value or null, for {@code nullsFirst} placement.
     */
    @UsedByGeneratedCode
    static int compareNulls(boolean leftNull, boolean rightNull, boolean nullsFirst)
    {
        if (leftNull == rightNull) {
            return 0;
        }
        if (leftNull == nullsFirst) {
            return -1;
        }
        return 1;
    }

    /**
     * One sort key's null indicator bit and {@code valueBits} high bits of its sort key prefix within a 96-bit key
     * segment, as the constants that encode them. Key bit {@code p} is bit {@code 63 - p} of {@code word0} for
     * {@code p < 64}, else bit {@code 127 - p} of {@code word1}. {@code unorderedFirst} is whether the sort key prefix
     * places unordered values (NaN) first.
     */
    record KeyField(
            int key,
            int channel,
            boolean unorderedFirst,
            long invert,
            int extractShift,
            long nonNullBits0,
            long nonNullBits1,
            long nullBits0,
            long nullBits1,
            int leftShift0,
            int rightShift0,
            long mask0,
            int shift1,
            long mask1)
    {
        static KeyField create(int key, int channel, SortOrder sortOrder, int nullBitPosition, int valueBits)
        {
            checkArgument(
                    valueBits >= 1 && valueBits <= Long.SIZE && nullBitPosition + valueBits < KEY_BITS,
                    "a field of %s value bits does not fit at key bit %s",
                    valueBits,
                    nullBitPosition);
            long invert = 0;
            if (!sortOrder.isAscending()) {
                invert = -1;
            }

            long nullBit0 = 0;
            long nullBit1 = 0;
            if (nullBitPosition < 64) {
                nullBit0 = 1L << (63 - nullBitPosition);
            }
            else {
                nullBit1 = 1L << (127 - nullBitPosition);
            }
            long nonNullBits0 = 0;
            long nonNullBits1 = 0;
            long nullBits0 = 0;
            long nullBits1 = 0;
            if (sortOrder.isNullsFirst()) {
                nonNullBits0 = nullBit0;
                nonNullBits1 = nullBit1;
            }
            else {
                nullBits0 = nullBit0;
                nullBits1 = nullBit1;
            }

            int first = nullBitPosition + 1;
            int last = first + valueBits - 1;
            int leftShift0 = 0;
            int rightShift0 = 0;
            long mask0 = -1;
            int shift1 = 127 - last;
            long mask1 = -1;
            if (last < 64) {
                leftShift0 = 63 - last;
                shift1 = 0;
                mask1 = 0;
            }
            else if (first < 64) {
                rightShift0 = last - 63;
            }
            else {
                mask0 = 0;
            }
            return new KeyField(
                    key,
                    channel,
                    sortOrder.isNullsFirst(),
                    invert,
                    Long.SIZE - valueBits,
                    nonNullBits0,
                    nonNullBits1,
                    nullBits0,
                    nullBits1,
                    leftShift0,
                    rightShift0,
                    mask0,
                    shift1,
                    mask1);
        }
    }

    /**
     * One 96-bit key segment.
     * <ul>
     * <li>{@code startKey}: the first key this segment orders: the key of a string segment, and the key a comparison
     * of rows for this segment starts at.</li>
     * <li>{@code fields}: for a prefix segment, its key fields.</li>
     * <li>{@code nextKey}: for a prefix segment, the first key the next segment encodes.</li>
     * <li>{@code nextComparator}: for a prefix segment, whether keys from {@code nextKey} on are ordered by the
     * comparison operators.</li>
     * <li>{@code last}: whether no segment can follow this one, so entries with equal keys in it are true ties.</li>
     * <li>{@code stringChannel}: for a string segment, the channel of its key.</li>
     * <li>{@code stringByteOffset}: for a string segment, the offset in the string of its first data byte.</li>
     * <li>{@code stringDescending}: for a string segment, whether its key sorts descending.</li>
     * <li>{@code stringNullsFirst}: for a string segment, whether its key sorts nulls first.</li>
     * </ul>
     */
    record KeySegment(
            KeyKind kind,
            int startKey,
            List<KeyField> fields,
            int nextKey,
            boolean nextComparator,
            boolean last,
            int stringChannel,
            int stringByteOffset,
            boolean stringDescending,
            boolean stringNullsFirst)
    {
        KeySegment
        {
            requireNonNull(kind, "kind is null");
            fields = ImmutableList.copyOf(fields);
        }

        /**
         * A prefix segment followed by the segment that starts at {@code nextKey}.
         */
        static KeySegment prefixBeforeSegment(int startKey, List<KeyField> fields, int nextKey)
        {
            return prefix(startKey, fields, nextKey, false, false);
        }

        /**
         * A prefix segment followed by the comparison of rows from {@code nextKey} on.
         */
        static KeySegment prefixBeforeComparator(int startKey, List<KeyField> fields, int nextKey)
        {
            return prefix(startKey, fields, nextKey, true, false);
        }

        /**
         * A prefix segment that encodes every key from {@code startKey} on, of the {@code keyCount} keys, so no segment
         * follows it.
         */
        static KeySegment lastPrefix(int startKey, List<KeyField> fields, int keyCount)
        {
            return prefix(startKey, fields, keyCount, false, true);
        }

        private static KeySegment prefix(int startKey, List<KeyField> fields, int nextKey, boolean nextComparator, boolean last)
        {
            return new KeySegment(KeyKind.PREFIX, startKey, fields, nextKey, nextComparator, last, -1, 0, false, false);
        }

        static KeySegment string(int key, int channel, int byteOffset, SortOrder sortOrder)
        {
            return new KeySegment(KeyKind.STRING, key, ImmutableList.of(), -1, false, false, channel, byteOffset, !sortOrder.isAscending(), sortOrder.isNullsFirst());
        }

        static KeySegment comparator(int key)
        {
            return new KeySegment(KeyKind.COMPARATOR, key, ImmutableList.of(), -1, false, true, -1, 0, false, false);
        }
    }
}
