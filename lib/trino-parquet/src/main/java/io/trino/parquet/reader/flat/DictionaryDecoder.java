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
package io.trino.parquet.reader.flat;

import io.airlift.slice.Slice;
import io.trino.parquet.DictionaryPage;
import io.trino.parquet.reader.SimpleSliceInputStream;
import io.trino.parquet.reader.decoders.RleBitPackingHybridDecoder;
import io.trino.parquet.reader.decoders.ValueDecoder;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariableWidthBlock;
import jakarta.annotation.Nullable;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.spi.block.Bitmap.countTransitions;
import static io.trino.spi.block.Bitmap.getBits;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Arrays.fill;
import static java.util.Objects.requireNonNull;

public final class DictionaryDecoder<T>
        implements ValueDecoder<T>
{
    // Benchmarking shows copying value by value is faster once a validity word contains this many short runs
    private static final int SCATTERED_TRANSITION_THRESHOLD = 8;
    private static final int MIN_IDS_BUFFER_SIZE = 1024;
    // Reads of nested columns can have any number of values, so the array of a larger read is not retained
    private static final int MAX_IDS_BUFFER_SIZE = 16 * 1024;

    private final T dictionary;
    private final ColumnAdapter<T> columnAdapter;
    private final int dictionarySize;
    private final boolean isNonNull;
    private final boolean vectorizedDecodingEnabled;
    private final long retainedSizeInBytes;

    private ValueDecoder<int[]> dictionaryIdsReader;
    // Reused, because a new array for every read pushes the dictionary out of the CPU cache
    private int[] idsBuffer = new int[0];
    @Nullable
    private Block dictionaryBlock;

    public DictionaryDecoder(T dictionary, ColumnAdapter<T> columnAdapter, int dictionarySize, boolean isNonNull, boolean vectorizedDecodingEnabled)
    {
        this.columnAdapter = requireNonNull(columnAdapter, "columnAdapter is null");
        this.dictionary = requireNonNull(dictionary, "dictionary is null");
        this.dictionarySize = dictionarySize;
        this.isNonNull = isNonNull;
        this.vectorizedDecodingEnabled = vectorizedDecodingEnabled;
        this.retainedSizeInBytes = columnAdapter.getSizeInBytes(dictionary);
    }

    @Override
    public void init(SimpleSliceInputStream input)
    {
        int bitWidth = input.readByte();
        dictionaryIdsReader = new RleBitPackingHybridDecoder(bitWidth, vectorizedDecodingEnabled);
        dictionaryIdsReader.init(input);
    }

    @Override
    public void read(T values, int offset, int length)
    {
        columnAdapter.decodeDictionaryIds(values, offset, length, readIds(length), 0, dictionary);
    }

    /// Reads the non-null values to the positions that are set in the validity bitmap, which uses the
    /// [io.trino.spi.block.Bitmap] encoding.
    public void readNullable(T values, long[] valueIsValid, int offset, int nonNullCount, int length)
    {
        columnAdapter.decodeNullableDictionaryIds(values, valueIsValid, offset, nonNullCount, length, readIds(nonNullCount), dictionary);
    }

    @Override
    public void skip(int n)
    {
        dictionaryIdsReader.skip(n);
    }

    public long getRetainedSizeInBytes()
    {
        return retainedSizeInBytes + sizeOf(idsBuffer);
    }

    /// Returns the part of [#getRetainedSizeInBytes()] held in arrays that the block's values also reference.
    /// Only a dictionary block already created can share its arrays. Data is counted only when the dictionary
    /// block holds it as a whole non-empty array, since a dictionary read in place views a larger array.
    public long getSharedSizeInBytes(Block block)
    {
        if (!(dictionaryBlock instanceof VariableWidthBlock dictionaryValues) || !(block.getUnderlyingValueBlock() instanceof VariableWidthBlock values)) {
            return 0;
        }
        long sharedSize = 0;
        if (values.getRawOffsets() == dictionaryValues.getRawOffsets()) {
            sharedSize += sizeOf(dictionaryValues.getRawOffsets());
        }
        Slice data = dictionaryValues.getRawSlice();
        if (data.length() > 0 && data.isCompact() && values.getRawSlice().byteArray() == data.byteArray()) {
            sharedSize += sizeOf(data.byteArray());
        }
        return sharedSize;
    }

    public void readDictionaryIds(int[] ids, int offset, int length)
    {
        dictionaryIdsReader.read(ids, offset, length);
    }

    /// Reads the ids of the non-null values to the positions that are set in the validity bitmap, which uses the
    /// [io.trino.spi.block.Bitmap] encoding. Null positions get the dictionary size, which is the id of null in the
    /// dictionary block.
    public void readNullableDictionaryIds(int[] ids, long[] valueIsValid, int offset, int nonNullCount, int length)
    {
        int[] nonNullIds = readIds(nonNullCount);
        int nullId = dictionarySize;
        int nonNullIdsOffset = 0;
        int endOffset = offset + length;
        while (offset < endOffset) {
            int bitsInWord = min(Long.SIZE, endOffset - offset);
            long validBits = getBits(valueIsValid, 0, offset, bitsInWord);
            if (validBits == 0) {
                fill(ids, offset, offset + bitsInWord, nullId);
                offset += bitsInWord;
                continue;
            }
            int validCount = Long.bitCount(validBits);
            if (validCount == bitsInWord) {
                System.arraycopy(nonNullIds, nonNullIdsOffset, ids, offset, bitsInWord);
            }
            else if (countTransitions(validBits, bitsInWord) >= SCATTERED_TRANSITION_THRESHOLD) {
                fill(ids, offset, offset + bitsInWord, nullId);
                for (int i = 0; i < validCount; i++) {
                    ids[offset + Long.numberOfTrailingZeros(validBits)] = nonNullIds[nonNullIdsOffset + i];
                    validBits &= validBits - 1;
                }
            }
            else {
                placeIdRuns(nonNullIds, nonNullIdsOffset, ids, offset, bitsInWord, validBits, nullId);
            }
            nonNullIdsOffset += validCount;
            offset += bitsInWord;
        }
        checkArgument(nonNullIdsOffset == nonNullCount, "Validity bitmap has %s non-null values, but nonNullCount is %s", nonNullIdsOffset, nonNullCount);
    }

    private static void placeIdRuns(int[] nonNullIds, int nonNullIdsOffset, int[] ids, int offset, int length, long validBits, int nullId)
    {
        int endOffset = offset + length;
        while (offset < endOffset) {
            int nullCount = min(Long.numberOfTrailingZeros(validBits), endOffset - offset);
            if (nullCount == 1) {
                // Avoid Arrays.fill overhead for a single null
                ids[offset] = nullId;
            }
            else if (nullCount > 0) {
                fill(ids, offset, offset + nullCount, nullId);
            }
            offset += nullCount;
            if (offset == endOffset) {
                break;
            }
            validBits >>>= nullCount;

            int validCount = Long.numberOfTrailingZeros(~validBits);
            if (validCount == 1) {
                // Avoid System.arraycopy overhead for a single value
                ids[offset] = nonNullIds[nonNullIdsOffset];
            }
            else {
                System.arraycopy(nonNullIds, nonNullIdsOffset, ids, offset, validCount);
            }
            nonNullIdsOffset += validCount;
            offset += validCount;
            validBits >>>= validCount;
        }
    }

    public Block getDictionaryBlock()
    {
        if (dictionaryBlock == null) {
            if (isNonNull) {
                dictionaryBlock = columnAdapter.createNonNullBlock(dictionary);
            }
            else {
                dictionaryBlock = columnAdapter.createNullableDictionaryBlock(dictionary, dictionarySize);
            }
        }
        // Avoid creation of new Block objects for dictionary, since the engine currently
        // uses identity equality to test if dictionaries are the same
        return dictionaryBlock;
    }

    public int getDictionarySize()
    {
        return dictionarySize;
    }

    /// Returns an array that starts with the next `length` ids. The next read overwrites it.
    private int[] readIds(int length)
    {
        int[] ids = idsBuffer;
        if (ids.length < length) {
            ids = new int[max(length, MIN_IDS_BUFFER_SIZE)];
            if (ids.length <= MAX_IDS_BUFFER_SIZE) {
                idsBuffer = ids;
            }
        }
        dictionaryIdsReader.read(ids, 0, length);
        return ids;
    }

    public interface DictionaryDecoderProvider<T>
    {
        DictionaryDecoder<T> create(DictionaryPage dictionaryPage, boolean isNonNull);
    }

    public static <BufferType> DictionaryDecoder<BufferType> getDictionaryDecoder(
            DictionaryPage dictionaryPage,
            ColumnAdapter<BufferType> columnAdapter,
            ValueDecoder<BufferType> plainValuesDecoder,
            boolean isNonNull,
            boolean vectorizedDecodingEnabled)
    {
        int size = dictionaryPage.getDictionarySize();
        // Extra value is added to the end of the dictionary for nullable columns because
        // parquet dictionary page does not include null but Trino DictionaryBlock's dictionary does
        BufferType dictionary = columnAdapter.createBuffer(size + (isNonNull ? 0 : 1));
        plainValuesDecoder.init(new SimpleSliceInputStream(dictionaryPage.getSlice()));
        plainValuesDecoder.read(dictionary, 0, size);
        return new DictionaryDecoder<>(dictionary, columnAdapter, size, isNonNull, vectorizedDecodingEnabled);
    }
}
