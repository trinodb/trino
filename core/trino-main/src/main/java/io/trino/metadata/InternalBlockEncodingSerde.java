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
package io.trino.metadata;

import com.google.common.annotations.VisibleForTesting;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;
import io.trino.execution.buffer.PackedBlockEncodingSerde;
import io.trino.simd.BlockEncodingSimdSupport;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncoding;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeId;
import io.trino.spi.type.TypeManager;

import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;

import static io.airlift.slice.SizeOf.SIZE_OF_INT;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

public final class InternalBlockEncodingSerde
        implements BlockEncodingSerde
{
    public static final BlockEncodingSerde TESTING_BLOCK_ENCODING_SERDE = new InternalBlockEncodingSerde(new BlockEncodingManager(new BlockEncodingSimdSupport(true)), TESTING_TYPE_MANAGER);

    private static final int MAX_PACKED_NAME_LENGTH = 2 * Long.BYTES;

    private final Function<String, BlockEncoding> nameToEncoding; // for deserialization
    private final Function<Class<? extends Block>, BlockEncoding> blockToEncoding; // for serialization
    private final Function<Class<? extends Block>, BlockEncoding> blockToPackedEncoding; // for serialization of exchange pages
    private final Function<TypeId, Type> types;

    // caches avoid encoding or decoding the encoding name for every block
    private final ConcurrentMap<Class<? extends Block>, NamedBlockEncoding> encodingsByBlockClass = new ConcurrentHashMap<>();
    private volatile PackedName[] packedNames = new PackedName[0];

    @Inject
    public InternalBlockEncodingSerde(BlockEncodingManager blockEncodingManager, TypeManager typeManager)
    {
        this(blockEncodingManager::getBlockEncodingByName, blockEncodingManager::getBlockEncodingByBlockClass, blockEncodingManager::getPackedBlockEncodingByBlockClass, typeManager::getType);
    }

    @VisibleForTesting
    InternalBlockEncodingSerde(Function<String, BlockEncoding> nameToEncoding, Function<Class<? extends Block>, BlockEncoding> blockToEncoding, Function<TypeId, Type> types)
    {
        this(nameToEncoding, blockToEncoding, blockToEncoding, types);
    }

    private InternalBlockEncodingSerde(
            Function<String, BlockEncoding> nameToEncoding,
            Function<Class<? extends Block>, BlockEncoding> blockToEncoding,
            Function<Class<? extends Block>, BlockEncoding> blockToPackedEncoding,
            Function<TypeId, Type> types)
    {
        this.nameToEncoding = requireNonNull(nameToEncoding, "nameToEncoding is null");
        this.blockToEncoding = requireNonNull(blockToEncoding, "blockToEncoding is null");
        this.blockToPackedEncoding = requireNonNull(blockToPackedEncoding, "blockToPackedEncoding is null");
        this.types = requireNonNull(types, "types is null");
    }

    /// Returns a serde for one exchange page serializer that writes the packed block encodings in place of the default
    /// ones. With `compress`, the encodings compress the values that a sample shows to be compressible.
    public PackedBlockEncodingSerde createPackedWriteSerde(boolean compress)
    {
        return new PackedBlockEncodingSerde(this, blockToPackedEncoding, compress);
    }

    @Override
    public Block readBlock(SliceInput input)
    {
        // read the encoding name and look up the encoding factory
        int length = input.readInt();
        BlockEncoding blockEncoding;
        if (length >= 0 && length <= MAX_PACKED_NAME_LENGTH) {
            blockEncoding = blockEncodingByPackedName(input, length);
        }
        else {
            blockEncoding = nameToEncoding.apply(readString(input, length));
        }

        // load read the encoding factory from the output stream
        return blockEncoding.readBlock(this, input);
    }

    @Override
    public void writeBlock(SliceOutput output, Block block)
    {
        while (true) {
            // look up the BlockEncoding
            NamedBlockEncoding namedBlockEncoding = namedBlockEncodingByClass(block.getClass());
            BlockEncoding blockEncoding = namedBlockEncoding.blockEncoding();

            // see if a replacement block should be written instead
            Optional<Block> replacementBlock = blockEncoding.replacementBlockForWrite(block);
            if (replacementBlock.isPresent()) {
                block = replacementBlock.get();
                continue;
            }

            // write the name to the output
            Slice encodedName = namedBlockEncoding.encodedName();
            output.writeInt(encodedName.length());
            output.writeBytes(encodedName);

            // write the block to the output
            blockEncoding.writeBlock(this, output, block);

            break;
        }
    }

    @Override
    public long estimatedWriteSize(Block block)
    {
        while (true) {
            NamedBlockEncoding namedBlockEncoding = namedBlockEncodingByClass(block.getClass());
            BlockEncoding blockEncoding = namedBlockEncoding.blockEncoding();
            // see if a replacement block should be written instead
            Optional<Block> replacementBlock = blockEncoding.replacementBlockForWrite(block);
            if (replacementBlock.isPresent()) {
                block = replacementBlock.get();
                continue;
            }

            // length of encoding name + encoding name + block size
            // TODO: improve this estimate by adding estimatedWriteSize to BlockEncoding interface
            return SIZE_OF_INT + namedBlockEncoding.encodedName().length() + block.getSizeInBytes();
        }
    }

    @Override
    public Type readType(SliceInput sliceInput)
    {
        requireNonNull(sliceInput, "sliceInput is null");

        String id = readLengthPrefixedString(sliceInput);
        Type type = types.apply(TypeId.of(id));
        if (type == null) {
            throw new IllegalArgumentException("Unknown type " + id);
        }
        return type;
    }

    @Override
    public void writeType(SliceOutput sliceOutput, Type type)
    {
        requireNonNull(sliceOutput, "sliceOutput is null");
        requireNonNull(type, "type is null");
        writeLengthPrefixedString(sliceOutput, type.getTypeId().getId());
    }

    /// Matches an encoding name of at most 16 bytes against the names already seen without materializing it, because
    /// page inputs copy the bytes on every `readSlice`. A name not seen before is built once to look it up. The name
    /// bytes are packed little-endian into two words: byte `i` of the name is at bit `8 * i` of the first word for
    /// `i < 8`, and at bit `8 * (i - 8)` of the second word otherwise.
    private BlockEncoding blockEncodingByPackedName(SliceInput input, int length)
    {
        long firstWord = readPackedBytes(input, Math.min(length, Long.BYTES));
        long secondWord = readPackedBytes(input, Math.max(length - Long.BYTES, 0));
        for (PackedName packedName : packedNames) {
            if (packedName.matches(length, firstWord, secondWord)) {
                return packedName.blockEncoding();
            }
        }

        BlockEncoding blockEncoding = nameToEncoding.apply(unpackName(length, firstWord, secondWord));
        if (blockEncoding != null) {
            addPackedName(new PackedName(length, firstWord, secondWord, blockEncoding));
        }
        return blockEncoding;
    }

    private synchronized void addPackedName(PackedName packedName)
    {
        PackedName[] currentPackedNames = packedNames;
        for (PackedName existing : currentPackedNames) {
            if (existing.matches(packedName.length(), packedName.firstWord(), packedName.secondWord())) {
                return;
            }
        }
        PackedName[] newPackedNames = Arrays.copyOf(currentPackedNames, currentPackedNames.length + 1);
        newPackedNames[currentPackedNames.length] = packedName;
        packedNames = newPackedNames;
    }

    private static long readPackedBytes(SliceInput input, int byteCount)
    {
        if (byteCount == Long.BYTES) {
            return input.readLong();
        }
        long word = 0;
        int shift = 0;
        if ((byteCount & Integer.BYTES) != 0) {
            word = Integer.toUnsignedLong(input.readInt());
            shift = Integer.SIZE;
        }
        if ((byteCount & Short.BYTES) != 0) {
            word |= Short.toUnsignedLong(input.readShort()) << shift;
            shift += Short.SIZE;
        }
        if ((byteCount & Byte.BYTES) != 0) {
            word |= Byte.toUnsignedLong(input.readByte()) << shift;
        }
        return word;
    }

    private static String unpackName(int length, long firstWord, long secondWord)
    {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            long word = i < Long.BYTES ? firstWord : secondWord;
            bytes[i] = (byte) (word >>> (Byte.SIZE * (i % Long.BYTES)));
        }
        return new String(bytes, UTF_8);
    }

    private NamedBlockEncoding namedBlockEncodingByClass(Class<? extends Block> blockClass)
    {
        NamedBlockEncoding namedBlockEncoding = encodingsByBlockClass.get(blockClass);
        if (namedBlockEncoding == null) {
            namedBlockEncoding = encodingsByBlockClass.computeIfAbsent(blockClass, clazz -> {
                BlockEncoding blockEncoding = blockToEncoding.apply(clazz);
                return new NamedBlockEncoding(blockEncoding, utf8Slice(blockEncoding.getName()));
            });
        }
        return namedBlockEncoding;
    }

    private static String readLengthPrefixedString(SliceInput input)
    {
        return readString(input, input.readInt());
    }

    private static String readString(SliceInput input, int length)
    {
        byte[] bytes = new byte[length];
        input.readBytes(bytes);
        return new String(bytes, UTF_8);
    }

    private static void writeLengthPrefixedString(SliceOutput output, String value)
    {
        byte[] bytes = value.getBytes(UTF_8);
        output.writeInt(bytes.length);
        output.writeBytes(bytes);
    }

    private record PackedName(int length, long firstWord, long secondWord, BlockEncoding blockEncoding)
    {
        PackedName
        {
            requireNonNull(blockEncoding, "blockEncoding is null");
        }

        public boolean matches(int length, long firstWord, long secondWord)
        {
            return this.length == length && this.firstWord == firstWord && this.secondWord == secondWord;
        }
    }

    private record NamedBlockEncoding(BlockEncoding blockEncoding, Slice encodedName)
    {
        NamedBlockEncoding
        {
            requireNonNull(blockEncoding, "blockEncoding is null");
            requireNonNull(encodedName, "encodedName is null");
        }
    }
}
