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
package io.trino.server.protocol.arrow;

import io.airlift.compress.v3.Decompressor;
import io.airlift.compress.v3.lz4.Lz4FrameDecompressor;
import io.airlift.compress.v3.zstd.ZstdDecompressor;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.IntFunction;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static java.lang.Math.toIntExact;
import static java.util.stream.Collectors.joining;

/// Reads the types of Arrow IPC streams that Trino writes. It is written from the Arrow specification, and shares no code
/// with the encoder.
///
/// @param columns the name and type of each column, as text
/// @param rows lists of values. Dates, times and timestamps are the stored numbers, and bytes are hexadecimal text.
public record ArrowStreamReader(List<String> columns, List<List<Object>> rows)
{
    private static final List<String> UNITS = List.of("s", "ms", "us", "ns");

    public static ArrowStreamReader read(Slice stream)
    {
        List<Field> fields = null;
        List<List<Object>> rows = new ArrayList<>();
        int position = 0;
        while (true) {
            checkArgument(stream.getInt(position) == -1, "Message has no continuation marker at %s", position);
            int metadataSize = stream.getInt(position + 4);
            position += 8;
            if (metadataSize == 0) {
                checkArgument(position == stream.length(), "There are bytes after the end of the stream");
                return new ArrowStreamReader(fields.stream().map(Field::toString).collect(toImmutableList()), rows);
            }
            checkArgument((position + metadataSize) % 8 == 0, "Metadata is not padded");
            Slice metadata = stream.slice(position, metadataSize);
            position += metadataSize;

            Table message = new Table(metadata, metadata.getInt(0));
            checkArgument(message.getShort(0) == 4, "Version is not V5");
            int bodySize = toIntExact(message.getLong(3));
            Slice body = stream.slice(position, bodySize);
            position += bodySize;
            switch (message.getByte(1)) {
                case 1 -> {
                    checkArgument(fields == null, "There are several schemas");
                    fields = message.getTable(2).getTables(1).stream().map(Field::new).collect(toImmutableList());
                }
                case 3 -> rows.addAll(new BatchReader(message.getTable(2), body).read(fields));
                default -> throw new IllegalArgumentException("Unexpected message: " + message.getByte(1));
            }
        }
    }

    /// A FlatBuffers table.
    private record Table(Slice buffer, int position)
    {
        /// Returns zero if the field has its default.
        private int field(int id)
        {
            int vtable = position - buffer.getInt(position);
            int entry = 4 + id * 2;
            if (entry >= buffer.getShort(vtable)) {
                return 0;
            }
            int offset = buffer.getShort(vtable + entry);
            return offset == 0 ? 0 : position + offset;
        }

        private int reference(int id)
        {
            int field = field(id);
            return field + buffer.getInt(field);
        }

        boolean has(int id)
        {
            return field(id) != 0;
        }

        byte getByte(int id)
        {
            return has(id) ? buffer.getByte(field(id)) : 0;
        }

        short getShort(int id)
        {
            return has(id) ? buffer.getShort(field(id)) : 0;
        }

        int getInt(int id)
        {
            return has(id) ? buffer.getInt(field(id)) : 0;
        }

        long getLong(int id)
        {
            checkArgument(field(id) % 8 == 0, "Field is not aligned");
            return has(id) ? buffer.getLong(field(id)) : 0;
        }

        Table getTable(int id)
        {
            return new Table(buffer, reference(id));
        }

        String getString(int id)
        {
            int start = reference(id);
            return buffer.slice(start + 4, buffer.getInt(start)).toStringUtf8();
        }

        List<Table> getTables(int id)
        {
            int start = reference(id);
            return IntStream.range(0, buffer.getInt(start))
                    .map(index -> start + 4 + index * 4)
                    .mapToObj(element -> new Table(buffer, element + buffer.getInt(element)))
                    .collect(toImmutableList());
        }

        long[] getLongPairs(int id)
        {
            int start = reference(id);
            checkArgument((start + 4) % 8 == 0, "Structs are not aligned");
            return IntStream.range(0, buffer.getInt(start) * 2)
                    .mapToLong(index -> buffer.getLong(start + 4 + index * 8))
                    .toArray();
        }
    }

    private record Field(String name, boolean nullable, int typeId, Table type, List<Field> children, Map<String, String> metadata)
    {
        Field(Table field)
        {
            Map<String, String> metadata = Map.of();
            if (field.has(6)) {
                metadata = field.getTables(6).stream().collect(toImmutableMap(entry -> entry.getString(0), entry -> entry.getString(1)));
            }
            this(field.getString(0),
                    field.getByte(1) == 1,
                    field.getByte(2),
                    field.getTable(3),
                    field.getTables(5).stream().map(Field::new).collect(toImmutableList()),
                    metadata);
        }

        @Override
        public String toString()
        {
            String nested = children.stream().map(Field::toString).collect(joining(", ", "<", ">"));
            String text = switch (typeId) {
                case 1 -> "null";
                case 2 -> (type.getByte(1) == 1 ? "int" : "uint") + type.getInt(0);
                case 3 -> List.of("half", "float", "double").get(type.getShort(0));
                case 4 -> "binary";
                case 5 -> "utf8";
                case 6 -> "bool";
                case 7 -> "decimal%s(%s, %s)".formatted(type.getInt(2), type.getInt(0), type.getInt(1));
                // the default is milliseconds
                case 8 -> type.has(0) && type.getShort(0) == 0 ? "date32" : "date64";
                case 9 -> "time%s[%s]".formatted(type.getInt(1), UNITS.get(type.getShort(0)));
                case 10 -> "timestamp[%s%s]".formatted(UNITS.get(type.getShort(0)), type.has(1) ? ", " + type.getString(1) : "");
                case 12 -> "list" + nested;
                case 13 -> "struct" + nested;
                case 15 -> "binary[%s]".formatted(type.getInt(0));
                case 17 -> "map" + nested;
                default -> throw new IllegalArgumentException("Unexpected type: " + typeId);
            };
            if (!metadata.isEmpty()) {
                text += " " + metadata.get("ARROW:extension:name") + metadata.get("ARROW:extension:metadata");
            }
            return name + " " + text + (nullable ? "" : " not null");
        }
    }

    private static final class BatchReader
    {
        private final int rowCount;
        private final long[] nodes;
        private final long[] buffers;
        private final Optional<Decompressor> decompressor;
        private final Slice body;
        private int nextNode;
        private int nextBuffer;

        BatchReader(Table batch, Slice body)
        {
            rowCount = toIntExact(batch.getLong(0));
            nodes = batch.getLongPairs(1);
            buffers = batch.getLongPairs(2);
            decompressor = Optional.of(batch)
                    .filter(table -> table.has(3))
                    .map(table -> switch (table.getTable(3).getByte(0)) {
                        case 0 -> Lz4FrameDecompressor.create();
                        case 1 -> ZstdDecompressor.create();
                        default -> throw new IllegalArgumentException("Unexpected codec");
                    });
            this.body = body;
        }

        List<List<Object>> read(List<Field> fields)
        {
            List<List<Object>> columns = fields.stream().map(this::readArray).collect(toImmutableList());
            checkArgument(nextNode == nodes.length && nextBuffer == buffers.length, "Batch has more arrays than the schema");
            checkArgument(columns.stream().allMatch(column -> column.size() == rowCount), "Columns do not have %s rows", rowCount);
            return IntStream.range(0, rowCount)
                    .mapToObj(row -> columns.stream().map(column -> column.get(row)).toList())
                    .collect(toImmutableList());
        }

        private Slice nextBuffer()
        {
            int offset = toIntExact(buffers[nextBuffer]);
            int length = toIntExact(buffers[nextBuffer + 1]);
            nextBuffer += 2;
            checkArgument(offset % 8 == 0, "Buffer is not aligned");
            Slice buffer = body.slice(offset, length);
            if (decompressor.isEmpty() || length == 0) {
                return buffer;
            }
            int uncompressedLength = toIntExact(buffer.getLong(0));
            if (uncompressedLength == -1) {
                return buffer.slice(8, length - 8);
            }
            byte[] uncompressed = new byte[uncompressedLength];
            checkArgument(decompressor.get().decompress(buffer.getBytes(), 8, length - 8, uncompressed, 0, uncompressedLength) == uncompressedLength, "Wrong uncompressed length");
            return Slices.wrappedBuffer(uncompressed);
        }

        private List<Object> readArray(Field field)
        {
            int length = toIntExact(nodes[nextNode]);
            int nullCount = toIntExact(nodes[nextNode + 1]);
            nextNode += 2;
            if (field.typeId() == 1) {
                checkArgument(nullCount == length, "Null array has values");
                return Collections.nCopies(length, null);
            }

            Slice validity = nextBuffer();
            IntFunction<Object> values = readValues(field);
            List<Object> result = new ArrayList<>();
            for (int i = 0; i < length; i++) {
                result.add(validity.length() == 0 || isSet(validity, i) ? values.apply(i) : null);
            }
            checkArgument(Collections.frequency(result, null) == nullCount, "Wrong number of nulls");
            checkArgument(field.nullable() || nullCount == 0, "%s has nulls", field);
            return result;
        }

        private IntFunction<Object> readValues(Field field)
        {
            return switch (field.typeId()) {
                case 2 -> {
                    Slice values = nextBuffer();
                    yield switch (field.type().getInt(0)) {
                        case 8 -> i -> (long) values.getByte(i);
                        case 16 -> i -> (long) values.getShort(i * 2);
                        case 32 -> i -> (long) values.getInt(i * 4);
                        default -> i -> values.getLong(i * 8);
                    };
                }
                case 3 -> {
                    Slice values = nextBuffer();
                    yield field.type().getShort(0) == 1 ? i -> values.getFloat(i * 4) : i -> values.getDouble(i * 8);
                }
                case 4, 5 -> {
                    Slice offsets = nextBuffer();
                    Slice bytes = nextBuffer();
                    yield i -> {
                        Slice value = bytes.slice(offsets.getInt(i * 4), offsets.getInt(i * 4 + 4) - offsets.getInt(i * 4));
                        return field.typeId() == 5 ? value.toStringUtf8() : hex(value);
                    };
                }
                case 6 -> {
                    Slice values = nextBuffer();
                    yield i -> isSet(values, i);
                }
                case 7 -> {
                    Slice values = nextBuffer();
                    yield i -> new BigDecimal(
                            BigInteger.valueOf(values.getLong(i * 16 + 8)).shiftLeft(64).add(new BigInteger(Long.toUnsignedString(values.getLong(i * 16)))),
                            field.type().getInt(1));
                }
                case 8 -> {
                    Slice values = nextBuffer();
                    yield i -> (long) values.getInt(i * 4);
                }
                case 9, 10 -> {
                    Slice values = nextBuffer();
                    yield i -> values.getLong(i * 8);
                }
                // the entries of a map are a list of structs
                case 12, 17 -> {
                    Slice offsets = nextBuffer();
                    List<Object> elements = readArray(field.children().getFirst());
                    yield i -> elements.subList(offsets.getInt(i * 4), offsets.getInt(i * 4 + 4));
                }
                case 13 -> {
                    List<List<Object>> fields = field.children().stream().map(this::readArray).collect(toImmutableList());
                    yield i -> fields.stream().map(values -> values.get(i)).toList();
                }
                case 15 -> {
                    Slice values = nextBuffer();
                    int width = field.type().getInt(0);
                    yield i -> hex(values.slice(i * width, width));
                }
                default -> throw new IllegalArgumentException("Unexpected type: " + field.typeId());
            };
        }

        private static boolean isSet(Slice bitmap, int position)
        {
            return ((bitmap.getByte(position / 8) >> (position % 8)) & 1) == 1;
        }

        private static String hex(Slice value)
        {
            return HexFormat.of().formatHex(value.getBytes());
        }
    }
}
