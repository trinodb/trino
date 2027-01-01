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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.server.protocol.arrow.FlatBufferWriter.Table;
import io.trino.server.protocol.arrow.FlatBufferWriter.Tables;
import io.trino.server.protocol.arrow.FlatBufferWriter.Text;
import io.trino.server.protocol.arrow.FlatBufferWriter.Value;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.server.protocol.arrow.FlatBufferWriter.Scalar.int16;
import static io.trino.server.protocol.arrow.FlatBufferWriter.Scalar.int32;
import static io.trino.server.protocol.arrow.FlatBufferWriter.Scalar.int8;
import static java.util.Objects.requireNonNull;

/// An Arrow type, and how blocks are encoded in it.
///
/// @param id the number of the type in the `Type` union of `Schema.fbs`
/// @param parameters the table of the type in `Schema.fbs`
record ArrowType(int id, Table parameters, List<Table> children, Map<String, String> metadata, ArrowVectorEncoder encoder)
{
    private static final String EXTENSION_NAME = "ARROW:extension:name";
    private static final String EXTENSION_METADATA = "ARROW:extension:metadata";

    ArrowType
    {
        requireNonNull(parameters, "parameters is null");
        children = ImmutableList.copyOf(children);
        metadata = ImmutableMap.copyOf(metadata);
        requireNonNull(encoder, "encoder is null");
    }

    private static ArrowType type(int id, Map<Integer, Value> parameters, ArrowVectorEncoder encoder)
    {
        return new ArrowType(id, new Table(parameters), ImmutableList.of(), ImmutableMap.of(), encoder);
    }

    public static ArrowType nullType(ArrowVectorEncoder encoder)
    {
        return type(1, ImmutableMap.of(), encoder);
    }

    public static ArrowType signedInteger(int bitWidth, ArrowVectorEncoder encoder)
    {
        return type(2, ImmutableMap.of(0, int32(bitWidth), 1, int8(1)), encoder);
    }

    public static ArrowType float32(ArrowVectorEncoder encoder)
    {
        return type(3, ImmutableMap.of(0, int16(1)), encoder);
    }

    public static ArrowType float64(ArrowVectorEncoder encoder)
    {
        return type(3, ImmutableMap.of(0, int16(2)), encoder);
    }

    public static ArrowType binary(ArrowVectorEncoder encoder)
    {
        return type(4, ImmutableMap.of(), encoder);
    }

    public static ArrowType utf8(ArrowVectorEncoder encoder)
    {
        return type(5, ImmutableMap.of(), encoder);
    }

    public static ArrowType bool(ArrowVectorEncoder encoder)
    {
        return type(6, ImmutableMap.of(), encoder);
    }

    public static ArrowType decimal128(int precision, int scale, ArrowVectorEncoder encoder)
    {
        return type(7, ImmutableMap.of(0, int32(precision), 1, int32(scale), 2, int32(128)), encoder);
    }

    public static ArrowType date32(ArrowVectorEncoder encoder)
    {
        return type(8, ImmutableMap.of(0, int16(0)), encoder);
    }

    public static ArrowType time64(ArrowTimeUnit unit, ArrowVectorEncoder encoder)
    {
        return type(9, ImmutableMap.of(0, int16(unit.id()), 1, int32(64)), encoder);
    }

    public static ArrowType timestamp(ArrowTimeUnit unit, ArrowVectorEncoder encoder)
    {
        return type(10, ImmutableMap.of(0, int16(unit.id())), encoder);
    }

    public static ArrowType utcTimestamp(ArrowTimeUnit unit, ArrowVectorEncoder encoder)
    {
        return type(10, ImmutableMap.of(0, int16(unit.id()), 1, new Text("UTC")), encoder);
    }

    public static ArrowType list(Table element, ArrowVectorEncoder encoder)
    {
        return new ArrowType(12, new Table(ImmutableMap.of()), ImmutableList.of(element), ImmutableMap.of(), encoder);
    }

    public static ArrowType struct(List<Table> fields, ArrowVectorEncoder encoder)
    {
        return new ArrowType(13, new Table(ImmutableMap.of()), fields, ImmutableMap.of(), encoder);
    }

    public static ArrowType fixedSizeBinary(int byteWidth, ArrowVectorEncoder encoder)
    {
        return type(15, ImmutableMap.of(0, int32(byteWidth)), encoder);
    }

    public static ArrowType map(Table entries, ArrowVectorEncoder encoder)
    {
        return new ArrowType(17, new Table(ImmutableMap.of()), ImmutableList.of(entries), ImmutableMap.of(), encoder);
    }

    /// Returns an extension type that is stored as this type. A client that does not know it gets the stored values.
    public ArrowType extension(String name, String metadata)
    {
        return new ArrowType(id, parameters, children, ImmutableMap.of(EXTENSION_NAME, name, EXTENSION_METADATA, metadata), encoder);
    }

    public Table field(String name, boolean nullable)
    {
        ImmutableMap.Builder<Integer, Value> field = ImmutableMap.<Integer, Value>builder()
                .put(0, new Text(name))
                .put(1, int8(nullable ? 1 : 0))
                .put(2, int8(id))
                .put(3, parameters)
                .put(5, new Tables(children));
        customMetadata().ifPresent(customMetadata -> field.put(6, customMetadata));
        return new Table(field.buildOrThrow());
    }

    private Optional<Tables> customMetadata()
    {
        if (metadata.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new Tables(metadata.entrySet().stream()
                .map(entry -> new Table(ImmutableMap.of(0, new Text(entry.getKey()), 1, new Text(entry.getValue()))))
                .collect(toImmutableList())));
    }
}
