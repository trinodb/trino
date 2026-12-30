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
package io.trino.plugin.cassandra;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.data.GettableByIndex;
import com.datastax.oss.driver.api.core.data.TupleValue;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.ListType;
import com.datastax.oss.driver.api.core.type.MapType;
import com.datastax.oss.driver.api.core.type.SetType;
import com.datastax.oss.driver.api.core.type.TupleType;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.util.Bytes;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.SqlRow;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.net.InetAddresses.toAddrString;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.slice.Slices.wrappedHeapBuffer;
import static io.trino.plugin.cassandra.CassandraType.Kind.TUPLE;
import static io.trino.plugin.cassandra.CassandraType.Kind.UDT;
import static io.trino.plugin.cassandra.CassandraType.primitiveType;
import static io.trino.plugin.cassandra.util.CassandraCqlUtils.quoteStringLiteral;
import static io.trino.plugin.cassandra.util.CassandraCqlUtils.quoteStringLiteralForJson;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.block.RowValueBuilder.buildRowValue;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.Timestamps.roundDiv;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static io.trino.spi.type.UuidType.trinoUuidToJavaUuid;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.lang.System.arraycopy;
import static java.util.Objects.requireNonNull;

public class CassandraTypeManager
{
    private final Type ipAddressType;

    @Inject
    public CassandraTypeManager(TypeManager typeManager)
    {
        requireNonNull(typeManager, "typeManager is null");
        this.ipAddressType = typeManager.getType(new TypeDescriptor(StandardTypes.IPADDRESS));
    }

    public Optional<CassandraType> toCassandraType(DataType dataType)
    {
        return switch (dataType.getProtocolCode()) {
            case ProtocolConstants.DataType.ASCII -> Optional.of(CassandraTypes.ASCII);
            case ProtocolConstants.DataType.BIGINT -> Optional.of(CassandraTypes.BIGINT);
            case ProtocolConstants.DataType.BLOB -> Optional.of(CassandraTypes.BLOB);
            case ProtocolConstants.DataType.BOOLEAN -> Optional.of(CassandraTypes.BOOLEAN);
            case ProtocolConstants.DataType.COUNTER -> Optional.of(CassandraTypes.COUNTER);
            case ProtocolConstants.DataType.CUSTOM -> Optional.of(CassandraTypes.CUSTOM);
            case ProtocolConstants.DataType.DATE -> Optional.of(CassandraTypes.DATE);
            case ProtocolConstants.DataType.DECIMAL -> Optional.of(CassandraTypes.DECIMAL);
            case ProtocolConstants.DataType.DOUBLE -> Optional.of(CassandraTypes.DOUBLE);
            case ProtocolConstants.DataType.FLOAT -> Optional.of(CassandraTypes.FLOAT);
            case ProtocolConstants.DataType.INET -> Optional.of(primitiveType(CassandraType.Kind.INET, ipAddressType));
            case ProtocolConstants.DataType.INT -> Optional.of(CassandraTypes.INT);
            case ProtocolConstants.DataType.LIST -> Optional.of(CassandraTypes.LIST);
            case ProtocolConstants.DataType.MAP -> Optional.of(CassandraTypes.MAP);
            case ProtocolConstants.DataType.SET -> Optional.of(CassandraTypes.SET);
            case ProtocolConstants.DataType.SMALLINT -> Optional.of(CassandraTypes.SMALLINT);
            case ProtocolConstants.DataType.TIME -> Optional.of(CassandraTypes.TIME);
            case ProtocolConstants.DataType.TIMESTAMP -> Optional.of(CassandraTypes.TIMESTAMP);
            case ProtocolConstants.DataType.TIMEUUID -> Optional.of(CassandraTypes.TIMEUUID);
            case ProtocolConstants.DataType.TINYINT -> Optional.of(CassandraTypes.TINYINT);
            case ProtocolConstants.DataType.TUPLE -> createTypeForTuple(dataType);
            case ProtocolConstants.DataType.UDT -> createTypeForUserType(dataType);
            case ProtocolConstants.DataType.UUID -> Optional.of(CassandraTypes.UUID);
            case ProtocolConstants.DataType.VARCHAR -> Optional.of(CassandraTypes.VARCHAR);
            case ProtocolConstants.DataType.VARINT -> Optional.of(CassandraTypes.VARINT);
            default -> Optional.empty();
        };
    }

    private Optional<CassandraType> createTypeForTuple(DataType dataType)
    {
        TupleType tupleType = (TupleType) dataType;
        List<Optional<CassandraType>> argumentTypesOptionals = tupleType.getComponentTypes().stream()
                .map(this::toCassandraType)
                .collect(toImmutableList());

        if (argumentTypesOptionals.stream().anyMatch(Optional::isEmpty)) {
            return Optional.empty();
        }

        List<CassandraType> argumentTypes = argumentTypesOptionals.stream()
                .map(Optional::get)
                .collect(toImmutableList());

        RowType trinoType = RowType.anonymous(
                argumentTypes.stream()
                        .map(CassandraType::trinoType)
                        .collect(toImmutableList()));

        return Optional.of(new CassandraType(TUPLE, trinoType, argumentTypes));
    }

    private Optional<CassandraType> createTypeForUserType(DataType dataType)
    {
        UserDefinedType userDefinedType = (UserDefinedType) dataType;
        // Using ImmutableMap is important as we exploit the fact that entries iteration order matches the order of putting values via builder
        ImmutableMap.Builder<String, CassandraType> argumentTypes = ImmutableMap.builder();

        List<CqlIdentifier> fieldNames = userDefinedType.getFieldNames();
        List<DataType> fieldTypes = userDefinedType.getFieldTypes();
        if (fieldNames.size() != fieldTypes.size()) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, format("Mismatch between the number of field names (%s) and the number of field types (%s) for the data type %s", fieldNames.size(), fieldTypes.size(), dataType));
        }
        for (int i = 0; i < fieldNames.size(); i++) {
            Optional<CassandraType> cassandraType = toCassandraType(fieldTypes.get(i));
            if (cassandraType.isEmpty()) {
                return Optional.empty();
            }
            argumentTypes.put(fieldNames.get(i).toString(), cassandraType.get());
        }

        RowType trinoType = RowType.from(
                argumentTypes.buildOrThrow().entrySet().stream()
                        .map(field -> new RowType.Field(Optional.of(field.getKey()), field.getValue().trinoType()))
                        .collect(toImmutableList()));

        return Optional.of(new CassandraType(UDT, trinoType, ImmutableList.copyOf(argumentTypes.buildOrThrow().values())));
    }

    public NullableValue getColumnValue(CassandraType cassandraType, Row row, int position)
    {
        return getColumnValue(cassandraType, row, position, () -> row.getColumnDefinitions().get(position).getType());
    }

    public NullableValue getColumnValue(CassandraType cassandraType, GettableByIndex row, int position, Supplier<DataType> dataTypeSupplier)
    {
        Type trinoType = cassandraType.trinoType();
        if (row.isNull(position)) {
            return NullableValue.asNull(trinoType);
        }

        return switch (cassandraType.kind()) {
            case ASCII, TEXT, VARCHAR -> NullableValue.of(trinoType, utf8Slice(row.getString(position)));
            case INT -> NullableValue.of(trinoType, (long) row.getInt(position));
            case SMALLINT -> NullableValue.of(trinoType, (long) row.getShort(position));
            case TINYINT -> NullableValue.of(trinoType, (long) row.getByte(position));
            case BIGINT, COUNTER -> NullableValue.of(trinoType, row.getLong(position));
            case BOOLEAN -> NullableValue.of(trinoType, row.getBoolean(position));
            case DOUBLE -> NullableValue.of(trinoType, row.getDouble(position));
            case FLOAT -> NullableValue.of(trinoType, (long) floatToRawIntBits(row.getFloat(position)));
            case DECIMAL -> NullableValue.of(trinoType, row.getBigDecimal(position).doubleValue());
            case UUID, TIMEUUID -> NullableValue.of(trinoType, javaUuidToTrinoUuid(row.getUuid(position)));
            case TIME -> NullableValue.of(trinoType, row.getLocalTime(position).toNanoOfDay() * PICOSECONDS_PER_NANOSECOND);
            case TIMESTAMP -> NullableValue.of(trinoType, packDateTimeWithZone(row.getInstant(position).toEpochMilli(), TimeZoneKey.UTC_KEY));
            case DATE -> NullableValue.of(trinoType, row.getLocalDate(position).toEpochDay());
            case INET -> NullableValue.of(trinoType, castFromVarcharToIpAddress(utf8Slice(toAddrString(row.getInetAddress(position)))));
            case VARINT -> NullableValue.of(trinoType, utf8Slice(row.getBigInteger(position).toString()));
            case BLOB, CUSTOM -> NullableValue.of(trinoType, wrappedHeapBuffer(row.getBytesUnsafe(position)));
            case SET -> NullableValue.of(trinoType, utf8Slice(buildArrayValueFromSetType(row, position, dataTypeSupplier.get())));
            case LIST -> NullableValue.of(trinoType, utf8Slice(buildArrayValueFromListType(row, position, dataTypeSupplier.get())));
            case MAP -> NullableValue.of(trinoType, utf8Slice(buildMapValue(row, position, dataTypeSupplier.get())));
            case TUPLE -> NullableValue.of(trinoType, buildTupleValue(cassandraType, row, position));
            case UDT -> NullableValue.of(trinoType, buildUserTypeValue(cassandraType, row, position));
        };
    }

    private String buildMapValue(GettableByIndex row, int position, DataType dataType)
    {
        checkArgument(dataType instanceof MapType, "Expected to deal with an instance of %s class, got: %s", MapType.class, dataType);
        MapType mapType = (MapType) dataType;
        return buildMapValue((Map<?, ?>) row.getObject(position), mapType.getKeyType(), mapType.getValueType());
    }

    private String buildMapValue(Map<?, ?> cassandraMap, DataType keyType, DataType valueType)
    {
        StringBuilder sb = new StringBuilder();
        sb.append("{");
        for (Entry<?, ?> entry : cassandraMap.entrySet()) {
            if (sb.length() > 1) {
                sb.append(",");
            }
            sb.append(objectToJson(entry.getKey(), keyType));
            sb.append(":");
            sb.append(objectToJson(entry.getValue(), valueType));
        }
        sb.append("}");
        return sb.toString();
    }

    private String buildArrayValueFromSetType(GettableByIndex row, int position, DataType type)
    {
        checkArgument(type instanceof SetType, "Expected to deal with an instance of %s class, got: %s", SetType.class, type);
        SetType setType = (SetType) type;
        return buildArrayValue((Collection<?>) row.getObject(position), setType.getElementType());
    }

    private String buildArrayValueFromListType(GettableByIndex row, int position, DataType type)
    {
        checkArgument(type instanceof ListType, "Expected to deal with an instance of %s class, got: %s", ListType.class, type);
        ListType listType = (ListType) type;
        return buildArrayValue((Collection<?>) row.getObject(position), listType.getElementType());
    }

    @VisibleForTesting
    String buildArrayValue(Collection<?> cassandraCollection, DataType elementType)
    {
        StringBuilder sb = new StringBuilder();
        sb.append("[");
        for (Object value : cassandraCollection) {
            if (sb.length() > 1) {
                sb.append(",");
            }
            sb.append(objectToJson(value, elementType));
        }
        sb.append("]");
        return sb.toString();
    }

    private SqlRow buildTupleValue(CassandraType type, GettableByIndex row, int position)
    {
        verify(type.kind() == TUPLE, "Not a TUPLE type");
        TupleValue tupleValue = row.getTupleValue(position);
        return buildRowValue((RowType) type.trinoType(), fieldBuilders -> {
            int tuplePosition = 0;
            List<CassandraType> argumentTypes = type.argumentTypes();
            for (int i = 0; i < argumentTypes.size(); i++) {
                CassandraType argumentType = argumentTypes.get(i);
                BlockBuilder fieldBuilder = fieldBuilders.get(i);
                int finalTuplePosition = tuplePosition;
                NullableValue value = getColumnValue(argumentType, tupleValue, tuplePosition, () -> tupleValue.getType().getComponentTypes().get(finalTuplePosition));
                writeNativeValue(argumentType.trinoType(), fieldBuilder, value.getValue());
                tuplePosition++;
            }
        });
    }

    private SqlRow buildUserTypeValue(CassandraType type, GettableByIndex row, int position)
    {
        verify(type.kind() == UDT, "Not a user defined type: %s", type.kind());
        UdtValue udtValue = row.getUdtValue(position);
        return buildRowValue((RowType) type.trinoType(), fieldBuilders -> {
            int tuplePosition = 0;
            List<DataType> udtTypeFieldTypes = udtValue.getType().getFieldTypes();
            List<CassandraType> argumentTypes = type.argumentTypes();
            for (int i = 0; i < argumentTypes.size(); i++) {
                CassandraType argumentType = argumentTypes.get(i);
                BlockBuilder fieldBuilder = fieldBuilders.get(i);
                int finalTuplePosition = tuplePosition;
                NullableValue value = getColumnValue(argumentType, udtValue, tuplePosition, () -> udtTypeFieldTypes.get(finalTuplePosition));
                writeNativeValue(argumentType.trinoType(), fieldBuilder, value.getValue());
                tuplePosition++;
            }
        });
    }

    // TODO unify with toCqlLiteral
    public String getColumnValueForCql(CassandraType type, Row row, int position)
    {
        if (row.isNull(position)) {
            return null;
        }

        return switch (type.kind()) {
            case ASCII, TEXT, VARCHAR -> quoteStringLiteral(row.getString(position));
            case INT -> Integer.toString(row.getInt(position));
            case SMALLINT -> Short.toString(row.getShort(position));
            case TINYINT -> Byte.toString(row.getByte(position));
            case BIGINT, COUNTER -> Long.toString(row.getLong(position));
            case BOOLEAN -> Boolean.toString(row.getBoolean(position));
            case DOUBLE -> Double.toString(row.getDouble(position));
            case FLOAT -> Float.toString(row.getFloat(position));
            case DECIMAL -> row.getBigDecimal(position).toString();
            case UUID, TIMEUUID -> row.getUuid(position).toString();
            case TIME -> quoteStringLiteral(row.getLocalTime(position).toString());
            case TIMESTAMP -> Long.toString(row.getInstant(position).toEpochMilli());
            case DATE -> quoteStringLiteral(row.getLocalDate(position).toString());
            case INET -> quoteStringLiteral(toAddrString(row.getInetAddress(position)));
            case VARINT -> row.getBigInteger(position).toString();
            case BLOB, CUSTOM -> Bytes.toHexString(row.getBytesUnsafe(position));
            case LIST, SET, MAP, TUPLE, UDT -> throw new IllegalStateException("Handling of type " + this + " is not implemented");
        };
    }

    public static boolean isCqlLiteralSupported(CassandraType type)
    {
        return switch (type.kind()) {
            case CUSTOM, LIST, MAP, SET, TUPLE, UDT -> false;
            default -> true;
        };
    }

    public static boolean isFloatingPointZero(CassandraType type, Object trinoNativeValue)
    {
        return switch (type.kind()) {
            case DOUBLE -> (double) trinoNativeValue == 0;
            case FLOAT -> intBitsToFloat(toIntExact((long) trinoNativeValue)) == 0;
            default -> false;
        };
    }

    /// Trino equates signed zeros, while Cassandra stores them as different keys and orders -0.0 before 0.0.
    public static Object floatingPointZero(CassandraType type, boolean negative)
    {
        return switch (type.kind()) {
            case DOUBLE -> negative ? -0.0 : 0.0;
            case FLOAT -> (long) floatToRawIntBits(negative ? -0.0f : 0.0f);
            default -> throw new IllegalArgumentException("Not a floating point type: " + type.kind());
        };
    }

    // TODO unify with getColumnValueForCql
    public String toCqlLiteral(CassandraType type, Object trinoNativeValue)
    {
        CassandraType.Kind kind = type.kind();
        return switch (kind) {
            case ASCII, TEXT, VARCHAR -> quoteStringLiteral(((Slice) trinoNativeValue).toStringUtf8());
            case VARINT -> ((Slice) trinoNativeValue).toStringUtf8();
            case FLOAT -> Float.toString(intBitsToFloat(toIntExact((long) trinoNativeValue)));
            case UUID, TIMEUUID -> trinoUuidToJavaUuid((Slice) trinoNativeValue).toString();
            case INET -> quoteStringLiteral(toAddrString((InetAddress) getJavaValue(kind, trinoNativeValue)));
            case BLOB -> Bytes.toHexString(((Slice) trinoNativeValue).getBytes());
            case BIGINT, BOOLEAN, COUNTER, DECIMAL, DOUBLE, INT, SMALLINT, TINYINT -> trinoNativeValue.toString();
            case DATE -> quoteStringLiteral(LocalDate.ofEpochDay((long) trinoNativeValue).toString());
            case TIME -> quoteStringLiteral(LocalTime.ofNanoOfDay(roundDiv((long) trinoNativeValue, PICOSECONDS_PER_NANOSECOND)).toString());
            case TIMESTAMP -> String.valueOf(unpackMillisUtc((long) trinoNativeValue));
            case CUSTOM, LIST, MAP, SET, TUPLE, UDT -> throw new IllegalArgumentException("Unsupported type for CQL literal: " + kind);
        };
    }

    private String objectToJson(Object cassandraValue, DataType dataType)
    {
        CassandraType cassandraType = toCassandraType(dataType)
                .orElseThrow(() -> new IllegalStateException("Unsupported type: " + dataType));

        return switch (cassandraType.kind()) {
            case ASCII, TEXT, VARCHAR, UUID, TIMEUUID, TIME, TIMESTAMP, DATE, INET, VARINT, TUPLE -> quoteStringLiteralForJson(cassandraValue.toString());
            case UDT -> quoteStringLiteralForJson(((UdtValue) cassandraValue).getFormattedContents());
            case BLOB, CUSTOM -> quoteStringLiteralForJson(Bytes.toHexString((ByteBuffer) cassandraValue));
            case SMALLINT, TINYINT, INT, BIGINT, COUNTER, BOOLEAN, DOUBLE, FLOAT, DECIMAL -> cassandraValue.toString();
            case LIST -> {
                checkArgument(dataType instanceof ListType, "Expected to deal with an instance of %s class, got: %s", ListType.class, dataType);
                ListType listType = (ListType) dataType;
                yield buildArrayValue((Collection<?>) cassandraValue, listType.getElementType());
            }
            case SET -> {
                checkArgument(dataType instanceof SetType, "Expected to deal with an instance of %s class, got: %s", SetType.class, dataType);
                SetType setType = (SetType) dataType;
                yield buildArrayValue((Collection<?>) cassandraValue, setType.getElementType());
            }
            case MAP -> {
                checkArgument(dataType instanceof MapType, "Expected to deal with an instance of %s class, got: %s", MapType.class, dataType);
                MapType mapType = (MapType) dataType;
                yield buildMapValue((Map<?, ?>) cassandraValue, mapType.getKeyType(), mapType.getValueType());
            }
        };
    }

    public Object getJavaValue(CassandraType.Kind kind, Object trinoNativeValue)
    {
        return switch (kind) {
            case ASCII, TEXT, VARCHAR -> ((Slice) trinoNativeValue).toStringUtf8();
            case BIGINT, BOOLEAN, DOUBLE, COUNTER -> trinoNativeValue;
            case INET -> {
                try {
                    yield InetAddress.getByAddress(((Slice) trinoNativeValue).getBytes());
                }
                catch (UnknownHostException e) {
                    throw new TrinoException(INVALID_CAST_ARGUMENT, "Invalid IP address binary length: " + ((Slice) trinoNativeValue).length(), e);
                }
            }
            case INT, SMALLINT, TINYINT -> ((Long) trinoNativeValue).intValue();
            // conversion can result in precision lost
            case FLOAT -> intBitsToFloat(((Long) trinoNativeValue).intValue());
            // conversion can result in precision lost
            // Trino uses double for decimal, so to keep the floating point precision, convert it to string.
            // Otherwise partition id doesn't match
            case DECIMAL -> new BigDecimal(trinoNativeValue.toString());
            case TIME -> LocalTime.ofNanoOfDay(roundDiv((long) trinoNativeValue, PICOSECONDS_PER_NANOSECOND));
            case TIMESTAMP -> Instant.ofEpochMilli(unpackMillisUtc((Long) trinoNativeValue));
            case DATE -> LocalDate.ofEpochDay((Long) trinoNativeValue);
            case UUID, TIMEUUID -> trinoUuidToJavaUuid((Slice) trinoNativeValue);
            case BLOB, CUSTOM, TUPLE, UDT -> ((Slice) trinoNativeValue).toStringUtf8();
            case VARINT -> new BigInteger(((Slice) trinoNativeValue).toStringUtf8());
            case SET, LIST, MAP -> throw new IllegalStateException("Back conversion not implemented for " + this);
        };
    }

    public boolean isFullySupported(DataType dataType)
    {
        if (toCassandraType(dataType).isEmpty()) {
            return false;
        }

        return switch (dataType) {
            case UserDefinedType userDefinedType -> userDefinedType.getFieldTypes().stream().allMatch(this::isFullySupported);
            case MapType mapType -> Arrays.stream(new DataType[] {mapType.getKeyType(), mapType.getValueType()}).allMatch(this::isFullySupported);
            case ListType listType -> isFullySupported(listType.getElementType());
            case TupleType tupleType -> tupleType.getComponentTypes().stream().allMatch(this::isFullySupported);
            case SetType setType -> isFullySupported(setType.getElementType());
            default -> true;
        };
    }

    public CassandraType toCassandraType(Type type, ProtocolVersion protocolVersion)
    {
        if (type.equals(BooleanType.BOOLEAN)) {
            return CassandraTypes.BOOLEAN;
        }
        if (type.equals(BigintType.BIGINT)) {
            return CassandraTypes.BIGINT;
        }
        if (type.equals(IntegerType.INTEGER)) {
            return CassandraTypes.INT;
        }
        if (type.equals(SmallintType.SMALLINT)) {
            return CassandraTypes.SMALLINT;
        }
        if (type.equals(TinyintType.TINYINT)) {
            return CassandraTypes.TINYINT;
        }
        if (type.equals(DoubleType.DOUBLE)) {
            return CassandraTypes.DOUBLE;
        }
        if (type.equals(RealType.REAL)) {
            return CassandraTypes.FLOAT;
        }
        if (type instanceof VarcharType) {
            return CassandraTypes.TEXT;
        }
        if (type.equals(DateType.DATE)) {
            return protocolVersion.getCode() <= ProtocolVersion.V3.getCode()
                    ? CassandraTypes.TEXT
                    : CassandraTypes.DATE;
        }
        if (type.equals(VarbinaryType.VARBINARY)) {
            return CassandraTypes.BLOB;
        }
        if (type.equals(TimeType.TIME_NANOS)) {
            return CassandraTypes.TIME;
        }
        if (type.equals(TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS)) {
            return CassandraTypes.TIMESTAMP;
        }
        if (type.equals(UuidType.UUID)) {
            return CassandraTypes.UUID;
        }
        if (type.equals(ipAddressType)) {
            return primitiveType(
                    CassandraType.Kind.INET,
                    ipAddressType);
        }
        throw new TrinoException(NOT_SUPPORTED, "Unsupported type: " + type);
    }

    public boolean isIpAddressType(Type type)
    {
        return type.equals(ipAddressType);
    }

    // This is a copy of IpAddressOperators.castFromVarcharToIpAddress method
    private static Slice castFromVarcharToIpAddress(Slice slice)
    {
        byte[] address;
        try {
            address = InetAddress.ofLiteral(slice.toStringUtf8()).getAddress();
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Cannot cast value to IPADDRESS: " + slice.toStringUtf8());
        }

        byte[] bytes;
        if (address.length == 4) {
            bytes = new byte[16];
            bytes[10] = (byte) 0xFF;
            bytes[11] = (byte) 0xFF;
            arraycopy(address, 0, bytes, 12, 4);
        }
        else if (address.length == 16) {
            bytes = address;
        }
        else {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Invalid InetAddress length: " + address.length);
        }

        return wrappedBuffer(bytes);
    }
}
