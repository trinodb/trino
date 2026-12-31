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
package io.trino.parquet.writer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ObjectArrays;
import io.trino.parquet.writer.valuewriter.BigintValueWriter;
import io.trino.parquet.writer.valuewriter.BinaryValueWriter;
import io.trino.parquet.writer.valuewriter.BooleanValueWriter;
import io.trino.parquet.writer.valuewriter.DoubleValueWriter;
import io.trino.parquet.writer.valuewriter.FixedLenByteArrayLongDecimalValueWriter;
import io.trino.parquet.writer.valuewriter.FixedLenByteArrayShortDecimalValueWriter;
import io.trino.parquet.writer.valuewriter.Int32ShortDecimalValueWriter;
import io.trino.parquet.writer.valuewriter.Int96TimestampValueWriter;
import io.trino.parquet.writer.valuewriter.IntegerValueWriter;
import io.trino.parquet.writer.valuewriter.PrimitiveValueWriter;
import io.trino.parquet.writer.valuewriter.RealValueWriter;
import io.trino.parquet.writer.valuewriter.SmallintValueWriter;
import io.trino.parquet.writer.valuewriter.TimeMicrosValueWriter;
import io.trino.parquet.writer.valuewriter.TimestampMillisValueWriter;
import io.trino.parquet.writer.valuewriter.TimestampNanosValueWriter;
import io.trino.parquet.writer.valuewriter.TimestampTzMicrosValueWriter;
import io.trino.parquet.writer.valuewriter.TimestampTzMillisValueWriter;
import io.trino.parquet.writer.valuewriter.TimestampTzNanosValueWriter;
import io.trino.parquet.writer.valuewriter.TinyintValueWriter;
import io.trino.parquet.writer.valuewriter.TrinoValuesWriterFactory;
import io.trino.parquet.writer.valuewriter.UuidValueWriter;
import io.trino.parquet.writer.valuewriter.ValuesWriter;
import io.trino.spi.TrinoException;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.spi.variant.Header;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type.Repetition;
import org.joda.time.DateTimeZone;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.parquet.writer.ParquetWriter.SUPPORTED_BLOOM_FILTER_TYPES;
import static io.trino.parquet.writer.ShreddedVariantSchemaConverter.findShreddingSchema;
import static io.trino.parquet.writer.valuewriter.ColumnDescriptorValuesWriter.newDefinitionLevelWriter;
import static io.trino.parquet.writer.valuewriter.ColumnDescriptorValuesWriter.newRepetitionLevelWriter;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;

final class ParquetWriters
{
    private ParquetWriters() {}

    static PrimitiveValueWriter getValueWriter(ValuesWriter valuesWriter, Type type, PrimitiveType parquetType, Optional<DateTimeZone> parquetTimeZone)
    {
        if (BOOLEAN.equals(type)) {
            return new BooleanValueWriter(valuesWriter, parquetType);
        }
        if (INTEGER.equals(type)) {
            return new IntegerValueWriter(valuesWriter, parquetType);
        }
        if (SMALLINT.equals(type)) {
            return new SmallintValueWriter(valuesWriter, parquetType);
        }
        if (TINYINT.equals(type)) {
            return new TinyintValueWriter(valuesWriter, parquetType);
        }
        if (BIGINT.equals(type)) {
            return new BigintValueWriter(valuesWriter, parquetType);
        }
        if (type instanceof DecimalType decimalType) {
            if (parquetType.getPrimitiveTypeName() == INT32) {
                return new Int32ShortDecimalValueWriter(valuesWriter, type, parquetType);
            }
            if (parquetType.getPrimitiveTypeName() == INT64) {
                checkArgument(decimalType.isShort(), "type is not a short decimal");
                return new BigintValueWriter(valuesWriter, parquetType);
            }
            if (decimalType.isShort()) {
                return new FixedLenByteArrayShortDecimalValueWriter(valuesWriter, type, parquetType);
            }
            return new FixedLenByteArrayLongDecimalValueWriter(valuesWriter, type, parquetType);
        }
        if (DATE.equals(type)) {
            return new IntegerValueWriter(valuesWriter, parquetType);
        }
        if (TIME_MICROS.equals(type)) {
            verifyParquetType(type, parquetType, TimeLogicalTypeAnnotation.class, isTime(LogicalTypeAnnotation.TimeUnit.MICROS));
            return new TimeMicrosValueWriter(valuesWriter, parquetType);
        }
        if (type instanceof TimestampType) {
            if (parquetType.getPrimitiveTypeName().equals(PrimitiveTypeName.INT96)) {
                checkArgument(parquetTimeZone.isPresent(), "parquetTimeZone must be provided for INT96 timestamps");
                return new Int96TimestampValueWriter(valuesWriter, type, parquetType, parquetTimeZone.get());
            }
            if (TIMESTAMP_MILLIS.equals(type)) {
                verifyParquetType(type, parquetType, TimestampLogicalTypeAnnotation.class, isTimestamp(LogicalTypeAnnotation.TimeUnit.MILLIS));
                return new TimestampMillisValueWriter(valuesWriter, parquetType);
            }
            if (TIMESTAMP_MICROS.equals(type)) {
                verifyParquetType(type, parquetType, TimestampLogicalTypeAnnotation.class, isTimestamp(LogicalTypeAnnotation.TimeUnit.MICROS));
                return new BigintValueWriter(valuesWriter, parquetType);
            }
            if (TIMESTAMP_NANOS.equals(type)) {
                verifyParquetType(type, parquetType, TimestampLogicalTypeAnnotation.class, isTimestamp(LogicalTypeAnnotation.TimeUnit.NANOS));
                return new TimestampNanosValueWriter(valuesWriter, parquetType);
            }
        }

        if (TIMESTAMP_TZ_MILLIS.equals(type)) {
            return new TimestampTzMillisValueWriter(valuesWriter, parquetType);
        }
        if (TIMESTAMP_TZ_MICROS.equals(type)) {
            return new TimestampTzMicrosValueWriter(valuesWriter, parquetType);
        }
        if (TIMESTAMP_TZ_NANOS.equals(type)) {
            return new TimestampTzNanosValueWriter(valuesWriter, parquetType);
        }
        if (DOUBLE.equals(type)) {
            return new DoubleValueWriter(valuesWriter, parquetType);
        }
        if (REAL.equals(type)) {
            return new RealValueWriter(valuesWriter, parquetType);
        }
        if (type instanceof VarcharType || type instanceof CharType || type instanceof VarbinaryType) {
            // Binary writer is suitable also for char data, as UTF-8 encoding is used on both sides.
            return new BinaryValueWriter(valuesWriter, parquetType);
        }
        if (type instanceof UuidType) {
            return new UuidValueWriter(valuesWriter, parquetType);
        }
        throw new TrinoException(NOT_SUPPORTED, format("Unsupported type for Parquet writer: %s", type));
    }

    static List<ColumnWriter> getColumnWriters(
            MessageType messageType,
            Map<List<String>, Type> trinoTypes,
            CompressionCodec compressionCodec,
            CompressionBuffers compressionBuffers,
            ParquetWriterOptions writerOptions,
            Optional<DateTimeZone> parquetTimeZone)
    {
        TrinoValuesWriterFactory valuesWriterFactory = new TrinoValuesWriterFactory(writerOptions);
        WriteBuilder writeBuilder = new WriteBuilder(
                messageType,
                trinoTypes,
                valuesWriterFactory,
                compressionCodec,
                compressionBuffers,
                writerOptions,
                parquetTimeZone);
        ParquetTypeVisitor.visit(messageType, writeBuilder);
        return writeBuilder.build();
    }

    private static class WriteBuilder
            extends ParquetTypeVisitor<ColumnWriter>
    {
        private final MessageType type;
        private final Map<List<String>, Type> trinoTypes;
        private final TrinoValuesWriterFactory valuesWriterFactory;
        private final CompressionCodec compressionCodec;
        private final CompressionBuffers compressionBuffers;
        private final int maxPageSize;
        private final boolean pageIndexEnabled;
        private final int pageValueCountLimit;
        private final Set<String> bloomFilterColumns;
        private final Optional<DateTimeZone> parquetTimeZone;
        private final ImmutableList.Builder<ColumnWriter> builder = ImmutableList.builder();
        private final int maxBloomFilterSize;
        private final double bloomFilterFpp;

        WriteBuilder(
                MessageType messageType,
                Map<List<String>, Type> trinoTypes,
                TrinoValuesWriterFactory valuesWriterFactory,
                CompressionCodec compressionCodec,
                CompressionBuffers compressionBuffers,
                ParquetWriterOptions writerOptions,
                Optional<DateTimeZone> parquetTimeZone)
        {
            this.type = requireNonNull(messageType, "messageType is null");
            this.trinoTypes = requireNonNull(trinoTypes, "trinoTypes is null");
            this.valuesWriterFactory = requireNonNull(valuesWriterFactory, "valuesWriterFactory is null");
            this.compressionCodec = requireNonNull(compressionCodec, "compressionCodec is null");
            this.compressionBuffers = requireNonNull(compressionBuffers, "compressionBuffers is null");
            this.pageIndexEnabled = writerOptions.isPageIndexEnabled();
            this.maxPageSize = writerOptions.getMaxPageSize();
            this.pageValueCountLimit = writerOptions.getMaxPageValueCount();
            this.maxBloomFilterSize = writerOptions.getMaxBloomFilterSize();
            this.bloomFilterColumns = requireNonNull(writerOptions.getBloomFilterColumns(), "bloomFilterColumns is null");
            this.bloomFilterFpp = writerOptions.getBLoomFilterFpp();
            this.parquetTimeZone = requireNonNull(parquetTimeZone, "parquetTimeZone is null");
        }

        List<ColumnWriter> build()
        {
            return builder.build();
        }

        @Override
        public ColumnWriter message(MessageType message, List<ColumnWriter> fields)
        {
            builder.addAll(fields);
            return super.message(message, fields);
        }

        @Override
        public ColumnWriter struct(GroupType struct, List<ColumnWriter> fields)
        {
            String[] path = currentPath();
            int fieldDefinitionLevel = type.getMaxDefinitionLevel(path);
            return new StructColumnWriter(ImmutableList.copyOf(fields), fieldDefinitionLevel);
        }

        @Override
        public ColumnWriter list(GroupType array, ColumnWriter element)
        {
            String[] path = currentPath();
            int fieldDefinitionLevel = type.getMaxDefinitionLevel(path);
            int fieldRepetitionLevel = type.getMaxRepetitionLevel(path);
            return new ArrayColumnWriter(element, fieldDefinitionLevel, fieldRepetitionLevel);
        }

        @Override
        public ColumnWriter map(GroupType map, ColumnWriter key, ColumnWriter value)
        {
            String[] path = currentPath();
            int fieldDefinitionLevel = type.getMaxDefinitionLevel(path);
            int fieldRepetitionLevel = type.getMaxRepetitionLevel(path);
            return new MapColumnWriter(key, value, fieldDefinitionLevel, fieldRepetitionLevel);
        }

        @Override
        public ColumnWriter variant(GroupType variant)
        {
            checkArgument(
                    LogicalTypeAnnotation.variantType(Header.VERSION).equals(variant.getLogicalTypeAnnotation()),
                    "VARIANT group must be annotated with VARIANT logical type: %s",
                    variant);
            org.apache.parquet.schema.Type metadataType = variant.getType("metadata");
            org.apache.parquet.schema.Type valueType = variant.getType("value");

            PrimitiveType metadataPrimitive = metadataType.asPrimitiveType();
            PrimitiveType valuePrimitive = valueType.asPrimitiveType();

            checkArgument(
                    metadataPrimitive.getPrimitiveTypeName() == PrimitiveTypeName.BINARY,
                    "VARIANT metadata field must be binary: %s",
                    metadataPrimitive);
            checkArgument(
                    valuePrimitive.getPrimitiveTypeName() == PrimitiveTypeName.BINARY,
                    "VARIANT value field must be binary: %s",
                    valuePrimitive);

            checkArgument(
                    metadataPrimitive.getRepetition() == Repetition.REQUIRED,
                    "VARIANT metadata field must be required: %s",
                    metadataPrimitive);

            String[] path = currentPath();
            ColumnWriter metadataColumnWriter = primitive(metadataPrimitive, ObjectArrays.concat(path, "metadata"), VARBINARY);
            int fieldDefinitionLevel = type.getMaxDefinitionLevel(path);

            Optional<VariantShreddingSchema> shreddingSchema = findShreddingSchema(variant);
            if (shreddingSchema.isPresent()) {
                List<ColumnWriter> columnWriters = ImmutableList.<ColumnWriter>builder()
                        .add(metadataColumnWriter)
                        .addAll(shreddedValue(variant, path, shreddingSchema.orElseThrow()))
                        .build();
                return new ShreddedVariantColumnWriter(new StructColumnWriter(columnWriters, fieldDefinitionLevel), shreddingSchema.orElseThrow());
            }

            checkArgument(
                    variant.getFieldCount() == 2,
                    "VARIANT must only have the fields metadata and value when it is not shredded: %s",
                    variant);
            checkArgument(
                    valuePrimitive.getRepetition() == Repetition.REQUIRED,
                    "VARIANT value field must be required when the variant is not shredded: %s",
                    valuePrimitive);
            ColumnWriter valueColumnWriter = primitive(valuePrimitive, ObjectArrays.concat(path, "value"), VARBINARY);
            return new VariantColumnWriter(metadataColumnWriter, valueColumnWriter, fieldDefinitionLevel);
        }

        /// Returns the writers for the untyped and the typed value in the group. The groups of object fields are required, so
        /// they do not have a definition level, and the writer of the object writes the columns of all fields.
        private List<ColumnWriter> shreddedValue(GroupType group, String[] path, VariantShreddingSchema schema)
        {
            ColumnWriter untypedValue = primitive(group.getType("value").asPrimitiveType(), ObjectArrays.concat(path, "value"), VARBINARY);
            String[] typedPath = ObjectArrays.concat(path, "typed_value");
            return switch (schema) {
                case UntypedSchema _ -> ImmutableList.of(untypedValue);
                case PrimitiveSchema(Type trinoType, _) -> ImmutableList.of(untypedValue, primitive(group.getType("typed_value").asPrimitiveType(), typedPath, trinoType));
                case ObjectSchema objectSchema -> {
                    GroupType object = group.getType("typed_value").asGroupType();
                    ImmutableList.Builder<ColumnWriter> fields = ImmutableList.builder();
                    for (ObjectSchema.Field field : objectSchema.fields()) {
                        String name = field.name().toStringUtf8();
                        fields.addAll(shreddedValue(object.getType(name).asGroupType(), ObjectArrays.concat(typedPath, name), field.schema()));
                    }
                    yield ImmutableList.of(untypedValue, new StructColumnWriter(fields.build(), type.getMaxDefinitionLevel(typedPath)));
                }
                case ArraySchema(VariantShreddingSchema elementSchema, _) -> {
                    GroupType list = group.getType("typed_value").asGroupType().getType(0).asGroupType();
                    String[] listPath = ObjectArrays.concat(typedPath, list.getName());
                    String[] elementPath = ObjectArrays.concat(listPath, list.getFieldName(0));
                    ColumnWriter element = new StructColumnWriter(shreddedValue(list.getType(0).asGroupType(), elementPath, elementSchema), type.getMaxDefinitionLevel(elementPath));
                    yield ImmutableList.of(untypedValue, new ArrayColumnWriter(element, type.getMaxDefinitionLevel(listPath), type.getMaxRepetitionLevel(listPath)));
                }
            };
        }

        @Override
        public ColumnWriter primitive(PrimitiveType primitive)
        {
            String[] path = currentPath();
            Type trinoType = requireNonNull(trinoTypes.get(ImmutableList.copyOf(path)), "Trino type is null");
            return primitive(primitive, path, trinoType);
        }

        private PrimitiveColumnWriter primitive(PrimitiveType primitive, String[] path, Type trinoType)
        {
            int fieldDefinitionLevel = type.getMaxDefinitionLevel(path);
            int fieldRepetitionLevel = type.getMaxRepetitionLevel(path);
            ColumnDescriptor columnDescriptor = new ColumnDescriptor(path, primitive, fieldRepetitionLevel, fieldDefinitionLevel);
            Optional<FoldingBloomFilter> bloomFilter = createBloomFilter(bloomFilterColumns, maxBloomFilterSize, bloomFilterFpp, columnDescriptor, trinoType);
            return new PrimitiveColumnWriter(
                    columnDescriptor,
                    getValueWriter(valuesWriterFactory.newValuesWriter(columnDescriptor, bloomFilter.map(FoldingBloomFilter::filter)), trinoType, columnDescriptor.getPrimitiveType(), parquetTimeZone),
                    newDefinitionLevelWriter(columnDescriptor, maxPageSize),
                    newRepetitionLevelWriter(columnDescriptor, maxPageSize),
                    compressionCodec,
                    compressionBuffers,
                    maxPageSize,
                    pageValueCountLimit,
                    pageIndexEnabled,
                    bloomFilter);
        }

        private String[] currentPath()
        {
            String[] path = new String[fieldNames.size()];
            if (!fieldNames.isEmpty()) {
                Iterator<String> iter = fieldNames.descendingIterator();
                for (int i = 0; iter.hasNext(); i += 1) {
                    path[i] = iter.next();
                }
            }
            return path;
        }

        private static Optional<FoldingBloomFilter> createBloomFilter(Set<String> bloomFilterColumns, int maxBloomFilterSize, double bloomFilterFpp, ColumnDescriptor columnDescriptor, Type colummType)
        {
            if (!SUPPORTED_BLOOM_FILTER_TYPES.contains(colummType)) {
                return Optional.empty();
            }
            String dotPath = String.join(".", columnDescriptor.getPath());
            if (bloomFilterColumns.contains(dotPath)) {
                return Optional.of(new FoldingBloomFilter(maxBloomFilterSize, bloomFilterFpp));
            }
            return Optional.empty();
        }
    }

    private static <T> void verifyParquetType(Type type, PrimitiveType parquetType, Class<T> annotationType, Predicate<T> predicate)
    {
        checkArgument(
                annotationType.isInstance(parquetType.getLogicalTypeAnnotation()) &&
                        predicate.test(annotationType.cast(parquetType.getLogicalTypeAnnotation())),
                "Wrong Parquet type '%s' for Trino type '%s'",
                parquetType,
                type);
    }

    private static Predicate<TimeLogicalTypeAnnotation> isTime(LogicalTypeAnnotation.TimeUnit precision)
    {
        requireNonNull(precision, "precision is null");
        return annotation -> annotation.getUnit() == precision &&
                // isAdjustedToUTC=false indicates Local semantics (timestamps not normalized to UTC)
                !annotation.isAdjustedToUTC();
    }

    private static Predicate<TimestampLogicalTypeAnnotation> isTimestamp(LogicalTypeAnnotation.TimeUnit precision)
    {
        requireNonNull(precision, "precision is null");
        return annotation -> annotation.getUnit() == precision &&
                // isAdjustedToUTC=false indicates Local semantics (timestamps not normalized to UTC)
                !annotation.isAdjustedToUTC();
    }
}
