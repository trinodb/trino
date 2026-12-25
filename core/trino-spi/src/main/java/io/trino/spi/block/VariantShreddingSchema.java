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
package io.trino.spi.block;

import io.airlift.slice.Slice;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static java.util.Objects.requireNonNull;

/// Describes how the values of a shredded [VariantBlock] are split into typed columns, following the Parquet Variant
/// shredding specification. The columns themselves are held by the matching [ShreddedVariantNode] tree.
///
/// A schema is immutable, compares by value, and is meant to be shared by all blocks with the same layout.
public sealed interface VariantShreddingSchema
{
    /// Returns whether values that do not fit the typed column may be stored in binary form.
    boolean hasUntypedValue();

    /// Every value is stored in binary form. This is only used below the root, because a variant with an untyped root
    /// is not shredded.
    record UntypedSchema()
            implements VariantShreddingSchema
    {
        public static final UntypedSchema INSTANCE = new UntypedSchema();

        @Override
        public boolean hasUntypedValue()
        {
            return true;
        }
    }

    /// Values of a single primitive type are stored in a column of that type.
    ///
    /// The supported types are `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `REAL`, `DOUBLE`, `DECIMAL`, `DATE`,
    /// `VARBINARY`, `UUID`, `VARCHAR` without a length, `TIME(6)`, and `TIMESTAMP` with and without time zone in the
    /// precisions 6 and 9.
    record PrimitiveSchema(Type typedValueType, boolean hasUntypedValue)
            implements VariantShreddingSchema
    {
        public PrimitiveSchema
        {
            requireNonNull(typedValueType, "typedValueType is null");
            if (!isShreddable(typedValueType)) {
                throw new IllegalArgumentException("Variant values cannot be shredded as " + typedValueType);
            }
        }

        /// Returns whether values can be stored in a column of the type.
        public static boolean isShreddable(Type type)
        {
            return switch (type) {
                case BooleanType _, TinyintType _, SmallintType _, IntegerType _, BigintType _, RealType _, DoubleType _, DecimalType _, DateType _, VarbinaryType _, UuidType _ -> true;
                case TimeType timeType -> timeType.getPrecision() == 6;
                case TimestampType timestampType -> timestampType.getPrecision() == 6 || timestampType.getPrecision() == 9;
                case TimestampWithTimeZoneType timestampType -> timestampType.getPrecision() == 6 || timestampType.getPrecision() == 9;
                case VarcharType varcharType -> varcharType.isUnbounded();
                default -> false;
            };
        }
    }

    /// Selected fields of objects are stored in their own columns. Any other fields of the object are stored in binary
    /// form as a residual object.
    final class ObjectSchema
            implements VariantShreddingSchema
    {
        private final List<Field> fields;
        private final boolean hasUntypedValue;
        private final Map<Slice, Integer> fieldIndexes;
        private final int hashCode;

        /// @param fields the fields ordered by the UTF-8 bytes of their names. The field nodes of a
        ///         [ShreddedVariantNode.ObjectNode] must have the same order.
        public ObjectSchema(List<Field> fields, boolean hasUntypedValue)
        {
            this.fields = List.copyOf(requireNonNull(fields, "fields is null"));
            this.hasUntypedValue = hasUntypedValue;

            fieldIndexes = HashMap.newHashMap(this.fields.size());
            for (int index = 0; index < this.fields.size(); index++) {
                Slice name = this.fields.get(index).name();
                if (fieldIndexes.put(name, index) != null) {
                    throw new IllegalArgumentException("Duplicate field name: " + name.toStringUtf8());
                }
                if (index > 0 && this.fields.get(index - 1).name().compareTo(name) > 0) {
                    throw new IllegalArgumentException("Fields are not sorted by name: %s is before %s".formatted(this.fields.get(index - 1).name().toStringUtf8(), name.toStringUtf8()));
                }
            }
            this.hashCode = 31 * this.fields.hashCode() + Boolean.hashCode(hasUntypedValue);
        }

        /// Returns the fields ordered by the UTF-8 bytes of their names.
        public List<Field> fields()
        {
            return fields;
        }

        /// Returns the index in [#fields()] of the field, or -1 if the field does not have its own column.
        public int fieldIndex(Slice name)
        {
            return fieldIndexes.getOrDefault(requireNonNull(name, "name is null"), -1);
        }

        @Override
        public boolean hasUntypedValue()
        {
            return hasUntypedValue;
        }

        @Override
        public boolean equals(Object other)
        {
            if (this == other) {
                return true;
            }
            return other instanceof ObjectSchema that &&
                    hashCode == that.hashCode &&
                    hasUntypedValue == that.hasUntypedValue &&
                    fields.equals(that.fields);
        }

        @Override
        public int hashCode()
        {
            return hashCode;
        }

        @Override
        public String toString()
        {
            return "ObjectSchema[fields=%s, hasUntypedValue=%s]".formatted(fields, hasUntypedValue);
        }

        public record Field(Slice name, VariantShreddingSchema schema)
        {
            public Field
            {
                requireNonNull(name, "name is null");
                requireNonNull(schema, "schema is null");
            }

            @Override
            public String toString()
            {
                return "%s: %s".formatted(name.toStringUtf8(), schema);
            }
        }
    }

    /// The elements of arrays are stored contiguously, and are themselves shredded with the element schema.
    record ArraySchema(VariantShreddingSchema elementSchema, boolean hasUntypedValue)
            implements VariantShreddingSchema
    {
        public ArraySchema
        {
            requireNonNull(elementSchema, "elementSchema is null");
        }
    }
}
