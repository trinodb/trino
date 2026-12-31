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
package io.trino.parquet;

import com.google.common.collect.ImmutableList;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.Slices.utf8Slice;
import static java.util.Objects.requireNonNull;

/// The columns for one value of a variant: the root value, a shredded object field, or a shredded array element. The value
/// is in the untyped column in binary form, in the typed columns, or for a partially shredded object, in both.
///
/// Definition levels are the levels at which a Parquet group is present.
public sealed interface VariantValueField
{
    /// Describes the typed columns. The schema is created with the field, so all blocks read from a file share it.
    VariantShreddingSchema schema();

    Optional<PrimitiveField> untypedValue();

    record UntypedField(PrimitiveField field)
            implements VariantValueField
    {
        public UntypedField
        {
            requireNonNull(field, "field is null");
        }

        @Override
        public VariantShreddingSchema schema()
        {
            return UntypedSchema.INSTANCE;
        }

        @Override
        public Optional<PrimitiveField> untypedValue()
        {
            return Optional.of(field);
        }
    }

    record TypedPrimitiveField(PrimitiveSchema schema, Optional<PrimitiveField> untypedValue, PrimitiveField typedValue)
            implements VariantValueField
    {
        public TypedPrimitiveField
        {
            requireNonNull(schema, "schema is null");
            requireNonNull(untypedValue, "untypedValue is null");
            requireNonNull(typedValue, "typedValue is null");
            checkUntypedValue(schema, untypedValue);
            checkArgument(typedValue.getType().equals(schema.typedValueType()), "typedValue has type %s, but schema is %s", typedValue.getType(), schema);
        }
    }

    /// @param fields the fields of the object, in the order of [ObjectSchema#fields()]
    record TypedObjectField(ObjectSchema schema, Optional<PrimitiveField> untypedValue, int definitionLevel, List<VariantValueField> fields)
            implements VariantValueField
    {
        public TypedObjectField
        {
            requireNonNull(schema, "schema is null");
            requireNonNull(untypedValue, "untypedValue is null");
            fields = ImmutableList.copyOf(fields);
            checkUntypedValue(schema, untypedValue);
            checkArgument(definitionLevel >= 0, "definitionLevel is negative");
            checkArgument(!fields.isEmpty(), "fields is empty");
            checkArgument(
                    fields.stream().map(VariantValueField::schema).toList().equals(schema.fields().stream().map(ObjectSchema.Field::schema).toList()),
                    "fields do not match schema %s",
                    schema);
        }

        public Optional<VariantValueField> field(String name)
        {
            int index = schema.fieldIndex(utf8Slice(name));
            return index < 0 ? Optional.empty() : Optional.of(fields.get(index));
        }
    }

    /// @param definitionLevel the level of the list, which may be empty
    /// @param elementDefinitionLevel the level of the repeated group inside the list, which is present for every element
    record TypedArrayField(ArraySchema schema, Optional<PrimitiveField> untypedValue, int definitionLevel, int elementDefinitionLevel, VariantValueField element)
            implements VariantValueField
    {
        public TypedArrayField
        {
            requireNonNull(schema, "schema is null");
            requireNonNull(untypedValue, "untypedValue is null");
            requireNonNull(element, "element is null");
            checkUntypedValue(schema, untypedValue);
            checkArgument(definitionLevel >= 0, "definitionLevel is negative");
            checkArgument(elementDefinitionLevel > definitionLevel, "elementDefinitionLevel must be greater than definitionLevel");
            checkArgument(element.schema().equals(schema.elementSchema()), "element does not match schema %s", schema);
        }
    }

    private static void checkUntypedValue(VariantShreddingSchema schema, Optional<PrimitiveField> untypedValue)
    {
        checkArgument(untypedValue.isPresent() == schema.hasUntypedValue(), "untypedValue does not match schema %s", schema);
    }
}
