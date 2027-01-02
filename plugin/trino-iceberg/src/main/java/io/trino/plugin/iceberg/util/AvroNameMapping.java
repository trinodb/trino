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
package io.trino.plugin.iceberg.util;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ListMultimap;
import jakarta.annotation.Nullable;
import org.apache.avro.LogicalType;
import org.apache.avro.Schema;
import org.apache.iceberg.avro.AvroSchemaUtil;
import org.apache.iceberg.mapping.MappedField;
import org.apache.iceberg.mapping.MappedFields;
import org.apache.iceberg.mapping.NameMapping;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Sets.newIdentityHashSet;
import static java.util.Locale.ENGLISH;

public final class AvroNameMapping
{
    // Iceberg's logical type for an array of key and value records
    private static final String LOGICAL_MAP = "map";

    private AvroNameMapping() {}

    /**
     * Replaces the names of each mapped field that an Avro file field matches only ignoring case with the spellings
     * this file uses for it. Iceberg's Avro reader looks up the file's own field names in the mapping, so lowercasing
     * both sides, as the ORC reader does, is not enough. The original names are dropped rather than kept, because
     * Iceberg indexes every combination of names across nested levels. A field keeps its names when the file matches
     * it only exactly, when several mapped fields match a file field ignoring case, or when another file field matches
     * the same mapped field.
     */
    public static NameMapping withFileFieldNames(NameMapping nameMapping, Schema fileSchema)
    {
        // Keyed by mapped field instance, because MappedField hashing walks its whole nested mapping, and fields at different paths can be equal
        IdentityHashMap<MappedField, Set<String>> fileFieldNames = new IdentityHashMap<>();
        Set<MappedField> respelledFields = newIdentityHashSet();
        Set<MappedField> refusedFields = newIdentityHashSet();
        collectFileFieldNames(fileSchema, nameMapping.asMappedFields(), fileFieldNames, respelledFields, refusedFields);

        // Several file records can reach the same mapped field. A field is respelled only if no file record that reaches
        // it matches it ambiguously, so the result never reads worse than an exact lookup.
        fileFieldNames.keySet().removeIf(field -> !respelledFields.contains(field) || refusedFields.contains(field));
        if (fileFieldNames.isEmpty()) {
            return nameMapping;
        }
        return NameMapping.of(replaceNames(nameMapping.asMappedFields(), fileFieldNames));
    }

    // Follows the paths Iceberg's ApplyNameMapping looks up while it walks the Avro file schema
    private static void collectFileFieldNames(
            Schema schema,
            @Nullable MappedFields mapping,
            IdentityHashMap<MappedField, Set<String>> fileFieldNames,
            Set<MappedField> respelledFields,
            Set<MappedField> refusedFields)
    {
        if (mapping == null) {
            return;
        }
        switch (schema.getType()) {
            case RECORD -> collectRecordFieldNames(schema, mapping, fileFieldNames, respelledFields, refusedFields);
            case UNION -> schema.getTypes().forEach(type -> collectFileFieldNames(type, mapping, fileFieldNames, respelledFields, refusedFields));
            case ARRAY -> {
                if (isLogicalMap(schema)) {
                    // A map with non-string keys is an array of key and value records, whose fields are looked up at the map's level
                    collectFileFieldNames(schema.getElementType(), mapping, fileFieldNames, respelledFields, refusedFields);
                }
                else {
                    collectFileFieldNames(schema.getElementType(), childMapping(mapping, "element", fileFieldNames), fileFieldNames, respelledFields, refusedFields);
                }
            }
            case MAP -> collectFileFieldNames(schema.getValueType(), childMapping(mapping, "value", fileFieldNames), fileFieldNames, respelledFields, refusedFields);
            default -> {}
        }
    }

    private static void collectRecordFieldNames(
            Schema record,
            MappedFields mapping,
            IdentityHashMap<MappedField, Set<String>> fileFieldNames,
            Set<MappedField> respelledFields,
            Set<MappedField> refusedFields)
    {
        MappedFieldLookup lookup = new MappedFieldLookup(mapping);
        List<Schema.Field> fields = record.getFields();
        List<MappedField> matches = new ArrayList<>(fields.size());
        IdentityHashMap<MappedField, Integer> matchCounts = new IdentityHashMap<>();
        for (Schema.Field field : fields) {
            MappedField mappedField = lookup.find(field.name());
            matches.add(mappedField);
            if (mappedField != null) {
                matchCounts.merge(mappedField, 1, Integer::sum);
            }
        }

        for (int i = 0; i < fields.size(); i++) {
            Schema.Field field = fields.get(i);
            MappedField mappedField = matches.get(i);
            if (mappedField == null) {
                continue;
            }
            if (!mappedField.names().contains(field.name())) {
                if (matchCounts.get(mappedField) > 1) {
                    // Another file field also matches this mapped field, and respelling it would give both the same ID
                    refusedFields.add(mappedField);
                    continue;
                }
                respelledFields.add(mappedField);
            }
            // Exact spellings are kept too, in case another file record respells the same mapped field
            fileFieldNames.computeIfAbsent(mappedField, _ -> new HashSet<>()).add(field.name());
            collectFileFieldNames(field.schema(), mappedField.nestedMapping(), fileFieldNames, respelledFields, refusedFields);
        }
    }

    private static boolean isLogicalMap(Schema array)
    {
        // Check the property, because Avro reports the logical type only after Iceberg has registered it, and only when the element is a key and value record
        return LOGICAL_MAP.equals(array.getProp(LogicalType.LOGICAL_TYPE_PROP)) && AvroSchemaUtil.isKeyValueSchema(array.getElementType());
    }

    @Nullable
    private static MappedFields childMapping(MappedFields mapping, String name, IdentityHashMap<MappedField, Set<String>> fileFieldNames)
    {
        for (MappedField field : mapping.fields()) {
            if (field.names().contains(name)) {
                // The reader looks up this name too, so a file record that respells the same mapped field must keep it
                fileFieldNames.computeIfAbsent(field, _ -> new HashSet<>()).add(name);
                return field.nestedMapping();
            }
        }
        return null;
    }

    @Nullable
    private static MappedFields replaceNames(@Nullable MappedFields mapping, IdentityHashMap<MappedField, Set<String>> fileFieldNames)
    {
        if (mapping == null) {
            return null;
        }
        return MappedFields.of(mapping.fields().stream()
                .map(field -> MappedField.of(
                        field.id(),
                        fileFieldNames.getOrDefault(field, field.names()),
                        replaceNames(field.nestedMapping(), fileFieldNames)))
                .collect(toImmutableList()));
    }

    private static class MappedFieldLookup
    {
        private final Map<String, MappedField> fieldsByName = new HashMap<>();
        private final ListMultimap<String, MappedField> fieldsByLowercaseName = ArrayListMultimap.create();

        public MappedFieldLookup(MappedFields mapping)
        {
            for (MappedField field : mapping.fields()) {
                field.names().forEach(name -> fieldsByName.putIfAbsent(name, field));
                // A field named both foo and FOO counts once for foo
                field.names().stream()
                        .map(name -> name.toLowerCase(ENGLISH))
                        .distinct()
                        .forEach(name -> fieldsByLowercaseName.put(name, field));
            }
        }

        /**
         * Returns the mapped field with the exact name, or else the only mapped field whose name differs from it only by case.
         */
        @Nullable
        public MappedField find(String name)
        {
            MappedField field = fieldsByName.get(name);
            if (field != null) {
                return field;
            }
            List<MappedField> fields = fieldsByLowercaseName.get(name.toLowerCase(ENGLISH));
            if (fields.size() != 1) {
                return null;
            }
            return fields.getFirst();
        }
    }
}
