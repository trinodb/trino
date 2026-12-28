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

import com.google.common.collect.ImmutableSet;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.iceberg.mapping.MappedField;
import org.apache.iceberg.mapping.MappedFields;
import org.apache.iceberg.mapping.NameMapping;
import org.junit.jupiter.api.Test;

import static io.trino.plugin.iceberg.util.AvroNameMapping.withFileFieldNames;
import static org.assertj.core.api.Assertions.assertThat;

public class TestAvroNameMapping
{
    @Test
    public void testMixedCaseFieldsTakeOnlyFileSpelling()
    {
        Schema fileSchema = SchemaBuilder.record("table").fields()
                .name("Outer").type(SchemaBuilder.record("outer").fields()
                        .name("Inner").type(SchemaBuilder.record("inner").fields()
                                .requiredInt("Leaf")
                                .endRecord()).noDefault()
                        .endRecord()).noDefault()
                .requiredInt("exact")
                .endRecord();
        NameMapping nameMapping = NameMapping.of(
                MappedField.of(1, "outer", MappedFields.of(
                        MappedField.of(2, "inner", MappedFields.of(
                                MappedField.of(3, "leaf"))))),
                MappedField.of(4, ImmutableSet.of("exact", "old")));

        NameMapping fileNameMapping = withFileFieldNames(nameMapping, fileSchema);

        // Keeping the original names would double the names Iceberg indexes at each nested level
        assertThat(fileNameMapping.asMappedFields()).isEqualTo(MappedFields.of(
                MappedField.of(1, "Outer", MappedFields.of(
                        MappedField.of(2, "Inner", MappedFields.of(
                                MappedField.of(3, "Leaf"))))),
                MappedField.of(4, ImmutableSet.of("exact", "old"))));
        assertThat(fileNameMapping.find("Outer", "Inner", "Leaf").id()).isEqualTo(3);
    }
}
