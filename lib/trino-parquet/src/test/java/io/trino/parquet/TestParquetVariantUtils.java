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

import io.trino.parquet.ParquetVariantUtils.ShreddedColumn;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.schema.GroupType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.parquet.ParquetVariantUtils.findShreddedColumn;
import static io.trino.parquet.ParquetVariantUtils.parseValueField;
import static io.trino.parquet.ParquetVariantUtils.pruneVariantType;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.apache.parquet.schema.MessageTypeParser.parseMessageType;
import static org.assertj.core.api.Assertions.assertThat;

class TestParquetVariantUtils
{
    private static final ParquetDataSourceId DATA_SOURCE_ID = new ParquetDataSourceId("test");

    @Test
    void testPruneVariantType()
    {
        String name = "optional group name { optional binary value; optional binary typed_value (STRING); }";
        String address = "optional group address { optional group typed_value { optional group city { optional binary typed_value (STRING); } optional group zip { optional int32 typed_value; } } }";
        String shredded = "optional group typed_value { %s }";
        GroupType variant = variantType(shredded.formatted(name + address));

        assertThat(prune(variant, List.of("name"))).isEqualTo(variantType(shredded.formatted(name)));
        assertThat(prune(variant, List.of("name"), List.of("address"))).isEqualTo(variant);
        assertThat(prune(variant, List.of("address", "city")))
                .isEqualTo(variantType(shredded.formatted("optional group address { optional group typed_value { optional group city { optional binary typed_value (STRING); } } }")));

        // One column of the object is kept, although no path needs it, because it states whether the variant is an object. This is the
        // untyped value next to a typed value, which is normally null, or else the smallest column.
        assertThat(prune(variant, List.of("missing"))).isEqualTo(variantType(shredded.formatted("optional group name { optional binary value; }")));
        assertThat(prune(variant, List.of("address", "missing")))
                .isEqualTo(variantType(shredded.formatted("optional group address { optional group typed_value { optional group zip { optional int32 typed_value; } } }")));
    }

    @Test
    void testFindShreddedColumn()
    {
        GroupType variant = variantType("optional group typed_value { optional group a { optional group typed_value { optional group b { optional binary value; optional int64 typed_value; } } } }");
        VariantValueField value = parseValueField(DATA_SOURCE_ID, variant).orElseThrow();

        ShreddedColumn column = findShreddedColumn(value, List.of("a", "b")).orElseThrow();
        assertThat(column.column().getPath()).containsExactly("v", "typed_value", "a", "typed_value", "b", "typed_value");
        assertThat(column.type()).isEqualTo(BIGINT);
        assertThat(column.untypedValues()).extracting(ColumnDescriptor::getPath)
                .containsExactly(new String[] {"v", "value"}, new String[] {"v", "typed_value", "a", "typed_value", "b", "value"});

        // An object, missing fields, and a field of a primitive value
        assertThat(findShreddedColumn(value, List.of("a"))).isEmpty();
        assertThat(findShreddedColumn(value, List.of("missing"))).isEmpty();
        assertThat(findShreddedColumn(value, List.of("a", "missing"))).isEmpty();
        assertThat(findShreddedColumn(value, List.of("a", "b", "c"))).isEmpty();
    }

    @Test
    void testParseInvalidVariantType()
    {
        assertThat(parseValueField(DATA_SOURCE_ID, variantType("optional int96 typed_value;"))).isEmpty();
        assertThat(parseValueField(DATA_SOURCE_ID, variantType("optional group typed_value { optional binary a; }"))).isEmpty();
    }

    @SafeVarargs
    private static GroupType prune(GroupType variant, List<String>... paths)
    {
        return pruneVariantType(variant, parseValueField(DATA_SOURCE_ID, variant).orElseThrow(), List.of(paths));
    }

    private static GroupType variantType(String typedValue)
    {
        return parseMessageType("message schema { optional group v { required binary metadata; optional binary value; " + typedValue + " } }").getType("v").asGroupType();
    }
}
