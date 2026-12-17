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
package io.trino.hive.formats.avro.model;

import com.google.common.collect.ImmutableMap;
import io.trino.hive.formats.avro.model.SkipFieldRecordFieldReadAction.SkipAction;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.Map;

import static io.trino.hive.formats.avro.model.SkipFieldRecordFieldReadAction.createSkipActionForSchema;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSkipFieldRecordFieldReadAction
{
    private static final int SENTINEL = 42;

    private static final Schema NODE_SCHEMA = new Schema.Parser().parse(
            """
            {
              "type": "record",
              "name": "Node",
              "fields": [
                {"name": "name", "type": "string"},
                {"name": "children", "type": {"type": "array", "items": ["null", "Node"]}}
              ]
            }
            """);

    private static final Schema MUTUALLY_RECURSIVE_SCHEMA = new Schema.Parser().parse(
            """
            {
              "type": "record",
              "name": "A",
              "fields": [
                {"name": "id", "type": "long"},
                {"name": "b", "type": ["null", {
                  "type": "record",
                  "name": "B",
                  "fields": [
                    {"name": "label", "type": "string"},
                    {"name": "a", "type": ["null", "A"]},
                    {"name": "byKey", "type": {"type": "map", "values": "B"}}
                  ]
                }]}
              ]
            }
            """);

    private static final Schema LINKED_LIST_SCHEMA = new Schema.Parser().parse(
            """
            {
              "type": "record",
              "name": "Item",
              "fields": [
                {"name": "value", "type": "int"},
                {"name": "next", "type": ["null", "Item"]}
              ]
            }
            """);

    private static final Schema DIRECTORY_SCHEMA = new Schema.Parser().parse(
            """
            {
              "type": "record",
              "name": "Directory",
              "fields": [
                {"name": "name", "type": "string"},
                {"name": "entries", "type": {"type": "map", "values": "Directory"}}
              ]
            }
            """);

    private static final Schema SAME_NAME_DIFFERENT_NAMESPACE_SCHEMA = new Schema.Parser().parse(
            """
            {
              "type": "record",
              "name": "Outer",
              "fields": [
                {"name": "first", "type": {
                  "type": "record",
                  "name": "Node",
                  "namespace": "first",
                  "fields": [{"name": "value", "type": "int"}]
                }},
                {"name": "second", "type": {
                  "type": "record",
                  "name": "Node",
                  "namespace": "second",
                  "fields": [{"name": "label", "type": "string"}, {"name": "count", "type": "long"}]
                }}
              ]
            }
            """);

    private static final Schema REPEATED_RECORD_SCHEMA = new Schema.Parser().parse(
            """
            {
              "type": "record",
              "name": "Pair",
              "fields": [
                {"name": "left", "type": {"type": "record", "name": "Leaf", "fields": [{"name": "value", "type": "int"}]}},
                {"name": "right", "type": "Leaf"}
              ]
            }
            """);

    @Test
    public void testSelfRecursiveRecord()
            throws IOException
    {
        GenericRecord tree = node(
                "root",
                node("a", node("a1"), null, node("a3", node("a31"))),
                null,
                node("b"),
                node("c", null, null),
                node("d"));
        assertSkipsExactly(NODE_SCHEMA, tree);
    }

    @Test
    public void testMutuallyRecursiveRecords()
            throws IOException
    {
        Schema a = MUTUALLY_RECURSIVE_SCHEMA;
        Schema b = a.getField("b").schema().getTypes().get(1);

        GenericRecord innerB = new GenericData.Record(b);
        innerB.put("label", "inner");
        innerB.put("a", null);
        innerB.put("byKey", ImmutableMap.of());

        GenericRecord innerA = new GenericData.Record(a);
        innerA.put("id", 2L);
        innerA.put("b", null);

        GenericRecord outerB = new GenericData.Record(b);
        outerB.put("label", "outer");
        outerB.put("a", innerA);
        outerB.put("byKey", ImmutableMap.of("k1", innerB, "k2", innerB));

        GenericRecord outerA = new GenericData.Record(a);
        outerA.put("id", 1L);
        outerA.put("b", outerB);

        assertSkipsExactly(a, outerA);
    }

    @Test
    public void testLinkedListThroughUnion()
            throws IOException
    {
        GenericRecord head = null;
        for (int i = 50; i >= 0; i--) {
            GenericRecord item = new GenericData.Record(LINKED_LIST_SCHEMA);
            item.put("value", i * 1000);
            item.put("next", head);
            head = item;
        }
        assertSkipsExactly(LINKED_LIST_SCHEMA, head);
    }

    @Test
    public void testRecursiveRecordThroughMap()
            throws IOException
    {
        GenericRecord emptyDirectory = directory("empty", ImmutableMap.of());
        GenericRecord root = directory(
                "root",
                ImmutableMap.of(
                        "a", directory("a", ImmutableMap.of("a1", emptyDirectory)),
                        "b", emptyDirectory,
                        "c", directory("c", ImmutableMap.of("c1", emptyDirectory, "c2", emptyDirectory))));
        assertSkipsExactly(DIRECTORY_SCHEMA, root);
    }

    @Test
    public void testSameRecordNameInDifferentNamespaces()
            throws IOException
    {
        GenericRecord first = new GenericData.Record(SAME_NAME_DIFFERENT_NAMESPACE_SCHEMA.getField("first").schema());
        first.put("value", 7);
        GenericRecord second = new GenericData.Record(SAME_NAME_DIFFERENT_NAMESPACE_SCHEMA.getField("second").schema());
        second.put("label", "a label");
        second.put("count", 123456789L);
        GenericRecord outer = new GenericData.Record(SAME_NAME_DIFFERENT_NAMESPACE_SCHEMA);
        outer.put("first", first);
        outer.put("second", second);

        assertSkipsExactly(SAME_NAME_DIFFERENT_NAMESPACE_SCHEMA, outer);
    }

    @Test
    public void testRepeatedNonRecursiveRecord()
            throws IOException
    {
        Schema leaf = REPEATED_RECORD_SCHEMA.getField("left").schema();
        GenericRecord left = new GenericData.Record(leaf);
        left.put("value", 1);
        GenericRecord right = new GenericData.Record(leaf);
        right.put("value", 2);
        GenericRecord pair = new GenericData.Record(REPEATED_RECORD_SCHEMA);
        pair.put("left", left);
        pair.put("right", right);

        assertSkipsExactly(REPEATED_RECORD_SCHEMA, pair);
    }

    private static GenericRecord node(String name, GenericRecord... children)
    {
        GenericRecord record = new GenericData.Record(NODE_SCHEMA);
        record.put("name", name);
        // Arrays.asList is used because the children can be null
        record.put("children", new GenericData.Array<>(NODE_SCHEMA.getField("children").schema(), Arrays.asList(children)));
        return record;
    }

    private static GenericRecord directory(String name, Map<String, GenericRecord> entries)
    {
        GenericRecord record = new GenericData.Record(DIRECTORY_SCHEMA);
        record.put("name", name);
        record.put("entries", entries);
        return record;
    }

    private static void assertSkipsExactly(Schema schema, GenericRecord value)
            throws IOException
    {
        // build the skip action first: this is what overflowed the stack for recursive schemas
        SkipAction skipAction = createSkipActionForSchema(schema);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        new GenericDatumWriter<GenericRecord>(schema).write(value, encoder);
        encoder.writeInt(SENTINEL);
        encoder.flush();

        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(out.toByteArray(), null);
        skipAction.skip(decoder);
        assertThat(decoder.readInt()).isEqualTo(SENTINEL);
        assertThat(decoder.isEnd()).isTrue();
    }
}
