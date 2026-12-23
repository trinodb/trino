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
package io.trino.cli;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.client.Row;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.StringWriter;
import java.util.List;
import java.util.Map;

import static io.trino.cli.TestAlignedTablePrinter.row;
import static io.trino.cli.TestAlignedTablePrinter.rows;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;

public class TestJsonPrinter
{
    @Test
    public void testJsonPrinting()
            throws Exception
    {
        StringWriter writer = new StringWriter();
        List<String> fieldNames = ImmutableList.of("first", "last", "quantity");
        OutputPrinter printer = new JsonPrinter(fieldNames, writer);

        printer.printRows(rows(
                        row("hello", "world", 123),
                        row("a", null, 4.5),
                        row("some long\ntext\tdone", "more\ntext", 4567),
                        row("bye", "done", -15)),
                true);
        printer.finish();

        String expected = "" +
                "{\"first\":\"hello\",\"last\":\"world\",\"quantity\":123}\n" +
                "{\"first\":\"a\",\"last\":null,\"quantity\":4.5}\n" +
                "{\"first\":\"some long\\ntext\\tdone\",\"last\":\"more\\ntext\",\"quantity\":4567}\n" +
                "{\"first\":\"bye\",\"last\":\"done\",\"quantity\":-15}\n";

        assertThat(writer.getBuffer().toString()).isEqualTo(expected);
    }

    @Test
    public void testJsonPrintingNoRows()
            throws Exception
    {
        StringWriter writer = new StringWriter();
        List<String> fieldNames = ImmutableList.of("first", "last");
        OutputPrinter printer = new JsonPrinter(fieldNames, writer);

        printer.finish();

        assertThat(writer.getBuffer().toString()).isEqualTo("");
    }

    @Test
    public void testJsonVarbinaryPrinting()
            throws IOException
    {
        StringWriter writer = new StringWriter();
        List<String> fieldNames = ImmutableList.of("first", "last", "quantity");
        OutputPrinter printer = new JsonPrinter(fieldNames, writer);

        printer.printRows(rows(row("hello".getBytes(UTF_8), null, 123)), true);
        printer.finish();

        String expected = "{\"first\":\"68 65 6c 6c 6f\",\"last\":null,\"quantity\":123}\n";

        assertThat(writer.getBuffer().toString()).isEqualTo(expected);
    }

    @Test
    public void testJsonArrayPrinting()
            throws IOException
    {
        StringWriter writer = new StringWriter();
        OutputPrinter printer = new JsonPrinter(ImmutableList.of("strings", "numbers", "booleans"), writer);

        printer.printRows(rows(
                        row(row("GET", "a\"b\nc", null), row(123, -15, null), row(true, false, null)),
                        row(row(), row(), row()),
                        row(null, null, null)),
                true);
        printer.finish();

        String expected = "" +
                "{\"strings\":[\"GET\",\"a\\\"b\\nc\",null],\"numbers\":[123,-15,null],\"booleans\":[true,false,null]}\n" +
                "{\"strings\":[],\"numbers\":[],\"booleans\":[]}\n" +
                "{\"strings\":null,\"numbers\":null,\"booleans\":null}\n";

        assertThat(writer.toString()).isEqualTo(expected);
    }

    @Test
    public void testJsonNestedArrayPrinting()
            throws IOException
    {
        StringWriter writer = new StringWriter();
        OutputPrinter printer = new JsonPrinter(ImmutableList.of("strings", "binary"), writer);

        printer.printRows(rows(row(
                        row(row("GET", null), row(), null),
                        row(row("hello".getBytes(UTF_8), null), row(), null))),
                true);
        printer.finish();

        String expected = "{\"strings\":[[\"GET\",null],[],null],\"binary\":[[\"68 65 6c 6c 6f\",null],[],null]}\n";

        assertThat(writer.toString()).isEqualTo(expected);
    }

    @Test
    public void testJsonMapPrinting()
            throws IOException
    {
        StringWriter writer = new StringWriter();
        OutputPrinter printer = new JsonPrinter(ImmutableList.of("strings", "numbers", "binary"), writer);

        Map<String, Object> strings = ImmutableMap.of("a\"b", "c\nd", "e", "f");
        Map<Integer, Object> numbers = ImmutableMap.of(2, 1.5, 1, true);
        Map<byte[], Object> binary = singletonMap("hello".getBytes(UTF_8), "world".getBytes(UTF_8));
        printer.printRows(rows(
                        row(strings, numbers, binary),
                        row(ImmutableMap.of(), singletonMap(1, null), null)),
                true);
        printer.finish();

        String expected = "" +
                "{\"strings\":{\"a\\\"b\":\"c\\nd\",\"e\":\"f\"},\"numbers\":{\"2\":1.5,\"1\":true},\"binary\":{\"68 65 6c 6c 6f\":\"77 6f 72 6c 64\"}}\n" +
                "{\"strings\":{},\"numbers\":{\"1\":null},\"binary\":null}\n";

        assertThat(writer.toString()).isEqualTo(expected);
    }

    @Test
    public void testJsonRowPrinting()
            throws IOException
    {
        StringWriter writer = new StringWriter();
        OutputPrinter printer = new JsonPrinter(ImmutableList.of("named", "unnamed"), writer);

        Row named = Row.builder()
                .addField("id", 1)
                .addField("data", "hello".getBytes(UTF_8))
                .addField("missing", null)
                .build();
        Row unnamed = Row.builder()
                .addUnnamedField(1)
                .addUnnamedField("x")
                .build();
        printer.printRows(rows(row(named, unnamed)), true);
        printer.finish();

        String expected = "{\"named\":{\"id\":1,\"data\":\"68 65 6c 6c 6f\",\"missing\":null},\"unnamed\":{\"\":1,\"\":\"x\"}}\n";

        assertThat(writer.toString()).isEqualTo(expected);
    }

    @Test
    public void testJsonNestedMapAndRowPrinting()
            throws IOException
    {
        StringWriter writer = new StringWriter();
        OutputPrinter printer = new JsonPrinter(ImmutableList.of("nested"), writer);

        Row inner = Row.builder().addField("tags", row("x", null)).build();
        Row outer = Row.builder().addField("items", ImmutableMap.of("first", inner)).build();
        printer.printRows(rows(row(row(outer, null))), true);
        printer.finish();

        String expected = "{\"nested\":[{\"items\":{\"first\":{\"tags\":[\"x\",null]}}},null]}\n";

        assertThat(writer.toString()).isEqualTo(expected);
    }
}
