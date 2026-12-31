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
import io.trino.cli.TestCsvPrinter.FlushCountingWriter;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.StringWriter;
import java.util.List;

import static io.trino.cli.TestAlignedTablePrinter.row;
import static io.trino.cli.TestAlignedTablePrinter.rows;
import static java.nio.charset.StandardCharsets.UTF_8;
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
    public void testJsonPrintingFlushesOncePerBatch()
            throws IOException
    {
        FlushCountingWriter writer = new FlushCountingWriter();
        OutputPrinter printer = new JsonPrinter(ImmutableList.of("first", "last"), writer);

        printer.printRows(rows(row("hello", "world"), row("a", null), row("bye", "done")), false);

        String expected = "" +
                "{\"first\":\"hello\",\"last\":\"world\"}\n" +
                "{\"first\":\"a\",\"last\":null}\n" +
                "{\"first\":\"bye\",\"last\":\"done\"}\n";

        assertThat(writer.getBuffer().toString()).isEqualTo(expected);
        assertThat(writer.flushCount()).isEqualTo(1);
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
}
