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

import com.google.common.collect.ImmutableSet;
import mockwebserver3.MockResponse;
import mockwebserver3.MockWebServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.spi.ToolProvider;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.net.HttpHeaders.CONTENT_TYPE;
import static io.trino.cli.TestQueryRunner.createResults;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;

public class TrinoCliIT
{
    private static final String CLI_JAR = System.getProperty("cli-jar");

    // Classes that the jar refers to but never had, or does not need. Package names end with a dot and class names with a space.
    private static final Set<String> EXPECTED_MISSING_CLASSES = ImmutableSet.of(
            // OkHttp checks for these TLS libraries before it uses them
            "org.bouncycastle.jsse.",
            "org.conscrypt.",
            "org.openjsse.",
            // The JLine editor falls back to the default charset without this library
            "org.mozilla.universalchardet.",
            // Only constants of these classes are used. The compiler inlines them, but leaves an unused reference to the class.
            "com.fasterxml.jackson.core.JsonTokenId ",
            "com.google.common.net.HttpHeaders ",
            "com.google.common.primitives.Chars ",
            "com.google.common.primitives.Shorts ",
            "io.trino.client.ClientStandardTypes ");

    @TempDir
    private Path tempDirectory;

    @Test
    public void testMinimizedClasses()
            throws IOException
    {
        try (JarFile jarFile = new JarFile(CLI_JAR)) {
            assertThat(jarFile.stream().map(JarEntry::getName))
                    // JLine loads the terminal providers and the Ctrl-X Ctrl-E editor by name
                    .contains(
                            "org/jline/builtins/Nano.class",
                            "org/jline/terminal/impl/DumbTerminalProvider.class",
                            "org/jline/terminal/impl/exec/ExecTerminalProvider.class",
                            "org/jline/terminal/impl/ffm/FfmTerminalProvider.class",
                            "org/jline/terminal/impl/jni/JniTerminalProvider.class")
                    // These need the java.desktop module, which a trimmed Java runtime may not have
                    .doesNotContain(
                            "org/apache/commons/beanutils/BeanUtilsBean.class",
                            "org/apache/commons/collections/BeanMap.class",
                            "org/jline/builtins/SwingTerminal.class");
        }
    }

    @Test
    public void testNoMissingClasses()
    {
        // Without --multi-release, jdeps fails on a multi-release jar
        StringWriter output = new StringWriter();
        PrintWriter writer = new PrintWriter(output);
        int exitCode = ToolProvider.findFirst("jdeps").orElseThrow()
                .run(writer, writer, "--multi-release", String.valueOf(Runtime.version().feature()), "--missing-deps", CLI_JAR);
        assertThat(exitCode)
                .describedAs(output.toString())
                .isEqualTo(0);

        // The first line names the jar, and every other line is a reference. Anything else, such as a warning, matches no expected class.
        List<String> references = output.toString().lines()
                .skip(1)
                .collect(toImmutableList());
        assertThat(references).isNotEmpty();
        assertThat(references)
                .filteredOn(reference -> EXPECTED_MISSING_CLASSES.stream().noneMatch(name -> reference.contains("-> " + name)))
                .describedAs("References to classes missing from the jar")
                .isEmpty();
    }

    @Test
    public void testQuery()
            throws Exception
    {
        try (MockWebServer server = new MockWebServer()) {
            server.start();
            server.enqueue(new MockResponse.Builder()
                    .addHeader(CONTENT_TYPE, "application/json")
                    .body(createResults(server))
                    .build());

            Path output = tempDirectory.resolve("output");
            ProcessBuilder processBuilder = new ProcessBuilder(
                    Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-jar",
                    CLI_JAR,
                    "--server",
                    server.url("/").toString(),
                    "--user",
                    "test",
                    "--output-format",
                    "CSV",
                    "--execute",
                    "SELECT 123")
                    .redirectOutput(output.toFile())
                    .redirectError(ProcessBuilder.Redirect.INHERIT);
            // Ignore the configuration of the user running the test
            processBuilder.environment().put("TRINO_CONFIG", Files.createFile(tempDirectory.resolve("config")).toString());
            Process process = processBuilder.start();
            try {
                assertThat(process.waitFor(1, MINUTES))
                        .describedAs("CLI exited")
                        .isTrue();
                assertThat(process.exitValue()).isEqualTo(0);
                assertThat(Files.readString(output)).isEqualTo("\"123\"\n");
            }
            finally {
                process.destroyForcibly();
            }
        }
    }
}
