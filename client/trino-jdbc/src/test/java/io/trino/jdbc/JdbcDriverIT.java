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
package io.trino.jdbc;

import com.google.common.collect.ImmutableSet;
import io.trino.server.testing.TestingTrinoServer;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Date;
import java.sql.Driver;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.jar.JarFile;
import java.util.spi.ToolProvider;
import java.util.zip.ZipEntry;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static org.assertj.core.api.Assertions.assertThat;

public class JdbcDriverIT
{
    private static final Set<String> MANIFEST_FILES = ImmutableSet.of(
            "META-INF/MANIFEST.MF",
            "META-INF/services/java.sql.Driver");

    // Classes that the jar refers to but never had, or does not need. Package names end with a dot and class names with a space.
    private static final Set<String> EXPECTED_MISSING_CLASSES = ImmutableSet.of(
            // The JVM ignores annotations whose class is missing
            "com.google.errorprone.annotations.",
            "javax.annotation.Nullable ",
            "org.jspecify.annotations.",
            // Only applications that use TracingTrinoDriver need OpenTelemetry, and they provide it
            "io.opentelemetry.",
            // OkHttp checks for these TLS libraries before it uses them
            "org.bouncycastle.jsse.",
            "org.conscrypt.",
            "org.openjsse.");

    @Test
    public void testDependenciesRelocated()
    {
        String file = System.getProperty("jdbc-jar");
        try (JarFile jarFile = new JarFile(file)) {
            List<String> nonRelocatedFiles = jarFile.stream()
                    .filter(value -> !value.isDirectory())
                    .map(ZipEntry::getName)
                    .filter(name -> !isExpectedFile(name))
                    .collect(toImmutableList());

            assertThat(nonRelocatedFiles)
                    .describedAs("Non-relocated files in the shaded jar")
                    .isEmpty();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    public void testOpenTelemetryIsNotShaded()
    {
        String file = System.getProperty("jdbc-jar");
        try (JarFile jarFile = new JarFile(file)) {
            List<String> openTelemetryFiles = jarFile.stream()
                    .filter(value -> !value.isDirectory())
                    .map(ZipEntry::getName)
                    .filter(name -> name.contains("io/opentelemetry"))
                    .filter(name -> !name.contains("io/opentelemetry/instrumentation/okhttp/v3_0"))
                    .collect(toImmutableList());

            assertThat(openTelemetryFiles)
                    .describedAs("OpenTelemetry files in the shaded jar")
                    .isEmpty();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    public void testNoMissingClasses()
    {
        // Without --multi-release, jdeps fails on a multi-release jar
        StringWriter output = new StringWriter();
        PrintWriter writer = new PrintWriter(output);
        int exitCode = ToolProvider.findFirst("jdeps").orElseThrow()
                .run(writer, writer, "--multi-release", String.valueOf(Runtime.version().feature()), "--missing-deps", System.getProperty("jdbc-jar"));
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
    public void testQueryWithOnlyShadedJar()
            throws Exception
    {
        URL jar = Path.of(System.getProperty("jdbc-jar")).toUri().toURL();
        try (TestingTrinoServer server = TestingTrinoServer.create();
                URLClassLoader classLoader = new URLClassLoader(new URL[] {jar}, ClassLoader.getPlatformClassLoader())) {
            Driver driver = ServiceLoader.load(Driver.class, classLoader).findFirst().orElseThrow();
            assertThat(driver.getClass().getClassLoader()).isSameAs(classLoader);

            Properties properties = new Properties();
            properties.setProperty("user", "test");
            try (Connection connection = driver.connect("jdbc:trino://" + server.getAddress(), properties);
                    PreparedStatement statement = connection.prepareStatement("SELECT ?, ARRAY[1, 2], DATE '2024-02-29'")) {
                statement.setString(1, "value");
                try (ResultSet resultSet = statement.executeQuery()) {
                    assertThat(resultSet.next()).isTrue();
                    assertThat(resultSet.getString(1)).isEqualTo("value");
                    assertThat(resultSet.getArray(2).getArray()).isEqualTo(new Object[] {1, 2});
                    assertThat(resultSet.getDate(3)).isEqualTo(Date.valueOf("2024-02-29"));
                    assertThat(resultSet.next()).isFalse();
                }
            }
        }
    }

    public static boolean isExpectedFile(String filename)
    {
        return MANIFEST_FILES.contains(filename) || filename.startsWith("io/trino/jdbc") || filename.startsWith("aircompressor/");
    }
}
