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
import org.h2.Driver;
import org.h2.jdbc.JdbcConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.Properties;
import java.util.ServiceConfigurationError;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static com.google.common.base.Throwables.getStackTraceAsString;
import static java.nio.charset.StandardCharsets.UTF_8;
import static javax.tools.ToolProvider.getSystemJavaCompiler;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

public class TestDriverConnectionFactory
{
    private static final ThreadLocal<URLClassLoader> DRIVER_LOADER = new ThreadLocal<>();
    private static final ThreadLocal<Connection> CONNECTION = new ThreadLocal<>();

    @TempDir
    Path directory;

    @AfterEach
    public void cleanup()
    {
        DRIVER_LOADER.remove();
        CONNECTION.remove();
    }

    @Test
    public void testDriverPath()
            throws Exception
    {
        Path jar = createDriverJar();
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        for (Path path : ImmutableList.of(jar, directory)) {
            try (DriverConnectionFactory factory = DriverConnectionFactory.builder("jdbc:isolated:")
                    .setDriverPaths(ImmutableList.of(path))
                    .build();
                    Connection connection = factory.openConnection()) {
                assertThat(connection.isValid(1)).isTrue();
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(original);
                assertThat(DRIVER_LOADER.get().findResource("IsolatedDriver.class")).isNotNull();
            }
            assertThat(DRIVER_LOADER.get().findResource("IsolatedDriver.class")).isNull();
        }
    }

    @Test
    public void testDirectoryWithoutJars()
            throws Exception
    {
        Path nested = Files.createDirectory(directory.resolve("nested.jar"));
        Files.createFile(nested.resolve("driver.jar"));
        assertThatThrownBy(() -> DriverConnectionFactory.builder("jdbc:isolated:")
                .setDriverPaths(ImmutableList.of(directory))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not contain any JAR files");
    }

    @Test
    public void testDiscoveryFailure()
            throws Exception
    {
        Path jar = createDriverJar();
        SQLException failure = catchThrowableOfType(SQLException.class, () -> DriverConnectionFactory.builder("jdbc:rejected://user:secret@host")
                .setDriverPaths(ImmutableList.of(jar))
                .build());
        assertThat(failure.getMessage()).contains("No JDBC driver found");
        assertThat(getStackTraceAsString(failure)).doesNotContain("secret");
        assertThat(failure.getSuppressed())
                .anySatisfy(error -> assertThat(error).isInstanceOf(ServiceConfigurationError.class).hasMessageContaining("MissingDriver"))
                .anySatisfy(error -> assertThat(error).hasMessageContaining("IsolatedDriver").hasMessageContaining("SQLException"));
        assertThat(DRIVER_LOADER.get().findResource("IsolatedDriver.class")).isNull();
    }

    @Test
    public void testDriverRejectsUrl()
            throws Exception
    {
        try (DriverConnectionFactory factory = DriverConnectionFactory.builder("jdbc:rejected://user:secret@host")
                .setDriverClass(Optional.of("org.h2.Driver"))
                .build()) {
            assertThatThrownBy(factory::openConnection)
                    .isInstanceOf(SQLException.class)
                    .hasMessage("Driver org.h2.Driver does not accept the JDBC URL");
        }
    }

    @Test
    public void testConnectionClosedOnConfigurationFailure()
            throws Exception
    {
        Path jar = createDriverJar();
        for (DriverConnectionFactory.Builder builder : ImmutableList.of(
                DriverConnectionFactory.builder("jdbc:isolated:").setCatalog(Optional.of("missing")),
                DriverConnectionFactory.builder("jdbc:isolated:").setSchema(Optional.of("missing")))) {
            try (DriverConnectionFactory factory = builder.setDriverPaths(ImmutableList.of(jar)).build()) {
                assertThatThrownBy(factory::openConnection).isInstanceOf(SQLException.class);
                assertThat(CONNECTION.get().isClosed()).isTrue();
            }
        }
    }

    private Path createDriverJar()
            throws IOException
    {
        // Only the driver path class loader should be able to load this provider.
        Path source = Files.writeString(
                directory.resolve("IsolatedDriver.java"),
                "public class IsolatedDriver extends io.trino.cli.TestDriverConnectionFactory.RecordingDriver {}");
        assertThat(getSystemJavaCompiler().run(null, null, null, "-proc:none", "-classpath", System.getProperty("java.class.path"), source.toString())).isZero();
        Path jar = directory.resolve("driver.jar");
        try (JarOutputStream output = new JarOutputStream(Files.newOutputStream(jar))) {
            output.putNextEntry(new JarEntry("IsolatedDriver.class"));
            Files.copy(directory.resolve("IsolatedDriver.class"), output);
            output.putNextEntry(new JarEntry("META-INF/services/java.sql.Driver"));
            output.write("MissingDriver\nIsolatedDriver\n".getBytes(UTF_8));
        }
        return jar;
    }

    public static class RecordingDriver
            extends Driver
    {
        public RecordingDriver()
        {
            DRIVER_LOADER.set((URLClassLoader) getClass().getClassLoader());
        }

        @Override
        public boolean acceptsURL(String url)
                throws SQLException
        {
            if (url.startsWith("jdbc:rejected:")) {
                throw new SQLException("Rejected " + url);
            }
            return url.equals("jdbc:isolated:") || super.acceptsURL(url);
        }

        @Override
        public Connection connect(String url, Properties properties)
                throws SQLException
        {
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(getClass().getClassLoader());
            Connection connection = new JdbcConnection("jdbc:h2:mem:", properties, null, null, false)
            {
                // H2 silently ignores setCatalog, so enforce the single catalog of this database.
                @Override
                public void setCatalog(String catalog)
                        throws SQLException
                {
                    if (!catalog.equals(getCatalog())) {
                        throw new SQLException("Unknown catalog: " + catalog);
                    }
                }
            };
            CONNECTION.set(connection);
            return connection;
        }
    }
}
