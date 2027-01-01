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
import com.google.common.net.HostAndPort;
import io.airlift.units.Duration;
import io.trino.cli.ClientOptions.ClientResourceEstimate;
import io.trino.cli.ClientOptions.ClientSessionProperty;
import io.trino.cli.ClientOptions.OutputFormat;
import io.trino.client.ClientSession;
import io.trino.client.uri.TrinoUri;
import io.trino.jdbc.NonRegisteringTrinoDriver;
import io.trino.jdbc.TrinoConnectionProperty;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.cli.Trino.createCommandLineWithoutConfig;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestClientOptions
{
    @TempDir
    private Path tempDirectory;

    @Test
    public void testDefaults()
    {
        Console console = createConsole();
        ClientOptions options = console.clientOptions;
        assertThat(options.krb5ServicePrincipalPattern).isEqualTo(Optional.of("${SERVICE}@${HOST}"));
        ClientSession session = toClientSession(options);
        assertThat(session.getServer().toString()).isEqualTo("http://localhost:8080");
        assertThat(session.getSource()).isEqualTo("trino-cli");
        assertThat(session.getTimeZone()).isEqualTo(ZoneId.systemDefault());
    }

    @Test
    public void testSource()
    {
        Console console = createConsole("--source=test");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getSource()).isEqualTo("test");
    }

    @Test
    public void testTraceToken()
    {
        Console console = createConsole("--trace-token", "test token");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getTraceToken()).isEqualTo(Optional.of("test token"));
    }

    @Test
    public void testServerHostOnly()
    {
        Console console = createConsole("--server=test");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getServer().toString()).isEqualTo("http://test:80");
    }

    @Test
    public void testServerHostPort()
    {
        Console console = createConsole("--server=test:8888");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getServer().toString()).isEqualTo("http://test:8888");
    }

    @Test
    public void testServerHttpUri()
    {
        Console console = createConsole("--server=http://test/foo");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getServer().toString()).isEqualTo("http://test:80");
        assertThat(session.getCatalog()).isEqualTo(Optional.of("foo"));
    }

    @Test
    public void testServerTrinoUri()
    {
        Console console = createConsole("--server=trino://test/foo");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getServer().toString()).isEqualTo("http://test:80");
        assertThat(session.getCatalog()).isEqualTo(Optional.of("foo"));
    }

    @Test
    public void testServerHttpsUri()
    {
        Console console = createConsole("--server=https://test/foo");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getServer().toString()).isEqualTo("https://test:443");
        assertThat(session.getCatalog()).isEqualTo(Optional.of("foo"));
    }

    @Test
    public void testServer443Port()
    {
        Console console = createConsole("--server=test:443");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getServer().toString()).isEqualTo("https://test:443");
    }

    @Test
    public void testServerHttpsHostPort()
    {
        Console console = createConsole("--server=https://test:443");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getServer().toString()).isEqualTo("https://test:443");
    }

    @Test
    public void testServerHttpWithPort443()
    {
        Console console = createConsole("--server=http://test:443");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getServer().toString()).isEqualTo("http://test:443");
    }

    @Test
    public void testInvalidServer()
    {
        assertThatThrownBy(() -> {
            Console console = createConsole("--server=x:y");
            toClientSession(console.clientOptions);
        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unparseable port number: x:y");
    }

    @Test
    public void testServerAndURL()
    {
        assertThatThrownBy(() -> {
            Console console = createConsole("--server=trino://server.example:80", "trino://server.example:80");
            toClientSession(console.clientOptions);
        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Using both the URL parameter and the --server option is not allowed");
    }

    @Test
    public void testPath()
    {
        assertThatThrownBy(() -> {
            Console console = createConsole("--path=name.name.name");
            toClientSession(console.clientOptions);
        })
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Connection property 'path' has invalid syntax, should be [catalog].[schema] or [schema]");

        Console console = createConsole("--path=catalog.schema");
        assertThat(toTrinoUri(console.clientOptions).getPath()).hasValue(ImmutableList.of("catalog.schema"));
        assertThat(toClientSession(console.clientOptions).getPath()).isEqualTo(ImmutableList.of("catalog.schema"));
    }

    @Test
    public void testURLHostOnly()
    {
        Console console = createConsole("test");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getServer().toString()).isEqualTo("http://test:80");
    }

    @Test
    public void testURLParams()
    {
        Console console = createConsole("trino://server.example:8080/my-catalog/my-schema?source=my-client");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getServer().toString()).isEqualTo("http://server.example:8080");
        assertThat(session.getCatalog()).isEqualTo(Optional.of("my-catalog"));
        assertThat(session.getSchema()).isEqualTo(Optional.of("my-schema"));
        assertThat(session.getSource()).isEqualTo("my-client");
    }

    @Test
    public void testTrinoJdbcUrl()
    {
        Console console = createConsole("jdbc:trino://server.example:8080/my-catalog/my-schema?source=my-client");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getServer().toString()).isEqualTo("http://server.example:8080");
        assertThat(session.getCatalog()).isEqualTo(Optional.of("my-catalog"));
        assertThat(session.getSchema()).isEqualTo(Optional.of("my-schema"));
        assertThat(session.getSource()).isEqualTo("my-client");
        assertThat(console.clientOptions.createConnectionFactory(ImmutableMap.of())).isInstanceOf(TrinoConnectionFactory.class);
    }

    @Test
    public void testNonTrinoJdbcUrl()
    {
        Console console = createConsole("--catalog=test", "jdbc:h2:mem:test");
        assertThat(console.clientOptions.createConnectionFactory(ImmutableMap.of("catalog", "--catalog")))
                .isInstanceOf(DriverConnectionFactory.class);

        assertThatThrownBy(() -> createConsole("--session=a=b", "jdbc:h2:mem:test").clientOptions.createConnectionFactory(ImmutableMap.of("sessionProperties", "--session")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Option '--session' is only supported when connecting to Trino");

        assertThatThrownBy(() -> createConsole("--server=jdbc:h2:mem:test", "jdbc:h2:mem:test").clientOptions.createConnectionFactory(ImmutableMap.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Using both the URL parameter and the --server option is not allowed");
    }

    @Test
    public void testDriverPropertyNames()
            throws Exception
    {
        try (NonRegisteringTrinoDriver driver = new NonRegisteringTrinoDriver() {}) {
            Set<String> names = Arrays.stream(driver.getPropertyInfo("jdbc:trino://localhost", new Properties()))
                    .map(property -> property.name)
                    .collect(toImmutableSet());
            for (TrinoConnectionProperty property : TrinoConnectionProperty.values()) {
                assertThat(names).contains(property.getKey());
            }
        }
    }

    @Test
    public void testGenericDriverUser()
            throws Exception
    {
        Console console = createConsole("--user=alice", "jdbc:h2:mem:");
        try (ConnectionFactory factory = console.clientOptions.createConnectionFactory(ImmutableMap.of("user", "--user"));
                Connection connection = factory.openConnection()) {
            assertThat(connection.getMetaData().getUserName()).isEqualTo("ALICE");
        }

        Console defaults = createConsole("jdbc:h2:mem:");
        try (ConnectionFactory factory = defaults.clientOptions.createConnectionFactory(ImmutableMap.of());
                Connection connection = factory.openConnection()) {
            assertThat(connection.getMetaData().getUserName()).isEmpty();
        }
    }

    @Test
    public void testGenericDriverPasswordWithConfiguredUser()
            throws Exception
    {
        Path config = Files.writeString(tempDirectory.resolve("user.properties"), "user=alice\n");
        assertThat(runCli(config, 0, "--password", "--no-agent", "--execute", "SELECT CURRENT_USER", "jdbc:h2:mem:"))
                .contains("ALICE");
    }

    @Test
    public void testMissingDriverDoesNotExposeUrl()
            throws Exception
    {
        Path config = Files.createFile(tempDirectory.resolve("empty.properties"));
        for (String agentOption : ImmutableList.of("--agent", "--no-agent")) {
            assertThat(runCli(config, 1, agentOption, "--debug", "--execute=select 1", "jdbc:missing://example.org/db?password=secret"))
                    .containsIgnoringCase("driver")
                    .doesNotContain("jdbc:missing", "secret");
        }
    }

    private static String runCli(Path config, int expectedExitCode, String... arguments)
            throws Exception
    {
        ProcessBuilder builder = new ProcessBuilder(ImmutableList.<String>builder()
                .add(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp", System.getProperty("java.class.path"), Trino.class.getName())
                .add(arguments)
                .build());
        builder.environment().put("TRINO_CONFIG", config.toString());
        builder.environment().put("TRINO_PASSWORD", "test-password");
        Process process = builder.redirectErrorStream(true).start();
        try {
            assertThat(process.waitFor(30, SECONDS)).isTrue();
            String output = new String(process.getInputStream().readAllBytes(), UTF_8);
            assertThat(process.exitValue()).as(output).isEqualTo(expectedExitCode);
            return output;
        }
        finally {
            process.destroyForcibly();
        }
    }

    @Test
    public void testExplicitConnectionProperties()
    {
        ClientSession session = toClientSession(createConsole("--connection-property", "source=other", "--connection-property", "clientInfo=info").clientOptions);
        assertThat(session.getSource()).isEqualTo("other");
        assertThat(session.getClientInfo()).isEqualTo("info");

        ClientOptions options = createConsole("--source=mine", "--connection-property", "source=other").clientOptions;
        assertThatThrownBy(() -> TrinoConnectionFactory.toConnectionProperties(options, ImmutableMap.of("source", "--source")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Connection property 'source' cannot be set with the --connection-property option when option '--source' is set");

        assertThatThrownBy(() -> TrinoConnectionFactory.toConnectionProperties(createConsole("--connection-property", "password=secret").clientOptions, ImmutableMap.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("Connection property 'password' cannot be set with the --connection-property option");
    }

    @Test
    public void testDriverOptions()
    {
        assertThat(createConsole("--driver-class=org.h2.Driver", "jdbc:h2:mem:test").clientOptions.createConnectionFactory(ImmutableMap.of()))
                .isInstanceOf(DriverConnectionFactory.class);

        assertThatThrownBy(() -> createConsole("--driver-class=org.example.Missing", "jdbc:h2:mem:test").clientOptions.createConnectionFactory(ImmutableMap.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("Cannot load JDBC driver class org.example.Missing");

        assertThatThrownBy(() -> createConsole("--driver-path=/no/such/driver.jar", "jdbc:h2:mem:test").clientOptions.createConnectionFactory(ImmutableMap.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Driver path does not exist: /no/such/driver.jar");

        assertThatThrownBy(() -> createConsole("jdbc:unknown://localhost").clientOptions.createConnectionFactory(ImmutableMap.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("No JDBC driver found, use the --driver-path option to load it");

        assertThatThrownBy(() -> createConsole("--driver-class=org.h2.Driver", "trino://localhost:8080").clientOptions.createConnectionFactory(ImmutableMap.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Options '--driver-path' and '--driver-class' can only be used with JDBC URLs of databases other than Trino");
    }

    @Test
    public void testConnectionProperties()
    {
        ClientOptions options = createConsole("--server=http://test:443", "--external-authentication").clientOptions;
        Properties properties = TrinoConnectionFactory.toConnectionProperties(options, ImmutableMap.of());
        assertThat(properties.getProperty("SSL")).isEqualTo("false");
        assertThat(properties.getProperty("source")).isEqualTo("trino-cli");
        assertThat(properties.getProperty("externalAuthenticationTokenCache")).isEqualTo("MEMORY");
    }

    @Test
    public void testExplicitUrlProperties()
    {
        assertThat(NonRegisteringTrinoDriver.getExplicitPropertyNames(URI.create("trino://example.com:443/catalog/schema?source=test")))
                .containsExactlyInAnyOrder("catalog", "schema", "source");
        assertThat(NonRegisteringTrinoDriver.getExplicitPropertyNames(URI.create("https://example.com?SSL=false")))
                .containsExactly("SSL");
        assertThatThrownBy(() -> TrinoConnectionFactory.toJdbcUrl(createConsole("trino://example.com?source=a&source=b").clientOptions, ImmutableMap.of()))
                .hasMessage("Connection property source is in the URL multiple times");
    }

    @Test
    public void testURLPropertiesSetByOptions()
    {
        ClientOptions options = createConsole("--catalog=other", "trino://server.example:8080/my-catalog").clientOptions;
        assertThatThrownBy(() -> TrinoConnectionFactory.toJdbcUrl(options, ImmutableMap.of("catalog", "--catalog")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Connection property 'catalog' cannot be set in the URL when option '--catalog' is set");

        ClientOptions sourceOptions = createConsole("--source=other", "trino://server.example:8080?source=my-client").clientOptions;
        assertThatThrownBy(() -> TrinoConnectionFactory.toJdbcUrl(sourceOptions, ImmutableMap.of("source", "--source")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Connection property 'source' cannot be set in the URL when option '--source' is set");
    }

    @Test
    public void testURLPassword()
    {
        assertThatThrownBy(() -> {
            Console console = createConsole("trino://server.example:80?password=invalid");
            toClientSession(console.clientOptions);
        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageMatching("Setting the password in the URL parameter is not allowed.*");
    }

    @Test
    public void testPasswordRequiresUsername()
    {
        assertThatThrownBy(() -> {
            Console console = createConsole("--server=https://server.example:443", "--user=", "--password");
            toClientSession(console.clientOptions);
        })
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Both username and password must be specified");
    }

    @Test
    public void testOutputFormat()
    {
        Console console = createConsole("--output-format=JSON");
        ClientOptions options = console.clientOptions;
        assertThat(options.outputFormat).isEqualTo(OutputFormat.JSON);
    }

    @Test
    public void testAgentOptions()
    {
        assertThat(createConsole().clientOptions.agent).isEmpty();
        assertThat(createConsole("--agent").clientOptions.agent).contains(true);
        assertThat(createConsole("--no-agent").clientOptions.agent).contains(false);

        ClientOptions options = createConsole("--agent-max-rows=5", "--agent-max-bytes=6", "--agent-max-cell-width=7").clientOptions;
        assertThat(options.agentMaxRows).isEqualTo(5);
        assertThat(options.agentMaxBytes).isEqualTo(6);
        assertThat(options.agentMaxCellWidth).isEqualTo(7);
    }

    @Test
    public void testAgentOptionsFromConfigurationFile()
            throws Exception
    {
        // a format in the configuration file is not specified on the command line, while agent can be turned off there
        Path configFile = tempDirectory.resolve("agent-config.properties");
        Files.writeString(configFile, "output-format=JSON\nagent=false\n");
        Console console = new Console();
        CommandLine commandLine = createCommandLineWithoutConfig(console);
        ValidatingPropertiesDefaultProvider.attach(commandLine, configFile.toFile());
        commandLine.parseArgs();
        assertThat(commandLine.getParseResult().hasMatchedOption("--output-format")).isFalse();
        assertThat(console.clientOptions.outputFormat).isEqualTo(ClientOptions.OutputFormat.JSON);
        assertThat(console.clientOptions.agent).contains(false);

        Console explicit = new Console();
        CommandLine explicitCommandLine = createCommandLineWithoutConfig(explicit);
        ValidatingPropertiesDefaultProvider.attach(explicitCommandLine, configFile.toFile());
        explicitCommandLine.parseArgs("--output-format=CSV", "--agent");
        assertThat(explicitCommandLine.getParseResult().hasMatchedOption("--output-format")).isTrue();
        assertThat(explicit.clientOptions.agent).contains(true);
    }

    @Test
    public void testConfigurationFileCatalogSchemaAndOverrides()
            throws Exception
    {
        Path configFile = tempDirectory.resolve("catalog-config.properties");
        Files.writeString(configFile, "catalog=tpch\nschema=tiny\n");

        Console fromConfig = new Console();
        CommandLine fromConfigCommandLine = createCommandLineWithoutConfig(fromConfig);
        ValidatingPropertiesDefaultProvider.attach(fromConfigCommandLine, configFile.toFile());
        fromConfigCommandLine.parseArgs();
        ClientSession fromConfigSession = toClientSession(fromConfig.clientOptions);
        assertThat(fromConfigSession.getCatalog()).contains("tpch");
        assertThat(fromConfigSession.getSchema()).contains("tiny");

        Console overridden = new Console();
        CommandLine overriddenCommandLine = createCommandLineWithoutConfig(overridden);
        ValidatingPropertiesDefaultProvider.attach(overriddenCommandLine, configFile.toFile());
        overriddenCommandLine.parseArgs("--catalog", "memory", "--schema", "default");
        ClientSession overriddenSession = toClientSession(overridden.clientOptions);
        assertThat(overriddenSession.getCatalog()).contains("memory");
        assertThat(overriddenSession.getSchema()).contains("default");
    }

    @Test
    public void testUnknownPropertyInConfigurationFile()
            throws Exception
    {
        Path configFile = tempDirectory.resolve("invalid-config.properties");
        Files.writeString(configFile, "catalog=tpch\nunknown_property=value\n");

        Console console = new Console();
        CommandLine commandLine = createCommandLineWithoutConfig(console);
        assertThat(ValidatingPropertiesDefaultProvider.findUnknownConfigurationProperties(commandLine.getCommandSpec(), configFile)).containsExactly("unknown_property");
    }

    @Test
    public void testConfigFileSearchPrecedence()
            throws Exception
    {
        Path homeDir = Files.createDirectories(tempDirectory.resolve("home"));
        Path xdgDir = Files.createDirectories(tempDirectory.resolve("xdg"));
        Path xdgConfig = Files.writeString(Files.createDirectories(xdgDir.resolve("trino")).resolve("config"), "catalog=tpch\n");
        Path homeConfig = Files.writeString(homeDir.resolve(".trino_config"), "catalog=memory\n");
        Path envConfig = Files.writeString(tempDirectory.resolve("explicit.config"), "catalog=system\n");

        Map<String, String> envWithAll = ImmutableMap.of("TRINO_CONFIG", envConfig.toString(), "XDG_CONFIG_HOME", xdgDir.toString());
        assertThat(Trino.getConfigFile(envWithAll::get, homeDir.toString())).contains(envConfig.toFile());

        Map<String, String> envWithXdg = ImmutableMap.of("XDG_CONFIG_HOME", xdgDir.toString());
        assertThat(Trino.getConfigFile(envWithXdg::get, homeDir.toString())).contains(homeConfig.toFile());

        Files.delete(homeConfig);
        assertThat(Trino.getConfigFile(envWithXdg::get, homeDir.toString())).contains(xdgConfig.toFile());

        Map<String, String> emptyEnv = ImmutableMap.of();
        assertThat(Trino.getConfigFile(emptyEnv::get, homeDir.toString())).isEmpty();
    }

    @Test
    public void testSessionUser()
    {
        Console console = createConsole("--user", "test", "--session-user", "other-user");
        ClientSession session = toClientSession(console.clientOptions);
        assertThat(session.getUser()).contains("test");
        assertThat(session.getSessionUser()).contains("other-user");
    }

    @Test
    public void testSocksProxy()
    {
        Console console = createConsole("--socks-proxy=abc:123");
        ClientOptions options = console.clientOptions;
        assertThat(options.socksProxy).isEqualTo(Optional.of(HostAndPort.fromParts("abc", 123)));
    }

    @Test
    public void testClientRequestTimeout()
    {
        Console console = createConsole("--client-request-timeout=7s");
        ClientOptions options = console.clientOptions;
        assertThat(options.clientRequestTimeout).isEqualTo(new Duration(7, SECONDS));
    }

    @Test
    public void testResourceEstimates()
    {
        Console console = createConsole("--resource-estimate", "resource1=1B", "--resource-estimate", "resource2=2.2h");
        ClientOptions options = console.clientOptions;
        assertThat(options.resourceEstimates).isEqualTo(ImmutableList.of(
                new ClientResourceEstimate("resource1", "1B"),
                new ClientResourceEstimate("resource2", "2.2h")));
        assertThat(toClientSession(options).getResourceEstimates()).isEqualTo(ImmutableMap.of("resource1", "1B", "resource2", "2.2h"));
    }

    @Test
    public void testExtraCredentials()
    {
        Console console = createConsole("--extra-credential", "test.token.foo=foo", "--extra-credential", "test.token.bar=bar");
        ClientOptions options = console.clientOptions;
        assertThat(options.extraCredentials).isEqualTo(ImmutableList.of(
                new ClientOptions.ClientExtraCredential("test.token.foo", "foo"),
                new ClientOptions.ClientExtraCredential("test.token.bar", "bar")));
    }

    @Test
    public void testExtraHeaders()
    {
        Console console = createConsole("--extra-header", "X-Trino-Routing-Group=foo", "--extra-header", "x-foo=bar");
        ClientOptions options = console.clientOptions;
        assertThat(options.extraHeaders).isEqualTo(ImmutableList.of(
                new ClientOptions.ExtraHeader("X-Trino-Routing-Group", "foo"),
                new ClientOptions.ExtraHeader("x-foo", "bar")));

        assertThatThrownBy(() -> toClientSession(createConsole("--extra-header", "X-Trino-User=Forbidden").clientOptions))
                .hasMessageContaining("Connection property extraHeaders cannot override any of the Trino protocol headers");
    }

    @Test
    public void testSessionProperties()
    {
        Console console = createConsole("--session", "system=system-value", "--session", "catalog.name=catalog-property");

        ClientOptions options = console.clientOptions;
        assertThat(options.sessionProperties).isEqualTo(ImmutableList.of(
                new ClientSessionProperty(Optional.empty(), "system", "system-value"),
                new ClientSessionProperty(Optional.of("catalog"), "name", "catalog-property")));

        // special characters are allowed in the value
        assertThat(new ClientSessionProperty("foo=bar:=baz")).isEqualTo(new ClientSessionProperty(Optional.empty(), "foo", "bar:=baz"));

        // empty values are allowed
        assertThat(new ClientSessionProperty("foo=")).isEqualTo(new ClientSessionProperty(Optional.empty(), "foo", ""));
    }

    @Test
    public void testTimeZone()
    {
        Console console = createConsole("--timezone=Europe/Vilnius");

        ClientOptions options = console.clientOptions;
        assertThat(options.timeZone).isEqualTo(ZoneId.of("Europe/Vilnius"));

        ClientSession session = toClientSession(options);
        assertThat(session.getTimeZone()).isEqualTo(ZoneId.of("Europe/Vilnius"));
    }

    @Test
    public void testTimeout()
    {
        Console console = createConsole("--client-request-timeout=17s");

        ClientOptions options = console.clientOptions;
        assertThat(options.clientRequestTimeout).isEqualTo(Duration.succinctDuration(17, SECONDS));

        ClientSession session = toClientSession(options);
        assertThat(session.getClientRequestTimeout()).isEqualTo(Duration.succinctDuration(17, SECONDS));

        assertThatThrownBy(() -> toClientSession(createConsole("--client-request-timeout=17s", "trino://localhost:8080?timeout=30s").clientOptions))
                .hasMessageContaining("Connection property timeout is passed both by URL and properties");
    }

    @Test
    public void testDisableCompression()
    {
        Console console = createConsole("--disable-compression");

        ClientOptions options = console.clientOptions;
        assertThat(options.disableCompression).isTrue();

        ClientSession session = toClientSession(options);
        assertThat(session.isCompressionDisabled()).isTrue();
    }

    @Test
    public void testLegacySendCredentialsOnAllRequests()
    {
        assertThat(toTrinoUri(createConsole().clientOptions).isLegacySendCredentialsOnAllRequests()).isFalse();
        assertThat(toTrinoUri(createConsole("trino://localhost:8080?legacySendCredentialsOnAllRequests=true").clientOptions).isLegacySendCredentialsOnAllRequests()).isTrue();
    }

    @Test
    public void testThreePartPropertyName()
    {
        assertThatThrownBy(() -> new ClientSessionProperty("foo.bar.baz=value"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid session property: foo.bar.baz=value");
    }

    @Test
    public void testEmptyPropertyName()
    {
        assertThatThrownBy(() -> new ClientSessionProperty("=value"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Session property name is empty");
    }

    @Test
    public void testInvalidCharsetPropertyName()
    {
        assertThatThrownBy(() -> new ClientSessionProperty("\u2603=value"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Session property name contains spaces or is not ASCII: ☃");
    }

    @Test
    public void testInvalidCharsetPropertyValue()
    {
        assertThatThrownBy(() -> new ClientSessionProperty("name=\u2603"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Session property value contains spaces or is not ASCII: ☃");
    }

    @Test
    public void testEqualSignNoAllowedInPropertyCatalog()
    {
        assertThatThrownBy(() -> new ClientSessionProperty(Optional.of("cat=alog"), "name", "value"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Session property catalog must not contain '=': name");
    }

    @Test
    public void testDuplicateExtraCredentialKey()
    {
        assertThatThrownBy(() -> {
            Console console = createConsole("--extra-credential", "test.token.foo=foo", "--extra-credential", "test.token.foo=bar");
            toClientSession(console.clientOptions);
        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Multiple entries with same key: test.token.foo=bar and test.token.foo=foo");
    }

    @Test
    public void testAllClientOptionsHaveMappingToAConnectionProperty()
    {
        Set<String> fieldsWithoutMapping = Arrays.stream(ClientOptions.class.getDeclaredFields())
                .filter(field -> Modifier.isPublic(field.getModifiers()))
                .filter(field -> field.getAnnotation(ClientOptions.PropertyMapping.class) == null)
                .map(Field::getName)
                .filter(value -> !isCliSpecificOptions(value))
                .collect(toImmutableSet());

        assertThat(fieldsWithoutMapping).isEmpty();
    }

    private boolean isCliSpecificOptions(String name)
    {
        switch (name) {
            case "url":
            case "server":
            case "file":
            case "debug":
            case "historyFile":
            case "progress":
            case "execute":
            case "outputFormat":
            case "outputFormatInteractive":
            case "pager":
            case "ignoreErrors":
            case "editingMode":
            case "disableAutoSuggestion":
            case "decimalDataSize":
            case "theme":
            case "maxBufferedRows":
            case "maxQueuedRows":
            case "agent":
            case "agentMaxRows":
            case "agentMaxBytes":
            case "agentMaxCellWidth":
            case "driverPaths":
            case "driverClass":
            case "connectionProperties":
                return true;
        }

        return false;
    }

    private static ClientSession toClientSession(ClientOptions options)
    {
        return toTrinoUri(options)
                .toClientSessionBuilder()
                .build();
    }

    // interprets the driver URL and properties the same way the Trino JDBC driver does
    private static TrinoUri toTrinoUri(ClientOptions options)
    {
        String url = TrinoConnectionFactory.toJdbcUrl(options, ImmutableMap.of());
        return TrinoUri.create(url.substring("jdbc:".length()), TrinoConnectionFactory.toConnectionProperties(options, ImmutableMap.of()));
    }

    private static Console createConsole(String... args)
    {
        Console console = new Console();
        createCommandLineWithoutConfig(console).parseArgs(args);
        return console;
    }
}
