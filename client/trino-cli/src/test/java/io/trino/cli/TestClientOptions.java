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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.cli.Trino.createCommandLineWithoutConfig;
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
        ClientSession session = options.toClientSession(options.getTrinoUri());
        assertThat(session.getServer().toString()).isEqualTo("http://localhost:8080");
        assertThat(session.getSource()).isEqualTo("trino-cli");
        assertThat(session.getTimeZone()).isEqualTo(ZoneId.systemDefault());
    }

    @Test
    public void testSource()
    {
        Console console = createConsole("--source=test");
        ClientSession session = console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        assertThat(session.getSource()).isEqualTo("test");
    }

    @Test
    public void testTraceToken()
    {
        Console console = createConsole("--trace-token", "test token");
        ClientSession session = console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        assertThat(session.getTraceToken()).isEqualTo(Optional.of("test token"));
    }

    @Test
    public void testServerHostOnly()
    {
        Console console = createConsole("--server=test");
        ClientSession session = console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        assertThat(session.getServer().toString()).isEqualTo("http://test:80");
    }

    @Test
    public void testServerHostPort()
    {
        Console console = createConsole("--server=test:8888");
        ClientSession session = console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        assertThat(session.getServer().toString()).isEqualTo("http://test:8888");
    }

    @Test
    public void testServerHttpUri()
    {
        Console console = createConsole("--server=http://test/foo");
        ClientSession session = console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        assertThat(session.getServer().toString()).isEqualTo("http://test:80");
        assertThat(session.getCatalog()).isEqualTo(Optional.of("foo"));
    }

    @Test
    public void testServerTrinoUri()
    {
        Console console = createConsole("--server=trino://test/foo");
        ClientSession session = console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        assertThat(session.getServer().toString()).isEqualTo("http://test:80");
        assertThat(session.getCatalog()).isEqualTo(Optional.of("foo"));
    }

    @Test
    public void testServerHttpsUri()
    {
        Console console = createConsole("--server=https://test/foo");
        ClientSession session = console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        assertThat(session.getServer().toString()).isEqualTo("https://test:443");
        assertThat(session.getCatalog()).isEqualTo(Optional.of("foo"));
    }

    @Test
    public void testServer443Port()
    {
        Console console = createConsole("--server=test:443");
        ClientSession session = console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        assertThat(session.getServer().toString()).isEqualTo("https://test:443");
    }

    @Test
    public void testServerHttpsHostPort()
    {
        Console console = createConsole("--server=https://test:443");
        ClientSession session = console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        assertThat(session.getServer().toString()).isEqualTo("https://test:443");
    }

    @Test
    public void testServerHttpWithPort443()
    {
        Console console = createConsole("--server=http://test:443");
        ClientSession session = console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        assertThat(session.getServer().toString()).isEqualTo("http://test:443");
    }

    @Test
    public void testInvalidServer()
    {
        assertThatThrownBy(() -> {
            Console console = createConsole("--server=x:y");
            console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unparseable port number: x:y");
    }

    @Test
    public void testServerAndURL()
    {
        assertThatThrownBy(() -> {
            Console console = createConsole("--server=trino://server.example:80", "trino://server.example:80");
            console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Using both the URL parameter and the --server option is not allowed");
    }

    @Test
    public void testPath()
    {
        assertThatThrownBy(() -> {
            Console console = createConsole("--path=name.name.name");
            console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        })
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Connection property 'path' has invalid syntax, should be [catalog].[schema] or [schema]");

        Console console = createConsole("--path=catalog.schema");
        TrinoUri trinoUri = console.clientOptions.getTrinoUri();
        assertThat(trinoUri.getPath()).hasValue(ImmutableList.of("catalog.schema"));
        assertThat(console.clientOptions.toClientSession(trinoUri).getPath()).isEqualTo(ImmutableList.of("catalog.schema"));
    }

    @Test
    public void testURLHostOnly()
    {
        Console console = createConsole("test");
        ClientSession session = console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        assertThat(session.getServer().toString()).isEqualTo("http://test:80");
    }

    @Test
    public void testURLParams()
    {
        Console console = createConsole("trino://server.example:8080/my-catalog/my-schema?source=my-client");
        TrinoUri uri = console.clientOptions.getTrinoUri();
        ClientSession session = console.clientOptions.toClientSession(uri);
        assertThat(session.getServer().toString()).isEqualTo("http://server.example:8080");
        assertThat(session.getCatalog()).isEqualTo(Optional.of("my-catalog"));
        assertThat(session.getSchema()).isEqualTo(Optional.of("my-schema"));
        assertThat(uri.getSource()).isEqualTo(Optional.of("my-client"));
    }

    @Test
    public void testURLPassword()
    {
        assertThatThrownBy(() -> {
            Console console = createConsole("trino://server.example:80?password=invalid");
            console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageMatching("Setting the password in the URL parameter is not allowed.*");
    }

    @Test
    public void testPasswordRequiresUsername()
    {
        assertThatThrownBy(() -> {
            Console console = createConsole("--server=https://server.example:443", "--user=", "--password");
            console.clientOptions.getTrinoUri();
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
        ClientSession fromConfigSession = fromConfig.clientOptions.toClientSession(fromConfig.clientOptions.getTrinoUri());
        assertThat(fromConfigSession.getCatalog()).contains("tpch");
        assertThat(fromConfigSession.getSchema()).contains("tiny");

        Console overridden = new Console();
        CommandLine overriddenCommandLine = createCommandLineWithoutConfig(overridden);
        ValidatingPropertiesDefaultProvider.attach(overriddenCommandLine, configFile.toFile());
        overriddenCommandLine.parseArgs("--catalog", "memory", "--schema", "default");
        ClientSession overriddenSession = overridden.clientOptions.toClientSession(overridden.clientOptions.getTrinoUri());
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
        ClientSession session = console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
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
        assertThat(options.toClientSession(options.getTrinoUri()).getResourceEstimates())
                .isEqualTo(ImmutableMap.of("resource1", "1B", "resource2", "2.2h"));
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

        assertThatThrownBy(() -> createConsole("--extra-header", "X-Trino-User=Forbidden"))
                .hasCauseInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Header 'X-Trino-User' is a protocol header and cannot be set as an extra header");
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

        ClientSession session = options.toClientSession(options.getTrinoUri());
        assertThat(session.getTimeZone()).isEqualTo(ZoneId.of("Europe/Vilnius"));
    }

    @Test
    public void testTimeout()
    {
        Console console = createConsole("--client-request-timeout=17s");

        ClientOptions options = console.clientOptions;
        assertThat(options.clientRequestTimeout).isEqualTo(Duration.succinctDuration(17, SECONDS));

        ClientSession session = options.toClientSession(options.getTrinoUri());
        assertThat(session.getClientRequestTimeout()).isEqualTo(Duration.succinctDuration(17, SECONDS));

        assertThatThrownBy(() -> createConsole("--client-request-timeout=17s", "trino://localhost:8080?timeout=30s").clientOptions.getTrinoUri())
                .hasMessageContaining("Connection property timeout is passed both by URL and properties");
    }

    @Test
    public void testDisableCompression()
    {
        Console console = createConsole("--disable-compression");

        ClientOptions options = console.clientOptions;
        assertThat(options.disableCompression).isTrue();

        ClientSession session = options.toClientSession(options.getTrinoUri());
        assertThat(session.isCompressionDisabled()).isTrue();
    }

    @Test
    public void testLegacySendCredentialsOnAllRequests()
    {
        assertThat(createConsole().clientOptions.getTrinoUri().isLegacySendCredentialsOnAllRequests()).isFalse();
        assertThat(createConsole("trino://localhost:8080?legacySendCredentialsOnAllRequests=true").clientOptions.getTrinoUri().isLegacySendCredentialsOnAllRequests()).isTrue();
    }

    @Test
    public void testRestrictHosts()
    {
        Console console = createConsole("--restrict-hosts", "--allowed-hosts", "trino.example.com,*.example.net");

        TrinoUri uri = console.clientOptions.getTrinoUri();
        assertThat(uri.isHostRestrictionEnabled()).isTrue();
        assertThat(uri.getAllowedHosts()).containsExactlyInAnyOrder("trino.example.com", "*.example.net");

        uri = createConsole("--restrict-hosts", "--allowed-hosts", "trino.example.com, *.example.net,").clientOptions.getTrinoUri();
        assertThat(uri.getAllowedHosts()).containsExactlyInAnyOrder("trino.example.com", "*.example.net");

        assertThat(createConsole().clientOptions.getTrinoUri().isHostRestrictionEnabled()).isFalse();
    }

    @Test
    public void testAllowedHostsRequireRestrictHosts()
    {
        Console console = createConsole("--allowed-hosts", "trino.example.com");
        assertThatThrownBy(() -> console.clientOptions.getTrinoUri())
                .hasMessageContaining("Connection property allowedHosts requires restrictHosts to be enabled");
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
            console.clientOptions.toClientSession(console.clientOptions.getTrinoUri());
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
                return true;
        }

        return false;
    }

    private static Console createConsole(String... args)
    {
        Console console = new Console();
        createCommandLineWithoutConfig(console).parseArgs(args);
        return console;
    }
}
