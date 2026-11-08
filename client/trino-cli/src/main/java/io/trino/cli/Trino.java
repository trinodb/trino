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

import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableMap;
import com.google.common.net.HostAndPort;
import io.airlift.units.Duration;
import io.trino.cli.ClientOptions.ClientExtraCredential;
import io.trino.cli.ClientOptions.ClientResourceEstimate;
import io.trino.cli.ClientOptions.ClientSessionProperty;
import io.trino.cli.ClientOptions.ExtraHeader;
import org.jline.utils.AttributedStringBuilder;
import picocli.CommandLine;
import picocli.CommandLine.IVersionProvider;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Enumeration;
import java.util.Map;
import java.util.Optional;
import java.util.ResourceBundle;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.google.common.base.StandardSystemProperty.USER_HOME;
import static com.google.common.base.Strings.emptyToNull;
import static com.google.common.base.Throwables.getStackTraceAsString;
import static io.trino.cli.ClientOptions.DEBUG_OPTION_NAME;
import static io.trino.client.spooling.encoding.QueryDataDecoders.getPreferredEncodings;
import static io.trino.client.spooling.encoding.QueryDataDecoders.getSupportedEncodings;
import static java.util.Collections.enumeration;
import static java.util.Objects.requireNonNullElse;
import static java.util.regex.Pattern.quote;

public final class Trino
{
    private Trino() {}

    public static void main(String[] args)
    {
        System.exit(createCommandLine(new Console()).execute(args));
    }

    public static CommandLine createCommandLine(Object command)
    {
        CommandLine commandLine = createCommandLineWithoutConfig(command);
        getConfigFile().ifPresent(file -> ValidatingPropertiesDefaultProvider.attach(commandLine, file));
        return commandLine;
    }

    static CommandLine createCommandLineWithoutConfig(Object command)
    {
        return new CommandLine(command)
                .setCaseInsensitiveEnumValuesAllowed(true)
                .registerConverter(ClientResourceEstimate.class, ClientResourceEstimate::new)
                .registerConverter(ClientSessionProperty.class, ClientSessionProperty::new)
                .registerConverter(ClientExtraCredential.class, ClientExtraCredential::new)
                .registerConverter(ExtraHeader.class, ExtraHeader::new)
                .registerConverter(HostAndPort.class, HostAndPort::fromString)
                .registerConverter(Duration.class, Duration::valueOf)
                .setResourceBundle(new TrinoResourceBundle())
                .setExecutionExceptionHandler((e, cmd, parseResult) -> {
                    if (cmd.getCommand() instanceof Console && ((Console) cmd.getCommand()).reportsAgentErrors()) {
                        cmd.getErr().println(AgentErrors.exception(e));
                        return 1;
                    }
                    // The theme is not resolved this early (e.g. for option parsing errors), so fall back to DARK.
                    cmd.getErr().println(formatCliErrorMessage(e, Theme.DARK, parseResult.hasMatchedOption(DEBUG_OPTION_NAME)));
                    return 1;
                });
    }

    public static String formatCliErrorMessage(Throwable throwable, Theme theme, boolean debug)
    {
        AttributedStringBuilder builder = new AttributedStringBuilder();
        String className = throwable.getClass().getName();
        String message = throwable.getMessage();
        if (debug && message != null) {
            builder.append(className).append(": ");
        }

        builder.append(requireNonNullElse(message, className), theme.cliError());

        if (debug) {
            String messagePattern = quote(message == null ? className : className + ": " + message);
            String stackTraceWithoutMessage = getStackTraceAsString(throwable).replaceFirst(messagePattern, "");
            builder.append(stackTraceWithoutMessage);
        }

        return builder.toAnsi();
    }

    private static Optional<File> getConfigFile()
    {
        return getConfigFile(System::getenv, USER_HOME.value());
    }

    static Optional<File> getConfigFile(Function<String, String> env, String userHome)
    {
        return getConfigSearchPaths(env, userHome)
                .filter(Optional::isPresent)
                .map(Optional::get)
                .map(Path::of)
                .filter(Files::exists)
                .findFirst()
                .map(Path::toFile);
    }

    private static Stream<Optional<String>> getConfigSearchPaths(Function<String, String> env, String userHome)
    {
        return Stream.of(
                Optional.ofNullable(emptyToNull(env.apply("TRINO_CONFIG"))),
                resolveConfigPath(userHome, ".trino_config"),
                resolveConfigPath(env.apply("XDG_CONFIG_HOME"), "trino/config"));
    }

    private static Optional<String> resolveConfigPath(String root, String file)
    {
        return Optional.ofNullable(emptyToNull(root))
                .map(Path::of)
                .filter(Files::exists)
                .map(path -> path.resolve(file).toString());
    }

    public static class VersionProvider
            implements IVersionProvider
    {
        @Override
        public String[] getVersion()
        {
            String version = getClass().getPackage().getImplementationVersion();
            return new String[] {"Trino CLI " + requireNonNullElse(version, "(version unknown)")};
        }
    }

    public static class TrinoResourceBundle
            extends ResourceBundle
    {
        private final Map<String, String> variables;

        public TrinoResourceBundle()
        {
            this.variables = ImmutableMap.<String, String>builder()
                    .put("ENCODINGS", Joiner.on(", ").join(getSupportedEncodings()))
                    .put("PREFERRED_ENCODINGS", getPreferredEncodings())
                    .buildOrThrow();
        }

        @Override
        protected Object handleGetObject(String key)
        {
            return variables.get(key);
        }

        @Override
        public Enumeration<String> getKeys()
        {
            return enumeration(variables.keySet());
        }
    }
}
