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
package io.trino.tests.product.cli;

import io.trino.testing.TestingProperties;
import io.trino.testing.containers.TrinoProductTestContainer;
import io.trino.testing.containers.environment.ProductTestEnvironment;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.trino.TrinoContainer;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * CLI product test environment with Trino and the packaged CLI executable.
 */
public class CliEnvironment
        extends ProductTestEnvironment
{
    private static final String CLI_CONTAINER_PATH = "/docker/trino-cli";
    private static final String DEFAULT_USER = "test";

    private TrinoContainer trino;

    @Override
    public void start()
    {
        if (trino != null && trino.isRunning()) {
            return;
        }

        Path cliJar = findCliJar();

        trino = TrinoProductTestContainer.builder()
                .build();

        // Copy CLI jar into container with executable permissions. Artifact downloads on CI do not
        // preserve the executable bit reliably, which breaks direct execution from bind mounts.
        trino.withCopyFileToContainer(MountableFile.forHostPath(cliJar, 0755), CLI_CONTAINER_PATH);

        TrinoProductTestContainer.startAndWait(trino);
    }

    @Override
    public Connection createTrinoConnection()
            throws SQLException
    {
        return TrinoProductTestContainer.createConnection(trino);
    }

    @Override
    public Connection createTrinoConnection(String user)
            throws SQLException
    {
        return TrinoProductTestContainer.createConnection(trino, user);
    }

    @Override
    public String getTrinoJdbcUrl()
    {
        return trino.getJdbcUrl();
    }

    @Override
    public boolean isRunning()
    {
        return trino != null && trino.isRunning();
    }

    @Override
    protected void doClose()
    {
        if (trino != null) {
            trino.close();
            trino = null;
        }
    }

    private static Path findCliJar()
    {
        String version = TestingProperties.getProjectVersion();
        Path projectRoot = findProjectRoot();
        Path cliJar = projectRoot.resolve("client/trino-cli/target/trino-cli-" + version + "-executable.jar");

        if (Files.exists(cliJar)) {
            return cliJar;
        }

        throw new IllegalStateException(
                "CLI jar not found at " + cliJar + ". " +
                        "Run 'mvn package -pl client/trino-cli -am -DskipTests' to build it.");
    }

    private static Path findProjectRoot()
    {
        Path current = Path.of(System.getProperty("user.dir")).toAbsolutePath();
        while (current != null) {
            Path cliPom = current.resolve("client/trino-cli/pom.xml");
            if (Files.exists(cliPom)) {
                return current;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("Could not find project root (directory containing client/trino-cli/pom.xml). Current dir: " + System.getProperty("user.dir"));
    }

    public TrinoContainer getTrinoContainer()
    {
        return trino;
    }

    private String getInternalServerUrl()
    {
        return "http://localhost:8080";
    }

    public ExecResult executeCli(String... args)
            throws IOException, InterruptedException
    {
        List<String> command = new ArrayList<>();
        command.add("java");
        command.add("-jar");
        command.add(CLI_CONTAINER_PATH);
        command.add("--server");
        command.add(getInternalServerUrl());
        command.add("--user");
        command.add(DEFAULT_USER);
        command.addAll(List.of(args));

        return trino.execInContainer(command.toArray(new String[0]));
    }

    public ExecResult executeCliWithStdin(String stdinContent, String... args)
            throws IOException, InterruptedException
    {
        List<String> command = new ArrayList<>();
        command.add("java");
        command.add("-jar");
        command.add(CLI_CONTAINER_PATH);
        command.add("--server");
        command.add(getInternalServerUrl());
        command.add("--user");
        command.add(DEFAULT_USER);
        command.addAll(List.of(args));

        String shellCommand = String.join(" ", escapeCommand(command)) + " <<'TRINOSQL'\n" + stdinContent + "\nTRINOSQL";

        return trino.execInContainer("/bin/bash", "-c", shellCommand);
    }

    public ExecResult executeCliWithFile(String filePath, String... additionalArgs)
            throws IOException, InterruptedException
    {
        List<String> command = new ArrayList<>();
        command.add("java");
        command.add("-jar");
        command.add(CLI_CONTAINER_PATH);
        command.add("--server");
        command.add(getInternalServerUrl());
        command.add("--user");
        command.add(DEFAULT_USER);
        command.add("--file");
        command.add(filePath);
        command.addAll(List.of(additionalArgs));

        return trino.execInContainer(command.toArray(new String[0]));
    }

    private List<String> escapeCommand(List<String> command)
    {
        return command.stream()
                .map(this::escapeForBash)
                .toList();
    }

    private String escapeForBash(String value)
    {
        return "'" + value.replace("'", "'\\''") + "'";
    }
}
