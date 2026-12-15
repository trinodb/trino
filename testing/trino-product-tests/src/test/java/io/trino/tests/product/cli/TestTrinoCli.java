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

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container.ExecResult;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.stream.Collectors.toList;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Smoke tests verifying the packaged Trino CLI executable against a running server.
 */
@ProductTest
@RequiresEnvironment(CliEnvironment.class)
@TestGroup.Cli
class TestTrinoCli
{
    private static final List<String> NATION_TABLE_BATCH_LINES = List.of(
            "\"0\",\"ALGERIA\",\"0\",\" haggle. carefully final deposits detect slyly agai\"",
            "\"1\",\"ARGENTINA\",\"1\",\"al foxes promise slyly according to the regular accounts. bold requests alon\"",
            "\"2\",\"BRAZIL\",\"1\",\"y alongside of the pending deposits. carefully special packages are about the ironic forges. slyly special \"",
            "\"3\",\"CANADA\",\"1\",\"eas hang ironic, silent packages. slyly regular packages are furiously over the tithes. fluffily bold\"",
            "\"4\",\"EGYPT\",\"4\",\"y above the carefully unusual theodolites. final dugouts are quickly across the furiously regular d\"",
            "\"5\",\"ETHIOPIA\",\"0\",\"ven packages wake quickly. regu\"",
            "\"6\",\"FRANCE\",\"3\",\"refully final requests. regular, ironi\"",
            "\"7\",\"GERMANY\",\"3\",\"l platelets. regular accounts x-ray: unusual, regular acco\"",
            "\"8\",\"INDIA\",\"2\",\"ss excuses cajole slyly across the packages. deposits print aroun\"",
            "\"9\",\"INDONESIA\",\"2\",\" slyly express asymptotes. regular deposits haggle slyly. carefully ironic hockey players sleep blithely. carefull\"",
            "\"10\",\"IRAN\",\"4\",\"efully alongside of the slyly final dependencies. \"",
            "\"11\",\"IRAQ\",\"4\",\"nic deposits boost atop the quickly final requests? quickly regula\"",
            "\"12\",\"JAPAN\",\"2\",\"ously. final, express gifts cajole a\"",
            "\"13\",\"JORDAN\",\"4\",\"ic deposits are blithely about the carefully regular pa\"",
            "\"14\",\"KENYA\",\"0\",\" pending excuses haggle furiously deposits. pending, express pinto beans wake fluffily past t\"",
            "\"15\",\"MOROCCO\",\"0\",\"rns. blithely bold courts among the closely regular packages use furiously bold platelets?\"",
            "\"16\",\"MOZAMBIQUE\",\"0\",\"s. ironic, unusual asymptotes wake blithely r\"",
            "\"17\",\"PERU\",\"1\",\"platelets. blithely pending dependencies use fluffily across the even pinto beans. carefully silent accoun\"",
            "\"18\",\"CHINA\",\"2\",\"c dependencies. furiously express notornis sleep slyly regular accounts. ideas sleep. depos\"",
            "\"19\",\"ROMANIA\",\"3\",\"ular asymptotes are about the furious multipliers. express dependencies nag above the ironically ironic account\"",
            "\"20\",\"SAUDI ARABIA\",\"4\",\"ts. silent requests haggle. closely express packages sleep across the blithely\"",
            "\"21\",\"VIETNAM\",\"2\",\"hely enticingly express accounts. even, final \"",
            "\"22\",\"RUSSIA\",\"3\",\" requests against the platelets use never according to the quickly regular pint\"",
            "\"23\",\"UNITED KINGDOM\",\"3\",\"eans boost carefully special requests. accounts are. carefull\"",
            "\"24\",\"UNITED STATES\",\"1\",\"y final packages. slow foxes cajole quickly. quickly silent platelets breach ironic accounts. unusual pinto be\"");

    @Test
    void shouldDisplayVersion(CliEnvironment env)
            throws Exception
    {
        ExecResult result = env.executeCli("--version");

        assertThat(result.getExitCode()).isZero();
        assertThat(result.getStdout().trim()).isEqualTo("Trino CLI " + readTrinoCliVersion());
    }

    @Test
    void shouldRunBatchQuery(CliEnvironment env)
            throws Exception
    {
        ExecResult result = env.executeCli("--execute", "SELECT * FROM tpch.tiny.nation");

        assertThat(result.getExitCode()).isZero();
        assertThat(trimLines(result.getStdout())).containsAll(NATION_TABLE_BATCH_LINES);
    }

    @Test
    void shouldRunBatchQueryWithStdinRedirect(CliEnvironment env)
            throws Exception
    {
        ExecResult result = env.executeCliWithStdin("SELECT * FROM tpch.tiny.nation;");

        assertThat(result.getExitCode()).isZero();
        assertThat(trimLines(result.getStdout())).containsAll(NATION_TABLE_BATCH_LINES);
    }

    @Test
    void shouldRunQueryFromFile(CliEnvironment env)
            throws Exception
    {
        ExecResult createFile = env.getTrinoContainer().execInContainer(
                "/bin/bash",
                "-c",
                "echo 'SELECT * FROM tpch.tiny.nation;' > /tmp/test_query.sql");
        assertThat(createFile.getExitCode()).isZero();

        ExecResult result = env.executeCliWithFile("/tmp/test_query.sql");

        assertThat(result.getExitCode()).isZero();
        assertThat(trimLines(result.getStdout())).containsAll(NATION_TABLE_BATCH_LINES);
    }

    @Test
    void shouldFailOnUnknownPropertyInConfigFile(CliEnvironment env)
            throws Exception
    {
        ExecResult result = env.getTrinoContainer().execInContainer(
                "/bin/bash",
                "-c",
                "printf 'catalog=tpch\\nunknown_property=value\\n' > /tmp/bad_trino_config && " +
                        "TRINO_CONFIG=/tmp/bad_trino_config java -jar /docker/trino-cli --server http://localhost:8080 --user test --execute 'SELECT 1'");

        assertThat(result.getExitCode()).isEqualTo(1);
        assertThat(result.getStderr()).contains("unknown_property");
    }

    @Test
    void shouldContinueWithIgnoreErrorsAndExitNonZero(CliEnvironment env)
            throws Exception
    {
        ExecResult createFile = env.getTrinoContainer().execInContainer(
                "/bin/bash",
                "-c",
                "printf 'SELECT * FROM tpch.tiny.missing_table;\\nSELECT 42;\\n' > /tmp/ignore_errors.sql");
        assertThat(createFile.getExitCode()).isZero();

        ExecResult stopOnError = env.executeCliWithFile("/tmp/ignore_errors.sql");

        assertThat(stopOnError.getExitCode()).isNotZero();
        assertThat(trimLines(stopOnError.getStdout())).isEmpty();
        assertThat(stopOnError.getStderr()).contains("does not exist");

        ExecResult result = env.executeCliWithFile("/tmp/ignore_errors.sql", "--ignore-errors");

        assertThat(result.getExitCode()).isNotZero();
        assertThat(trimLines(result.getStdout())).containsExactly("\"42\"");
        assertThat(result.getStderr()).contains("does not exist");
    }

    private static List<String> trimLines(String output)
    {
        return Arrays.stream(output.split("\n"))
                .map(String::trim)
                .filter(line -> !line.isEmpty())
                .collect(toList());
    }

    private static String readTrinoCliVersion()
    {
        try (var input = TestTrinoCli.class.getClassLoader().getResourceAsStream("trino-cli-version.txt")) {
            if (input == null) {
                throw new IllegalStateException("Resource not found: trino-cli-version.txt");
            }
            String version = new String(input.readAllBytes(), UTF_8).trim();
            if (version.isEmpty()) {
                throw new IllegalStateException("trino-cli-version.txt is empty");
            }
            return version;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
