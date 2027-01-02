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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import picocli.CommandLine.Model.ArgSpec;
import picocli.CommandLine.Model.CommandSpec;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.HashSet;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.io.Resources.getResource;
import static com.google.common.io.Resources.toByteArray;
import static io.trino.cli.Trino.createCommandLineWithoutConfig;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A native executable can only reflect on the classes listed in its reachability metadata, and a missing one fails at run time.
 */
public class TestNativeImageMetadata
{
    private static final String METADATA = "META-INF/native-image/io.trino/trino-cli/reachability-metadata.json";

    @Test
    public void testCommandLineClassesAreRegistered()
            throws IOException
    {
        Set<String> fields = new HashSet<>();
        Set<String> constructors = new HashSet<>();

        CommandSpec commandSpec = createCommandLineWithoutConfig(new Console()).getCommandSpec();
        for (ArgSpec argument : commandSpec.args()) {
            fields.add(((Field) argument.userObject()).getDeclaringClass().getName());
            for (Object converter : argument.converters()) {
                constructors.add(converter.getClass().getName());
            }
        }
        // created by picocli from their class
        for (CommandSpec mixin : commandSpec.mixins().values()) {
            constructors.add(mixin.userObject().getClass().getName());
        }
        constructors.add(commandSpec.versionProvider().getClass().getName());

        assertThat(registeredTypes("allDeclaredFields")).isEqualTo(fields);
        assertThat(registeredTypes("allDeclaredConstructors")).isEqualTo(constructors);
    }

    private static Set<String> registeredTypes(String access)
            throws IOException
    {
        return new ObjectMapper().readTree(toByteArray(getResource(METADATA))).get("reflection").valueStream()
                .filter(type -> type.path(access).asBoolean())
                .map(type -> type.get("type"))
                .map(JsonNode::asText)
                .collect(toImmutableSet());
    }
}
