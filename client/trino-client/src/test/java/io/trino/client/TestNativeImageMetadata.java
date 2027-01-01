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
package io.trino.client;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.google.common.reflect.ClassPath;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Executable;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.io.Resources.getResource;
import static com.google.common.io.Resources.toByteArray;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A native executable can only deserialize the classes listed in its reachability metadata, and a missing one fails at run time.
 */
public class TestNativeImageMetadata
{
    private static final String METADATA = "META-INF/native-image/io.trino/trino-client/reachability-metadata.json";

    @Test
    public void testDeserializedClassesAreRegistered()
            throws IOException
    {
        Set<String> constructors = new HashSet<>();
        Set<String> methods = new HashSet<>();
        for (ClassPath.ClassInfo classInfo : ClassPath.from(QueryResults.class.getClassLoader()).getAllClasses()) {
            if (!classInfo.getName().startsWith("io.trino.client.")) {
                continue;
            }
            Class<?> clazz = classInfo.load();
            if (!clazz.getProtectionDomain().getCodeSource().equals(QueryResults.class.getProtectionDomain().getCodeSource())) {
                continue; // test class
            }
            if (Arrays.stream(clazz.getDeclaredConstructors()).anyMatch(TestNativeImageMetadata::isCreator)) {
                constructors.add(clazz.getName());
            }
            if (Arrays.stream(clazz.getDeclaredMethods()).anyMatch(TestNativeImageMetadata::isCreator)) {
                methods.add(clazz.getName());
            }
            if (clazz.isAnnotationPresent(JsonDeserialize.class)) {
                constructors.add(clazz.getAnnotation(JsonDeserialize.class).using().getName());
            }
        }

        assertThat(registeredTypes("allDeclaredConstructors")).isEqualTo(constructors);
        assertThat(registeredTypes("allDeclaredMethods")).isEqualTo(methods);
    }

    private static boolean isCreator(Executable executable)
    {
        return executable.isAnnotationPresent(JsonCreator.class) ||
                Arrays.stream(executable.getParameters()).anyMatch(parameter -> parameter.isAnnotationPresent(JsonProperty.class));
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
