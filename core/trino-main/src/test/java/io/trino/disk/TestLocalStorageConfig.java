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
package io.trino.disk;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.configuration.validation.FileExists;
import jakarta.validation.constraints.AssertTrue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;

final class TestLocalStorageConfig
{
    @TempDir
    private Path directory;

    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(LocalStorageConfig.class)
                .setLocalStoragePaths(ImmutableList.of()));
    }

    @Test
    void testExplicitPropertyMappings()
            throws IOException
    {
        Path first = Files.createDirectory(directory.resolve("first"));
        Path second = Files.createDirectory(directory.resolve("second"));
        Map<String, String> properties = ImmutableMap.of("node.local-storage-path", first + "," + second);

        LocalStorageConfig expected = new LocalStorageConfig()
                .setLocalStoragePaths(ImmutableList.of(first.toString(), second.toString()));

        assertFullMapping(properties, expected);
    }

    @Test
    void testMissingPath()
    {
        Path missing = directory.resolve("missing");
        assertFailsValidation(
                new LocalStorageConfig().setLocalStoragePaths(ImmutableList.of(missing.toString())),
                "localStoragePaths[0].<list element>",
                "file does not exist: " + missing,
                FileExists.class);
    }

    @Test
    void testNestedPaths()
    {
        assertFailsValidation(
                new LocalStorageConfig().setLocalStoragePaths(ImmutableList.of(directory.toString(), directory.resolve("nested").toString())),
                "localStoragePathsDisjoint",
                "node.local-storage-path must not contain a directory twice, or a directory inside another one",
                AssertTrue.class);
    }
}
