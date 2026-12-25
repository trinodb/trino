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
package io.trino.spill.filesystem;

import com.google.common.collect.ImmutableMap;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;

final class TestFileSystemSpillConfig
{
    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(FileSystemSpillConfig.class)
                .setAzureEnabled(false)
                .setGcsEnabled(false)
                .setS3Enabled(false)
                .setLocation(null));
    }

    @Test
    void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("fs.azure.enabled", "true")
                .put("fs.gcs.enabled", "true")
                .put("fs.s3.enabled", "true")
                .put("fs.location", "s3://bucket/spill/")
                .buildOrThrow();

        FileSystemSpillConfig expected = new FileSystemSpillConfig()
                .setAzureEnabled(true)
                .setGcsEnabled(true)
                .setS3Enabled(true)
                .setLocation("s3://bucket/spill/");

        assertFullMapping(properties, expected);
    }

    @Test
    void testValidation()
    {
        FileSystemSpillConfig config = new FileSystemSpillConfig();
        assertFailsValidation(config, "location", "must not be null", NotNull.class);
        assertFailsValidation(config, "fileSystemEnabled", "At least one of fs.azure.enabled, fs.s3.enabled, or fs.gcs.enabled must be true", AssertTrue.class);
        config.setLocation("s3://bucket/spill");
        assertFailsValidation(config, "locationEndingWithSlash", "fs.location must end with a slash", AssertTrue.class);
    }
}
