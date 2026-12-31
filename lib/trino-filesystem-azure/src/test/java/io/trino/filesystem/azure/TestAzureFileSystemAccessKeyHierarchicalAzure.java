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
package io.trino.filesystem.azure;

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;

import java.io.IOException;

import static io.trino.filesystem.azure.AbstractTestAzureFileSystem.AccountKind.HIERARCHICAL;
import static io.trino.testing.SystemEnvironmentUtils.requireEnv;
import static org.assertj.core.api.Assertions.assertThat;

@TestInstance(Lifecycle.PER_CLASS)
class TestAzureFileSystemAccessKeyHierarchicalAzure
        extends AbstractTestAzureFileSystem
{
    @BeforeAll
    void setup()
            throws IOException
    {
        initializeWithAccessKeyAndMultipartWrites(requireEnv("ABFS_HIERARCHICAL_ACCOUNT"), requireEnv("ABFS_HIERARCHICAL_ACCESS_KEY"), HIERARCHICAL);
    }

    @Test
    void testCreateMissingDirectoryWithColdNamespaceCache()
            throws IOException
    {
        AzureFileSystemFactory factory = createFileSystemFactory(new AzureAuthAccessKey(requireEnv("ABFS_HIERARCHICAL_ACCESS_KEY")), new AzureFileSystemConfig());
        try {
            TrinoFileSystem fileSystem = factory.create(ConnectorIdentity.ofUser("test"));
            Location directory = getRootLocation().appendPath("missing/child");
            fileSystem.createDirectory(directory);
            assertThat(fileSystem.directoryExists(directory)).contains(true);
        }
        finally {
            factory.destroy();
        }
    }
}
