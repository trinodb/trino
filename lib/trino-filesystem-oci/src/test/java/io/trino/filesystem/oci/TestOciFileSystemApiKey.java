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
package io.trino.filesystem.oci;

import com.google.common.io.Closer;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.IOException;
import java.util.UUID;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.filesystem.oci.OciFileSystemConfig.AuthType.API_KEY;
import static io.trino.testing.SystemEnvironmentUtils.requireEnv;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
final class TestOciFileSystemApiKey
        extends AbstractTestOciFileSystem
{
    private Location bucketLocation;

    @BeforeAll
    void setup()
    {
        OciFileSystemConfig config = new OciFileSystemConfig()
                .setAuthType(API_KEY)
                .setRegion(requireEnv("OCI_REGION"))
                .setStreamingPartSize(DataSize.of(5, MEGABYTE));
        OciApiKeyAuthConfig authConfig = new OciApiKeyAuthConfig()
                .setTenancyId(requireEnv("OCI_TENANCY_ID"))
                .setUserId(requireEnv("OCI_USER_ID"))
                .setFingerprint(requireEnv("OCI_FINGERPRINT"))
                .setPrivateKey(requireEnv("OCI_PRIVATE_KEY"));
        bucketLocation = Location.of("oci://%s@%s/".formatted(requireEnv("OCI_BUCKET"), requireEnv("OCI_NAMESPACE")));
        // the tests delete everything under their root, so the root is a new prefix in the bucket
        initialize(config, new OciApiKeyAuth(authConfig), Location.of("%s%s/".formatted(bucketLocation, UUID.randomUUID())));
    }

    @Test
    @Override
    public void testDirectoryExists()
            throws IOException
    {
        // the root of these tests is a prefix in the bucket, and a prefix only exists while an object is under it
        assertThatThrownBy(super::testDirectoryExists)
                .hasMessageContaining("Expecting Optional to contain");

        assertThat(getFileSystem().directoryExists(bucketLocation)).contains(true);
        assertThat(getFileSystem().directoryExists(getRootLocation())).isEmpty();
        try (Closer closer = Closer.create()) {
            Location file = createBlob(closer, "testDirectoryExistsDir/file.csv");
            assertThat(getFileSystem().directoryExists(getRootLocation())).contains(true);
            assertThat(getFileSystem().directoryExists(createLocation("testDirectoryExistsDir"))).contains(true);
            assertThat(getFileSystem().directoryExists(createLocation(UUID.randomUUID().toString()))).isEmpty();
            assertThat(getFileSystem().directoryExists(file)).isEmpty();
        }
    }
}
