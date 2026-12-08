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

import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.model.CreateBucketDetails;
import com.oracle.bmc.objectstorage.requests.CreateBucketRequest;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.testing.containers.FlociOci;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.filesystem.oci.OciFileSystemConfig.AuthType.API_KEY;
import static io.trino.filesystem.oci.TestingOciApiKey.randomApiKeyAuthConfig;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.FlociOci.FLOCI_OCI_NAMESPACE;
import static io.trino.testing.containers.FlociOci.FLOCI_OCI_TENANCY_ID;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
final class TestOciFileSystemFloci
        extends AbstractTestOciFileSystem
{
    @Container
    private static final FlociOci FLOCI_OCI = new FlociOci();

    @BeforeAll
    void setup()
            throws Exception
    {
        OciFileSystemConfig config = new OciFileSystemConfig()
                .setAuthType(API_KEY)
                .setEndpoint(FLOCI_OCI.getEndpoint().toString())
                .setStreamingPartSize(DataSize.of(5, MEGABYTE));
        // requests signed for another tenancy get NamespaceNotFound from the emulator
        OciAuth auth = new OciApiKeyAuth(randomApiKeyAuthConfig().setTenancyId(FLOCI_OCI_TENANCY_ID));
        String bucket = "test-bucket-" + randomNameSuffix();
        try (ObjectStorage client = new OciClientFactory(config, auth).create()) {
            client.createBucket(CreateBucketRequest.builder()
                    .namespaceName(FLOCI_OCI_NAMESPACE)
                    .createBucketDetails(CreateBucketDetails.builder()
                            .name(bucket)
                            .compartmentId(FLOCI_OCI_TENANCY_ID)
                            .build())
                    .build());
        }
        initialize(config, auth, Location.of("oci://%s@%s/".formatted(bucket, FLOCI_OCI_NAMESPACE)));
    }

    @Test
    @Override
    public void testReadingEmptyFile()
    {
        // the emulator answers a suffix range on an empty object with the invalid Content-Range "bytes 0--1/0"
        assertThatThrownBy(super::testReadingEmptyFile)
                .hasMessageContaining("Failed to open OCI file: " + getRootLocation())
                .hasRootCauseMessage("Must provide <start>-<end> format for range request: 0--1/0");
    }
}
