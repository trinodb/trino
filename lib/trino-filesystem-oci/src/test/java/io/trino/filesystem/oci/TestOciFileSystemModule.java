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

import com.google.common.collect.ImmutableMap;
import com.google.inject.Injector;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.bootstrap.LifeCycleManager;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.Test;

import static io.trino.filesystem.oci.TestingOciApiKey.randomPrivateKey;
import static org.assertj.core.api.Assertions.assertThat;

final class TestOciFileSystemModule
{
    @Test
    void testApiKeyAuth()
    {
        Injector injector = new Bootstrap(new OciFileSystemModule())
                .doNotInitializeLogging()
                .disableSystemProperties()
                .quiet()
                .setRequiredConfigurationProperties(ImmutableMap.<String, String>builder()
                        .put("oci.auth-type", "API_KEY")
                        .put("oci.region", "me-dubai-1")
                        .put("oci.api-key.tenancy-id", "ocid1.tenancy.oc1..aaaaaaaatenancy")
                        .put("oci.api-key.user-id", "ocid1.user.oc1..aaaaaaaauser")
                        .put("oci.api-key.fingerprint", "20:3b:97:13:55:1c:5b:0d:d3:37:d8:50:4e:c5:3a:34")
                        .put("oci.api-key.private-key", randomPrivateKey())
                        .buildOrThrow())
                .initialize();
        try {
            OciFileSystemFactory fileSystemFactory = injector.getInstance(OciFileSystemFactory.class);
            assertThat(fileSystemFactory.create(ConnectorIdentity.ofUser("test"))).isInstanceOf(OciFileSystem.class);
        }
        finally {
            injector.getInstance(LifeCycleManager.class).stop();
        }
    }
}
