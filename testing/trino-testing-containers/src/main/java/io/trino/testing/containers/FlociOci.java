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
package io.trino.testing.containers;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;

public final class FlociOci
        extends GenericContainer<FlociOci>
{
    public static final String FLOCI_OCI_IMAGE = "floci/floci-oci:0.8.0";
    public static final String FLOCI_OCI_NAMESPACE = "floci-local";
    public static final String FLOCI_OCI_TENANCY_ID = "ocid1.tenancy.oc1..flocilocaltenancy0000000000000000000000000000000000000000";

    private static final int FLOCI_OCI_PORT = 4599;

    public FlociOci()
    {
        super(DockerImageName.parse(FLOCI_OCI_IMAGE));
        addExposedPort(FLOCI_OCI_PORT);
        waitingFor(Wait.forHttp("/_floci/health").forPort(FLOCI_OCI_PORT));
    }

    public URI getEndpoint()
    {
        return URI.create("http://%s:%s".formatted(getHost(), getMappedPort(FLOCI_OCI_PORT)));
    }
}
