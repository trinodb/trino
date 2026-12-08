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

import com.oracle.bmc.http.client.HttpClientBuilder;
import com.oracle.bmc.http.client.HttpProvider;
import com.oracle.bmc.http.client.Serializer;

import java.util.OptionalInt;

public final class OciHttpProvider
        implements HttpProvider
{
    private static final OciJsonSerializer SERIALIZER = new OciJsonSerializer();

    private final OptionalInt maxConnections;

    // the SDK uses this provider for its own clients, which it never closes, so they hold no connections
    public OciHttpProvider()
    {
        this.maxConnections = OptionalInt.empty();
    }

    OciHttpProvider(int maxConnections)
    {
        this.maxConnections = OptionalInt.of(maxConnections);
    }

    @Override
    public HttpClientBuilder newBuilder()
    {
        return new OciHttpClientBuilder(maxConnections);
    }

    @Override
    public Serializer getSerializer()
    {
        return SERIALIZER;
    }
}
