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
package io.trino.client.uri;

import okhttp3.HttpUrl;
import okhttp3.internal.tls.OkHostnameVerifier;

import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.SSLSession;

import static java.util.Objects.requireNonNull;

/**
 * Relaxes hostname verification for the configured server host only, on any port.
 * Other hosts, e.g. spooled segment storage, get okhttp's default verification.
 */
final class ServerOnlyHostnameVerifier
        implements HostnameVerifier
{
    private final String serverHost;
    private final HostnameVerifier serverVerifier;

    ServerOnlyHostnameVerifier(TrinoUri uri, HostnameVerifier serverVerifier)
    {
        this.serverHost = HttpUrl.get(uri.getHttpUri().toString()).host();
        this.serverVerifier = requireNonNull(serverVerifier, "serverVerifier is null");
    }

    @Override
    public boolean verify(String hostname, SSLSession session)
    {
        if (hostname.equals(serverHost)) {
            return serverVerifier.verify(hostname, session);
        }
        return OkHostnameVerifier.INSTANCE.verify(hostname, session);
    }
}
