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

import com.google.common.collect.ImmutableList;
import com.google.common.io.Resources;
import mockwebserver3.Dispatcher;
import mockwebserver3.MockResponse;
import mockwebserver3.MockWebServer;
import mockwebserver3.RecordedRequest;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.net.ssl.ExtendedSSLSession;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SNIServerName;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.X509ExtendedKeyManager;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.net.UnknownHostException;
import java.security.KeyStore;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static com.google.common.net.HttpHeaders.CONTENT_TYPE;
import static io.trino.client.OkHttpUtil.setupSsl;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestSSL
{
    private static final String ALL_CERTS = Resources.getResource("certs/certs.crt").getPath();
    private static final String LOCALHOST_CERT = Resources.getResource("certs/localhost.crt").getPath();
    private static final String DIFFERENTHOST_CERT = Resources.getResource("certs/differenthost.crt").getPath();
    private static final String KEY_STORE_PASSWORD = "Pass1234";
    private MockWebServer server;
    private int httpsPort;

    @BeforeAll
    public void setUp()
            throws Exception
    {
        KeyStore keyStore = KeyStore.getInstance(KeyStore.getDefaultType());
        try (InputStream inputStream = Resources.getResource("certs/certs.jks").openStream()) {
            keyStore.load(inputStream, KEY_STORE_PASSWORD.toCharArray());
        }
        KeyManagerFactory keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManagerFactory.init(keyStore, KEY_STORE_PASSWORD.toCharArray());
        X509ExtendedKeyManager delegate = (X509ExtendedKeyManager) keyManagerFactory.getKeyManagers()[0];
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(new KeyManager[] {new SniKeyManager(delegate)}, null, null);

        server = new MockWebServer();
        server.useHttps(sslContext.getSocketFactory());
        server.setDispatcher(new Dispatcher()
        {
            @Override
            public MockResponse dispatch(RecordedRequest request)
            {
                return new MockResponse.Builder()
                        .addHeader(CONTENT_TYPE, "text/plain")
                        .body("OK")
                        .build();
            }
        });
        server.start(InetAddress.getByName("127.0.0.1"), 0);
        httpsPort = server.getPort();
    }

    @AfterAll
    public void tearDown()
    {
        server.close();
    }

    @ParameterizedTest
    @MethodSource("sslConfigurations")
    public void testSSL(String trustStorePath, List<String> trustedHosts, List<String> untrustedHosts)
            throws IOException
    {
        OkHttpClient client = newHttpClient(trustStorePath);

        for (String trustedHost : trustedHosts) {
            try (Response response = client.newCall(new Request.Builder()
                            .url(String.format("https://%s:%s", trustedHost, httpsPort))
                            .build())
                    .execute()) {
                assertThat(response.code()).isEqualTo(200);
                assertThat(response.body().string()).isEqualTo("OK");
            }
        }

        for (String untrustedHost : untrustedHosts) {
            assertThatThrownBy(() -> {
                client.newCall(new Request.Builder()
                                .url(String.format("https://%s:%s", untrustedHost, httpsPort))
                                .build())
                        .execute();
            }).isInstanceOf(SSLHandshakeException.class)
                    .hasMessageContaining("unable to find valid certification path to requested target");
        }
    }

    public static Stream<Arguments> sslConfigurations()
    {
        return Stream.of(
                Arguments.of(LOCALHOST_CERT, ImmutableList.of("localhost"), ImmutableList.of("differenthost.local")),
                Arguments.of(DIFFERENTHOST_CERT, ImmutableList.of("differenthost.local"), ImmutableList.of("localhost")),
                Arguments.of(ALL_CERTS, ImmutableList.of("localhost", "differenthost.local"), ImmutableList.of()));
    }

    private static OkHttpClient newHttpClient(String trustStorePath)
    {
        OkHttpClient.Builder clientBuilder = new OkHttpClient.Builder()
                .followRedirects(false)
                .dns(hostname -> {
                    if ("localhost".equals(hostname) || "differenthost.local".equals(hostname)) {
                        return ImmutableList.of(InetAddress.getByName("127.0.0.1"));
                    }
                    throw new UnknownHostException("Unknown host: " + hostname);
                });
        setupSsl(
                clientBuilder,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                false,
                Optional.of(trustStorePath),
                Optional.empty(),
                Optional.empty(),
                false);
        return clientBuilder.build();
    }

    private static final class SniKeyManager
            extends X509ExtendedKeyManager
    {
        private final X509ExtendedKeyManager delegate;

        private SniKeyManager(X509ExtendedKeyManager delegate)
        {
            this.delegate = delegate;
        }

        @Override
        public String[] getClientAliases(String keyType, Principal[] issuers)
        {
            return delegate.getClientAliases(keyType, issuers);
        }

        @Override
        public String chooseClientAlias(String[] keyType, Principal[] issuers, Socket socket)
        {
            return delegate.chooseClientAlias(keyType, issuers, socket);
        }

        @Override
        public String[] getServerAliases(String keyType, Principal[] issuers)
        {
            return delegate.getServerAliases(keyType, issuers);
        }

        @Override
        public String chooseServerAlias(String keyType, Principal[] issuers, Socket socket)
        {
            SSLSession session = ((SSLSocket) socket).getHandshakeSession();
            if (session instanceof ExtendedSSLSession) {
                for (SNIServerName name : ((ExtendedSSLSession) session).getRequestedServerNames()) {
                    if (name instanceof SNIHostName) {
                        String hostName = ((SNIHostName) name).getAsciiName();
                        if (hostName.equals("localhost")) {
                            return "localhost";
                        }
                        if (hostName.equals("differenthost.local")) {
                            return "differenthost";
                        }
                    }
                }
            }
            return null;
        }

        @Override
        public X509Certificate[] getCertificateChain(String alias)
        {
            return delegate.getCertificateChain(alias);
        }

        @Override
        public PrivateKey getPrivateKey(String alias)
        {
            return delegate.getPrivateKey(alias);
        }
    }
}
