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

import com.google.common.collect.ImmutableList;
import io.trino.client.AllowedHostsInterceptor;
import io.trino.client.ClientException;
import io.trino.client.DisallowLocalRedirectInterceptor;
import io.trino.client.DnsResolver;
import io.trino.client.auth.external.ClientCredentialsAuthenticator;
import io.trino.client.auth.external.CompositeRedirectHandler;
import io.trino.client.auth.external.ExternalAuthenticator;
import io.trino.client.auth.external.HttpTokenPoller;
import io.trino.client.auth.external.KnownToken;
import io.trino.client.auth.external.RedirectHandler;
import io.trino.client.auth.external.TokenPoller;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;
import okhttp3.internal.tls.LegacyHostnameVerifier;

import javax.net.ssl.HostnameVerifier;

import java.io.File;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.client.KerberosUtil.defaultCredentialCachePath;
import static io.trino.client.OkHttpUtil.basicAuth;
import static io.trino.client.OkHttpUtil.extraHeaders;
import static io.trino.client.OkHttpUtil.includeExcludedCredentials;
import static io.trino.client.OkHttpUtil.isSslStoreConfigured;
import static io.trino.client.OkHttpUtil.setupCookieJar;
import static io.trino.client.OkHttpUtil.setupHttpLogging;
import static io.trino.client.OkHttpUtil.setupHttpProxy;
import static io.trino.client.OkHttpUtil.setupInsecureSsl;
import static io.trino.client.OkHttpUtil.setupKerberos;
import static io.trino.client.OkHttpUtil.setupSocksProxy;
import static io.trino.client.OkHttpUtil.setupSsl;
import static io.trino.client.OkHttpUtil.setupTimeouts;
import static io.trino.client.OkHttpUtil.userAgent;
import static io.trino.client.auth.external.ExternalAuthenticator.REDIRECT_URI_FIELD;
import static io.trino.client.uri.ConnectionProperties.SslVerificationMode.CA;
import static io.trino.client.uri.ConnectionProperties.SslVerificationMode.FULL;
import static io.trino.client.uri.ConnectionProperties.SslVerificationMode.NONE;
import static java.lang.Math.toIntExact;

public class HttpClientFactory
{
    // Pre-signed URIs of spooled segments in the default STORAGE retrieval mode point to these hosts
    private static final List<String> OBJECT_STORAGE_HOSTS = ImmutableList.of(
            "s3.amazonaws.com",
            "*.s3.amazonaws.com",
            "s3.*.amazonaws.com",
            "*.s3.*.amazonaws.com",
            "s3.dualstack.*.amazonaws.com",
            "*.s3.dualstack.*.amazonaws.com",
            "s3-fips.*.amazonaws.com",
            "*.s3-fips.*.amazonaws.com",
            "s3-fips.dualstack.*.amazonaws.com",
            "*.s3-fips.dualstack.*.amazonaws.com",
            "*.s3-accelerate.amazonaws.com",
            "*.s3-accelerate.dualstack.amazonaws.com",
            "s3.*.amazonaws.com.cn",
            "*.s3.*.amazonaws.com.cn",
            "s3.dualstack.*.amazonaws.com.cn",
            "*.s3.dualstack.*.amazonaws.com.cn",
            "storage.googleapis.com",
            "*.storage.googleapis.com",
            "*.blob.core.windows.net",
            "*.dfs.core.windows.net");

    private HttpClientFactory() {}

    public static OkHttpClient.Builder toHttpClientBuilder(TrinoUri uri, String userAgent)
    {
        OkHttpClient.Builder builder = baseClientBuilder(uri, userAgent, authenticatedHostnameVerifier(uri));
        setupCookieJar(builder);

        if (uri.isLegacySendCredentialsOnAllRequests()) {
            builder.addInterceptor(includeExcludedCredentials());
        }

        if (uri.isHostRestrictionEnabled()) {
            builder.addNetworkInterceptor(allowedHostsInterceptor(uri, ImmutableList.of()));
        }

        if (uri.hasPassword()) {
            if (!uri.isUseSecureConnection()) {
                throw new RuntimeException("TLS/SSL is required for authentication with username and password");
            }
            builder.addNetworkInterceptor(basicAuth(uri.getRequiredUser(), uri.getPassword().orElseThrow(() -> new RuntimeException("Password expected"))));
        }

        if (uri.getKerberosRemoteServiceName().isPresent()) {
            if (!uri.isUseSecureConnection()) {
                throw new RuntimeException("TLS/SSL is required for Kerberos authentication");
            }
            setupKerberos(
                    builder,
                    uri.getRequiredKerberosServicePrincipalPattern(),
                    uri.getRequiredKerberosRemoteServiceName(),
                    uri.getRequiredKerberosUseCanonicalHostname(),
                    uri.getKerberosPrincipal(),
                    uri.getKerberosConfigPath(),
                    uri.getKerberosKeytabPath(),
                    Optional.ofNullable(uri.getKerberosCredentialCachePath()
                            .orElseGet(() -> defaultCredentialCachePath().map(File::new).orElse(null))),
                    uri.getKerberosDelegation(),
                    uri.getKerberosConstrainedDelegation());
        }

        if (uri.getAccessToken().isPresent()) {
            if (!uri.isUseSecureConnection()) {
                throw new RuntimeException("TLS/SSL required for authentication using an access token");
            }
            // Pre-seed the token so the interceptor injects it on the first request; the
            // authenticator transparently refreshes it via x_token_server on expiry.
            KnownToken knownToken = KnownToken.withInitialToken(uri.getAccessToken().get());
            ExternalAuthenticator externalAuthenticator = new ExternalAuthenticator(
                    redirectUri -> {},
                    new HttpTokenPoller(builder.build()),
                    knownToken,
                    Duration.ofMinutes(2));
            builder.addNetworkInterceptor(externalAuthenticator);
            builder.authenticator((route, response) -> {
                // If x_redirect_server is present the server requires a full browser-based
                // OAuth2 flow, which cannot be done with a static access token. Return null
                // so OkHttp surfaces the 401 as an authentication failure.
                boolean requiresRedirect = response.challenges().stream()
                        .filter(challenge -> challenge.scheme().equalsIgnoreCase("Bearer"))
                        .anyMatch(challenge -> challenge.authParams().containsKey(REDIRECT_URI_FIELD));
                if (requiresRedirect) {
                    return null;
                }
                return externalAuthenticator.authenticate(route, response);
            });
        }

        if (uri.isClientCredentialsAuthenticationEnabled()) {
            if (!uri.isUseSecureConnection()) {
                throw new RuntimeException("TLS/SSL is required for authentication with client credentials");
            }
            ClientCredentialsAuthenticator clientCredentialsAuthenticator = new ClientCredentialsAuthenticator(
                    tokenEndpointClient(builder, uri),
                    uri.getOauth2ClientId().get(),
                    uri.getOauth2ClientSecret().get(),
                    uri.getOauth2TokenEndpoint(),
                    uri.getOauth2Scope());
            builder.addNetworkInterceptor(clientCredentialsAuthenticator);
            builder.authenticator(clientCredentialsAuthenticator);
        }

        if (!uri.getExtraHeaders().isEmpty()) {
            builder.addNetworkInterceptor(extraHeaders(uri.getExtraHeaders()));
        }

        if (uri.isExternalAuthenticationEnabled()) {
            if (!uri.isUseSecureConnection()) {
                throw new RuntimeException("TLS/SSL required for authentication using external authorization");
            }

            // create HTTP client that shares the same settings, but without the external authenticator
            TokenPoller poller = new HttpTokenPoller(builder.build());

            Duration timeout = uri.getExternalAuthenticationTimeout()
                    .map(value -> Duration.ofMillis(value.toMillis()))
                    .orElse(Duration.ofMinutes(2));

            KnownTokenCache knownTokenCache = uri.getExternalAuthenticationTokenCache();
            Optional<RedirectHandler> configuredHandler = uri.getExternalRedirectStrategies()
                    .map(CompositeRedirectHandler::new)
                    .map(RedirectHandler.class::cast);

            RedirectHandler redirectHandler = TrinoUri.getRedirectHandler()
                    .orElseGet(() -> configuredHandler.orElseThrow(() -> new RuntimeException("External authentication redirect handler is not configured")));

            ExternalAuthenticator authenticator = new ExternalAuthenticator(
                    redirectHandler, poller, knownTokenCache.create(), timeout);

            builder.authenticator(authenticator);
            builder.addNetworkInterceptor(authenticator);
        }

        return builder;
    }

    public static OkHttpClient.Builder unauthenticatedClientBuilder(TrinoUri uri, String userAgent)
    {
        OkHttpClient.Builder builder = baseClientBuilder(uri, userAgent, segmentHostnameVerifier(uri));
        // Only segments, which carry no credentials, can go to object storage, because anyone can create a matching host
        if (uri.isHostRestrictionEnabled()) {
            builder.addNetworkInterceptor(allowedHostsInterceptor(uri, OBJECT_STORAGE_HOSTS));
        }
        return builder;
    }

    private static OkHttpClient.Builder baseClientBuilder(TrinoUri uri, String userAgent, Optional<HostnameVerifier> hostnameVerifier)
    {
        OkHttpClient.Builder builder = new OkHttpClient.Builder();
        setupUserAgent(builder, userAgent);
        setupSocksProxy(builder, uri.getSocksProxy());
        setupHttpProxy(builder, uri.getHttpProxy());
        setupTimeouts(builder, toIntExact(uri.getTimeout().toMillis()), TimeUnit.MILLISECONDS);
        setupHttpLogging(builder, uri.getHttpLoggingLevel());

        if (uri.isLocalRedirectDisallowed()) {
            builder.addNetworkInterceptor(new DisallowLocalRedirectInterceptor());
        }

        if (uri.isUseSecureConnection()) {
            ConnectionProperties.SslVerificationMode sslVerificationMode = uri.getSslVerification();
            if (sslVerificationMode.equals(FULL) || sslVerificationMode.equals(CA)) {
                setupSsl(
                        builder,
                        uri.getSslKeyStorePath(),
                        uri.getSslKeyStorePassword(),
                        uri.getSslKeyStoreType(),
                        uri.getSslUseSystemKeyStore(),
                        uri.getSslTrustStorePath(),
                        uri.getSslTrustStorePassword(),
                        uri.getSslTrustStoreType(),
                        uri.getSslUseSystemTrustStore());
            }

            if (sslVerificationMode.equals(NONE)) {
                setupInsecureSsl(builder);
            }

            hostnameVerifier.ifPresent(builder::hostnameVerifier);
        }

        uri.getDnsResolver().ifPresent(resolverClass -> builder.dns(instantiateDnsResolver(resolverClass, uri.getDnsResolverContext())::lookup));

        return builder;
    }

    // redirects, next URIs and token endpoints may be on hosts that the server certificate does not name, for example
    // a routing proxy that redirects to a coordinator, so for compatibility the authenticated client relaxes every host
    private static Optional<HostnameVerifier> authenticatedHostnameVerifier(TrinoUri uri)
    {
        ConnectionProperties.SslVerificationMode sslVerificationMode = uri.getSslVerification();
        switch (sslVerificationMode) {
            case FULL: {
                Optional<String> hostnameInCertificate = uri.getHostnameInCertificate();
                if (hostnameInCertificate.isPresent()) {
                    return Optional.of(certificateHostnameVerifier(hostnameInCertificate.get()));
                }
                if (isSslStoreConfigured(uri.getSslKeyStorePath(), uri.getSslUseSystemKeyStore(), uri.getSslTrustStorePath(), uri.getSslUseSystemTrustStore())) {
                    // OkHttpUtil#setupSsl used to install LegacyHostnameVerifier whenever a key, trust or system store was configured;
                    // this keeps that common name fallback, for every host here (the segment client limits it to the server host)
                    return Optional.of(LegacyHostnameVerifier.INSTANCE);
                }
                return Optional.empty();
            }
            case CA:
                return Optional.of((hostname, session) -> true);
            case NONE:
                return Optional.empty();
        }
        throw new IllegalArgumentException("Unsupported SSL verification mode: " + sslVerificationMode);
    }

    // the segment client applies the relaxations of the authenticated client to the server host of the connection URL only,
    // other hosts are verified against their own name
    private static Optional<HostnameVerifier> segmentHostnameVerifier(TrinoUri uri)
    {
        return authenticatedHostnameVerifier(uri).map(verifier -> new ServerOnlyHostnameVerifier(uri, verifier));
    }

    private static HostnameVerifier certificateHostnameVerifier(String certificateHostname)
    {
        return (hostname, session) -> LegacyHostnameVerifier.INSTANCE.verify(certificateHostname, session);
    }

    protected static void setupUserAgent(OkHttpClient.Builder builder, String userAgent)
    {
        builder.addInterceptor(userAgent(userAgent));
    }

    private static AllowedHostsInterceptor allowedHostsInterceptor(TrinoUri uri, List<String> additionalHosts)
    {
        List<String> allowedHosts = ImmutableList.<String>builder()
                .add(HttpUrl.get(uri.getHttpUri()).host())
                .addAll(uri.getAllowedHosts())
                .addAll(additionalHosts)
                .build();
        return new AllowedHostsInterceptor(allowedHosts, uri.isUseSecureConnection());
    }

    private static OkHttpClient tokenEndpointClient(OkHttpClient.Builder builder, TrinoUri uri)
    {
        OkHttpClient.Builder tokenEndpointClient = builder.build().newBuilder();
        if (uri.isHostRestrictionEnabled()) {
            // The token endpoint is allowed only for token requests, so it never receives the access token
            List<String> tokenEndpointHost = uri.getOauth2TokenEndpoint()
                    .map(endpoint -> HttpUrl.get(endpoint).host())
                    .stream()
                    .collect(toImmutableList());
            tokenEndpointClient.networkInterceptors().removeIf(AllowedHostsInterceptor.class::isInstance);
            tokenEndpointClient.addNetworkInterceptor(allowedHostsInterceptor(uri, tokenEndpointHost));
        }
        return tokenEndpointClient.build();
    }

    private static DnsResolver instantiateDnsResolver(Class<? extends DnsResolver> resolverClass, String context)
    {
        try {
            return resolverClass.getConstructor(String.class).newInstance(context);
        }
        catch (ReflectiveOperationException e) {
            throw new ClientException("Unable to instantiate custom DNS resolver " + resolverClass.getName(), e);
        }
    }
}
