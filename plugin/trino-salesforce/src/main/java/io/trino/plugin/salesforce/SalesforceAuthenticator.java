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
package io.trino.plugin.salesforce;

import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.http.client.StringResponseHandler.StringResponse;
import io.airlift.json.JsonCodec;
import io.trino.plugin.salesforce.SalesforceConfig.AuthType;
import io.trino.spi.TrinoException;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.file.Files;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Throwables.getRootCause;
import static com.google.common.net.MediaType.FORM_DATA;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.http.client.StringResponseHandler.createStringResponseHandler;
import static io.airlift.json.JsonCodec.mapJsonCodec;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_AUTHENTICATION_ERROR;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_CONNECTION_ERROR;
import static io.trino.spi.StandardErrorCode.CONFIGURATION_INVALID;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

/// Supplies the access token of the single Salesforce identity a catalog runs as.
///
/// Salesforce token responses carry no lifetime, so a token is kept until Salesforce rejects it,
/// and is then requested again.
public class SalesforceAuthenticator
{
    private static final JsonCodec<Map<String, Object>> MAP_CODEC = mapJsonCodec(String.class, Object.class);
    private static final long JWT_LIFETIME_SECONDS = 180;

    private final HttpClient httpClient;
    private final AuthType authType;
    private final URI tokenUrl;
    private final Optional<String> clientId;
    private final Optional<String> clientSecret;
    private final Optional<String> jwtUsername;
    private final String jwtAudience;
    private final Optional<PrivateKey> jwtPrivateKey;

    private String token;

    @Inject
    public SalesforceAuthenticator(@ForSalesforce HttpClient httpClient, SalesforceConfig config)
    {
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.authType = config.getAuthType();
        this.tokenUrl = config.getTokenUrl().orElseGet(() -> config.getInstanceUrl().resolve("/services/oauth2/token"));
        this.clientId = config.getClientId();
        this.clientSecret = config.getClientSecret();
        this.jwtUsername = config.getJwtUsername();
        this.jwtAudience = config.getJwtAudience();
        if (authType == AuthType.JWT) {
            this.jwtPrivateKey = config.getJwtPrivateKeyFile().map(SalesforceAuthenticator::loadPrivateKey);
        }
        else {
            this.jwtPrivateKey = Optional.empty();
        }
        if (authType == AuthType.ACCESS_TOKEN) {
            this.token = config.getAccessToken().orElseThrow();
        }
    }

    public synchronized String token()
    {
        if (token == null) {
            token = requestToken();
        }
        return token;
    }

    /// Replaces a token that Salesforce rejected.
    ///
    /// @return false when the token cannot be replaced
    public synchronized boolean renew(String rejectedToken)
    {
        if (authType == AuthType.ACCESS_TOKEN) {
            return false;
        }
        // another thread may have replaced the token already
        if (rejectedToken.equals(token)) {
            token = null;
            token = requestToken();
        }
        return true;
    }

    private String requestToken()
    {
        String body = switch (authType) {
            case OAUTH2 -> "grant_type=client_credentials&client_id=" + encode(clientId.orElseThrow()) + "&client_secret=" + encode(clientSecret.orElseThrow());
            case JWT -> "grant_type=" + encode("urn:ietf:params:oauth:grant-type:jwt-bearer") + "&assertion=" + createAssertion();
            case ACCESS_TOKEN -> throw new IllegalStateException("A fixed access token is not requested");
        };
        Request request = preparePost()
                .setUri(tokenUrl)
                .setHeader(CONTENT_TYPE, FORM_DATA.toString())
                .setBodyGenerator(createStaticBodyGenerator(body, UTF_8))
                // a redirect could take the credentials to another host
                .setFollowRedirects(false)
                .build();

        StringResponse response;
        try {
            response = httpClient.execute(request, createStringResponseHandler());
        }
        catch (RuntimeException e) {
            // the message of the exception is not included, as it is not known to be free of the request content
            throw new TrinoException(SALESFORCE_CONNECTION_ERROR, "Token request to %s failed: %s".formatted(tokenUrl.getHost(), getRootCause(e).getClass().getSimpleName()));
        }

        // Only the error fields of the response are reported, since the rest of it can contain the token
        Map<String, Object> fields;
        try {
            fields = MAP_CODEC.fromJson(response.getBody());
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(SALESFORCE_AUTHENTICATION_ERROR, "Token request to %s failed with HTTP status %s".formatted(tokenUrl.getHost(), response.getStatusCode()));
        }
        if (response.getStatusCode() != 200) {
            throw new TrinoException(SALESFORCE_AUTHENTICATION_ERROR, "Token request to %s failed with HTTP status %s: %s %s".formatted(
                    tokenUrl.getHost(),
                    response.getStatusCode(),
                    fields.getOrDefault("error", ""),
                    fields.getOrDefault("error_description", "")));
        }
        if (!(fields.get("access_token") instanceof String accessToken) || accessToken.isEmpty()) {
            throw new TrinoException(SALESFORCE_AUTHENTICATION_ERROR, "Token response from %s has no access_token".formatted(tokenUrl.getHost()));
        }
        return accessToken;
    }

    private String createAssertion()
    {
        String claims = MAP_CODEC.toJson(ImmutableMap.of(
                "iss", clientId.orElseThrow(),
                "sub", jwtUsername.orElseThrow(),
                "aud", jwtAudience,
                "exp", Instant.now().getEpochSecond() + JWT_LIFETIME_SECONDS));
        String content = base64Url("{\"alg\":\"RS256\"}".getBytes(UTF_8)) + "." + base64Url(claims.getBytes(UTF_8));
        try {
            Signature signature = Signature.getInstance("SHA256withRSA");
            signature.initSign(jwtPrivateKey.orElseThrow());
            signature.update(content.getBytes(UTF_8));
            return content + "." + base64Url(signature.sign());
        }
        catch (GeneralSecurityException e) {
            throw new TrinoException(SALESFORCE_AUTHENTICATION_ERROR, "Signing the JWT failed", e);
        }
    }

    private static PrivateKey loadPrivateKey(File file)
    {
        try {
            String pem = Files.readString(file.toPath());
            if (!pem.contains("-----BEGIN PRIVATE KEY-----")) {
                throw new TrinoException(CONFIGURATION_INVALID, "%s is not a PKCS #8 private key in PEM format".formatted(file));
            }
            byte[] encoded = Base64.getMimeDecoder().decode(pem.replaceAll("-----[A-Z ]+-----", ""));
            return KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(encoded));
        }
        catch (IOException | GeneralSecurityException | IllegalArgumentException e) {
            // the cause is not attached, as it could quote key material
            throw new TrinoException(CONFIGURATION_INVALID, "Reading the private key %s failed: %s".formatted(file, e.getClass().getSimpleName()));
        }
    }

    private static String base64Url(byte[] bytes)
    {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private static String encode(String value)
    {
        return URLEncoder.encode(value, UTF_8);
    }
}
