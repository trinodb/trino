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
package io.trino.server.security.jwt;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.cache.CacheBuilder;
import com.google.inject.Inject;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtParser;
import io.jsonwebtoken.JwtParserBuilder;
import io.jsonwebtoken.Locator;
import io.trino.cache.NonEvictableCache;
import io.trino.server.security.AbstractBearerAuthenticator;
import io.trino.server.security.AuthenticationException;
import io.trino.server.security.UserMapping;
import io.trino.server.security.UserMappingException;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.Identity;
import jakarta.ws.rs.container.ContainerRequestContext;

import java.security.Key;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.Date;
import java.util.Optional;

import static io.jsonwebtoken.Claims.AUDIENCE;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.server.security.UserMapping.createUserMapping;
import static io.trino.server.security.jwt.JwtUtil.newJwtParserBuilder;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public class JwtAuthenticator
        extends AbstractBearerAuthenticator
{
    private static final long MAX_VERIFIED_TOKENS = 10_000;
    // Bound cached token length to limit heap usage (JJWT ignores junk characters around the
    // signature, so distinct padded spellings of one valid token would otherwise each be cached).
    @VisibleForTesting
    static final int MAX_CACHED_TOKEN_LENGTH = 8 * 1024;
    // Retain verified tokens briefly to avoid repeating signature verification for active clients
    // so a removed signing key stops working within a minute of the key refresh seeing it gone.
    // Expiration and not-before claims are checked on every cache hit, so a cached token is never
    // accepted outside its validity window.
    private static final Duration VERIFIED_TOKEN_RETENTION = Duration.ofMinutes(1);

    private final JwtParser jwtParser;
    private final String principalField;
    private final UserMapping userMapping;
    private final Optional<String> requiredAudience;
    private final Clock clock;
    private final NonEvictableCache<String, VerifiedToken> verifiedTokens;

    @Inject
    public JwtAuthenticator(JwtAuthenticatorConfig config, @ForJwt Locator<Key> signingKeyLocator)
    {
        this(config, signingKeyLocator, Clock.systemUTC(), Ticker.systemTicker());
    }

    @VisibleForTesting
    JwtAuthenticator(JwtAuthenticatorConfig config, Locator<Key> signingKeyLocator, Clock clock, Ticker ticker)
    {
        principalField = config.getPrincipalField();
        requiredAudience = Optional.ofNullable(config.getRequiredAudience());
        this.clock = requireNonNull(clock, "clock is null");

        JwtParserBuilder jwtParser = newJwtParserBuilder()
                .keyLocator(signingKeyLocator)
                .clock(() -> Date.from(clock.instant()));

        if (config.getRequiredIssuer() != null) {
            jwtParser.requireIssuer(config.getRequiredIssuer());
        }
        this.jwtParser = jwtParser.build();
        userMapping = createUserMapping(config.getUserMappingPattern(), config.getUserMappingFile());
        verifiedTokens = buildNonEvictableCache(CacheBuilder.newBuilder()
                .maximumSize(MAX_VERIFIED_TOKENS)
                .expireAfterWrite(VERIFIED_TOKEN_RETENTION)
                .ticker(ticker));
    }

    @Override
    protected Optional<Identity> createIdentity(String token)
            throws UserMappingException
    {
        boolean cacheable = token.length() <= MAX_CACHED_TOKEN_LENGTH;
        if (cacheable) {
            VerifiedToken verified = verifiedTokens.getIfPresent(token);
            if (verified != null && verified.isValidAt(clock.millis())) {
                return Optional.of(verified.identity());
            }
        }

        Claims claims = jwtParser.parseSignedClaims(token).getPayload();
        validateAudience(claims);

        Optional<String> principal = Optional.ofNullable(claims.get(principalField, String.class));
        if (principal.isEmpty()) {
            return Optional.empty();
        }

        // This identity is immutable and has no destroy hook, so a single instance can be shared by every request carrying this token
        Identity identity = Identity.forUser(userMapping.mapUser(principal.get()))
                .withPrincipal(new BasicPrincipal(principal.get()))
                .build();
        if (cacheable) {
            Date expiration = claims.getExpiration();
            Date notBefore = claims.getNotBefore();
            verifiedTokens.put(token, new VerifiedToken(
                    identity,
                    expiration != null ? expiration.getTime() : Long.MAX_VALUE,
                    notBefore != null ? notBefore.getTime() : Long.MIN_VALUE));
        }
        return Optional.of(identity);
    }

    private void validateAudience(Claims claims)
    {
        if (requiredAudience.isEmpty()) {
            return;
        }

        Object tokenAudience = claims.get(AUDIENCE);
        switch (tokenAudience) {
            case String value -> {
                if (!requiredAudience.get().equals(value)) {
                    throw new InvalidClaimException(format("Invalid Audience: %s. Allowed audiences: %s", tokenAudience, requiredAudience.get()));
                }
            }
            case Collection<?> collection -> {
                if (collection.stream().noneMatch(aud -> requiredAudience.get().equals(aud))) {
                    throw new InvalidClaimException(format("Invalid Audience: %s. Allowed audiences: %s", tokenAudience, requiredAudience.get()));
                }
            }
            case null -> throw new InvalidClaimException(format("Expected %s claim to be: %s, but was not present in the JWT claims.", AUDIENCE, requiredAudience.get()));
            default -> throw new InvalidClaimException(format("Invalid Audience: %s", tokenAudience));
        }
    }

    @Override
    protected AuthenticationException needAuthentication(ContainerRequestContext request, Optional<String> currentToken, String message)
    {
        return new AuthenticationException(message, "Bearer realm=\"Trino\", token_type=\"JWT\"");
    }

    private record VerifiedToken(Identity identity, long expirationEpochMillis, long notBeforeEpochMillis)
    {
        public VerifiedToken
        {
            requireNonNull(identity, "identity is null");
        }

        public boolean isValidAt(long nowEpochMillis)
        {
            return nowEpochMillis >= notBeforeEpochMillis && nowEpochMillis < expirationEpochMillis;
        }
    }
}
