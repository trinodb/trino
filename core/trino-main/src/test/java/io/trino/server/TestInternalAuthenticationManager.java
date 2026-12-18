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
package io.trino.server;

import io.airlift.http.client.HeaderName;
import io.airlift.http.client.Request;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.MalformedJwtException;
import io.jsonwebtoken.security.SignatureException;
import io.trino.server.security.InternalPrincipal;
import io.trino.server.security.jwt.InvalidClaimException;
import io.trino.spi.security.Identity;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.AbstractMultivaluedMap;
import jakarta.ws.rs.core.Cookie;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedMap;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import jakarta.ws.rs.core.UriInfo;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.net.URI;
import java.security.Principal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Predicate;

import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.trino.server.ServletSecurityUtils.authenticatedIdentity;
import static io.trino.server.security.jwt.JwtUtil.newJwtBuilder;
import static jakarta.ws.rs.core.Response.Status.SERVICE_UNAVAILABLE;
import static jakarta.ws.rs.core.Response.Status.UNAUTHORIZED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestInternalAuthenticationManager
{
    private static final String SHARED_SECRET = "shared-secret";
    private static final String SENDER_NODE_ID = "sender-node-id";
    private static final String RECEIVER_NODE_ID = "receiver-node-id";
    private static final String INTERNAL_BEARER_HEADER = "X-Trino-Internal-Bearer";

    @Test
    void testValidTokenIsAccepted()
    {
        InternalAuthenticationManager sender = createManager(SHARED_SECRET, SENDER_NODE_ID);
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID);

        Identity identity = receiver.authenticate(generateToken(sender));

        assertThat(identity.getUser()).isEqualTo("<internal>");
        assertThat(identity.getPrincipal()).contains(new InternalPrincipal(SENDER_NODE_ID));
    }

    @Test
    void testRepeatedVerificationOfSameTokenReusesIdentity()
    {
        InternalAuthenticationManager sender = createManager(SHARED_SECRET, SENDER_NODE_ID);
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID);
        String token = generateToken(sender);

        // the second call is served from the cache and must return the very same identity
        assertThat(receiver.authenticate(token)).isSameAs(receiver.authenticate(token));
    }

    @Test
    void testTokenFromDifferentSharedSecretIsRejected()
    {
        String token = generateToken(createManager("other-shared-secret", SENDER_NODE_ID));
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID);

        assertThatThrownBy(() -> receiver.authenticate(token))
                .isInstanceOf(SignatureException.class);
    }

    @Test
    void testMalformedTokenIsRejected()
    {
        InternalAuthenticationManager sender = createManager(SHARED_SECRET, SENDER_NODE_ID);
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID);

        assertThatThrownBy(() -> receiver.authenticate("not-a-token"))
                .isInstanceOf(MalformedJwtException.class);
        assertThat(receiver.authenticate(generateToken(sender)).getPrincipal())
                .contains(new InternalPrincipal(SENDER_NODE_ID));
    }

    @Test
    void testNullTokenIsRejected()
    {
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID);

        assertThatThrownBy(() -> receiver.authenticate(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testTokenWithoutExpirationIsRejected()
    {
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID);
        String token = newJwtBuilder()
                .signWith(InternalAuthenticationManager.expandKey(SHARED_SECRET))
                .subject(SENDER_NODE_ID)
                .compact();

        assertThatThrownBy(() -> receiver.authenticate(token))
                .isInstanceOf(InvalidClaimException.class);
    }

    @Test
    void testAlreadyExpiredTokenIsRejected()
    {
        TestingClock clock = new TestingClock();
        InternalAuthenticationManager sender = createManager(SHARED_SECRET, SENDER_NODE_ID, clock);
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID, clock);
        String token = generateToken(sender);

        clock.advance(Duration.ofMinutes(6).plusMillis(1));

        assertThatThrownBy(() -> receiver.authenticate(token))
                .isInstanceOf(ExpiredJwtException.class);
    }

    @Test
    void testCachedTokenIsRejectedOnceItExpires()
    {
        TestingClock clock = new TestingClock();
        InternalAuthenticationManager sender = createManager(SHARED_SECRET, SENDER_NODE_ID, clock);
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID, clock);
        String token = generateToken(sender);

        // populate the cache while the token is valid
        Identity identity = receiver.authenticate(token);
        assertThat(identity.getPrincipal()).contains(new InternalPrincipal(SENDER_NODE_ID));

        // still valid and served from cache 1ms before expiration
        clock.advance(Duration.ofMinutes(6).minusMillis(1));
        assertThat(receiver.authenticate(token)).isSameAs(identity);

        // rejected right after expiration even while retained in the cache
        clock.advance(Duration.ofMillis(2));
        assertThatThrownBy(() -> receiver.authenticate(token))
                .isInstanceOf(ExpiredJwtException.class);
    }

    @Test
    void testHandleInternalRequestSetsIdentity()
    {
        InternalAuthenticationManager sender = createManager(SHARED_SECRET, SENDER_NODE_ID);
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID);
        String token = generateToken(sender);

        TestingContainerRequestContext firstRequest = new TestingContainerRequestContext(token);
        receiver.handleInternalRequest(firstRequest);

        assertThat(firstRequest.getAbortResponse()).isNull();
        Identity firstIdentity = authenticatedIdentity(firstRequest).orElseThrow();
        assertThat(firstIdentity.getUser()).isEqualTo("<internal>");
        assertThat(firstIdentity.getPrincipal()).contains(new InternalPrincipal(SENDER_NODE_ID));

        TestingContainerRequestContext secondRequest = new TestingContainerRequestContext(token);
        receiver.handleInternalRequest(secondRequest);

        assertThat(secondRequest.getAbortResponse()).isNull();
        assertThat(authenticatedIdentity(secondRequest)).containsSame(firstIdentity);
    }

    @Test
    void testHandleInternalRequestRejectsInvalidToken()
    {
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID);
        TestingContainerRequestContext request = new TestingContainerRequestContext("not-a-token");

        receiver.handleInternalRequest(request);

        assertThat(request.getAbortResponse()).isNotNull();
        assertThat(request.getAbortResponse().getStatus()).isEqualTo(UNAUTHORIZED.getStatusCode());
        assertThat(authenticatedIdentity(request)).isEmpty();
    }

    @Test
    void testHandleInternalRequestRejectsBeforeStartupComplete()
    {
        InternalAuthenticationManager sender = createManager(SHARED_SECRET, SENDER_NODE_ID);
        StartupStatus startupStatus = new StartupStatus();
        InternalAuthenticationManager receiver = new InternalAuthenticationManager(SHARED_SECRET, RECEIVER_NODE_ID, startupStatus, new TestingClock());
        TestingContainerRequestContext request = new TestingContainerRequestContext(generateToken(sender));

        receiver.handleInternalRequest(request);

        assertThat(request.getAbortResponse()).isNotNull();
        assertThat(request.getAbortResponse().getStatus()).isEqualTo(SERVICE_UNAVAILABLE.getStatusCode());
        assertThat(authenticatedIdentity(request)).isEmpty();
    }

    private static InternalAuthenticationManager createManager(String sharedSecret, String nodeId)
    {
        return createManager(sharedSecret, nodeId, new TestingClock());
    }

    private static InternalAuthenticationManager createManager(String sharedSecret, String nodeId, Clock clock)
    {
        StartupStatus startupStatus = new StartupStatus();
        startupStatus.startupComplete();
        return new InternalAuthenticationManager(sharedSecret, nodeId, startupStatus, clock);
    }

    private static String generateToken(InternalAuthenticationManager manager)
    {
        Request request = manager.filterRequest(prepareGet()
                .setUri(URI.create("http://example.com"))
                .build());
        return request.getHeader(HeaderName.of(INTERNAL_BEARER_HEADER));
    }

    private static final class TestingClock
            extends Clock
    {
        private Instant currentTime = Instant.parse("2026-01-01T00:00:00Z");

        @Override
        public ZoneId getZone()
        {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone)
        {
            return this;
        }

        @Override
        public Instant instant()
        {
            return currentTime;
        }

        public void advance(Duration duration)
        {
            currentTime = currentTime.plus(duration);
        }
    }

    private static final class TestingContainerRequestContext
            implements ContainerRequestContext
    {
        private final MultivaluedMap<String, String> headers = new AbstractMultivaluedMap<>(new TreeMap<>(String.CASE_INSENSITIVE_ORDER)) {};
        private final Map<String, Object> properties = new HashMap<>();
        private SecurityContext securityContext = new TestingSecurityContext();
        private Response abortResponse;

        public TestingContainerRequestContext(String token)
        {
            headers.putSingle(INTERNAL_BEARER_HEADER, token);
        }

        public Response getAbortResponse()
        {
            return abortResponse;
        }

        @Override
        public Object getProperty(String name)
        {
            return properties.get(name);
        }

        @Override
        public Collection<String> getPropertyNames()
        {
            return properties.keySet();
        }

        @Override
        public void setProperty(String name, Object object)
        {
            properties.put(name, object);
        }

        @Override
        public void removeProperty(String name)
        {
            properties.remove(name);
        }

        @Override
        public UriInfo getUriInfo()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setRequestUri(URI requestUri)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setRequestUri(URI baseUri, URI requestUri)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public jakarta.ws.rs.core.Request getRequest()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String getMethod()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setMethod(String method)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public MultivaluedMap<String, String> getHeaders()
        {
            return headers;
        }

        @Override
        public String getHeaderString(String name)
        {
            return headers.getFirst(name);
        }

        @Override
        public boolean containsHeaderString(String name, String valueSeparatorRegex, Predicate<String> valuePredicate)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Date getDate()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Locale getLanguage()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getLength()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public MediaType getMediaType()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<MediaType> getAcceptableMediaTypes()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<Locale> getAcceptableLanguages()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, Cookie> getCookies()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean hasEntity()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public InputStream getEntityStream()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setEntityStream(InputStream input)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public SecurityContext getSecurityContext()
        {
            return securityContext;
        }

        @Override
        public void setSecurityContext(SecurityContext context)
        {
            this.securityContext = context;
        }

        @Override
        public void abortWith(Response response)
        {
            this.abortResponse = response;
        }
    }

    private static final class TestingSecurityContext
            implements SecurityContext
    {
        @Override
        public Principal getUserPrincipal()
        {
            return null;
        }

        @Override
        public boolean isUserInRole(String role)
        {
            return false;
        }

        @Override
        public boolean isSecure()
        {
            return false;
        }

        @Override
        public String getAuthenticationScheme()
        {
            return null;
        }
    }
}
