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
import io.trino.server.security.jwt.InvalidClaimException;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.trino.server.security.jwt.JwtUtil.newJwtBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestInternalAuthenticationManager
{
    private static final String SHARED_SECRET = "shared-secret";
    private static final String SENDER_NODE_ID = "sender-node-id";
    private static final String RECEIVER_NODE_ID = "receiver-node-id";

    @Test
    void testValidTokenIsAccepted()
    {
        InternalAuthenticationManager sender = createManager(SHARED_SECRET, SENDER_NODE_ID);
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID);

        assertThat(receiver.parseJwt(generateToken(sender))).isEqualTo(SENDER_NODE_ID);
    }

    @Test
    void testRepeatedVerificationOfSameTokenIsConsistent()
    {
        InternalAuthenticationManager sender = createManager(SHARED_SECRET, SENDER_NODE_ID);
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID);
        String token = generateToken(sender);

        // the second call is served from the cache and must be indistinguishable from the first
        assertThat(receiver.parseJwt(token)).isEqualTo(SENDER_NODE_ID);
        assertThat(receiver.parseJwt(token)).isEqualTo(SENDER_NODE_ID);
    }

    @Test
    void testTokenFromDifferentSharedSecretIsRejected()
    {
        String token = generateToken(createManager("other-shared-secret", SENDER_NODE_ID));
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID);

        assertThatThrownBy(() -> receiver.parseJwt(token))
                .isInstanceOf(SignatureException.class);
    }

    @Test
    void testMalformedTokenIsRejected()
    {
        InternalAuthenticationManager sender = createManager(SHARED_SECRET, SENDER_NODE_ID);
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID);

        assertThatThrownBy(() -> receiver.parseJwt("not-a-token"))
                .isInstanceOf(MalformedJwtException.class);
        assertThat(receiver.parseJwt(generateToken(sender))).isEqualTo(SENDER_NODE_ID);
    }

    @Test
    void testNullTokenIsRejected()
    {
        InternalAuthenticationManager receiver = createManager(SHARED_SECRET, RECEIVER_NODE_ID);

        assertThatThrownBy(() -> receiver.parseJwt(null))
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

        assertThatThrownBy(() -> receiver.parseJwt(token))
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

        assertThatThrownBy(() -> receiver.parseJwt(token))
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
        assertThat(receiver.parseJwt(token)).isEqualTo(SENDER_NODE_ID);

        // still valid 1ms before expiration
        clock.advance(Duration.ofMinutes(6).minusMillis(1));
        assertThat(receiver.parseJwt(token)).isEqualTo(SENDER_NODE_ID);

        // rejected right after expiration even while retained in the cache
        clock.advance(Duration.ofMillis(2));
        assertThatThrownBy(() -> receiver.parseJwt(token))
                .isInstanceOf(ExpiredJwtException.class);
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
        return request.getHeader(HeaderName.of("X-Trino-Internal-Bearer"));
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
}
