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
package io.trino.filesystem.s3;

import com.google.common.annotations.VisibleForTesting;
import io.trino.filesystem.TrinoFileSystemException;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.WebIdentityTokenFileCredentialsProvider;
import software.amazon.awssdk.identity.spi.AwsSessionCredentialsIdentity;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Reuses credentials only while they cover the requested presigned URI lifetime.
 * Refreshes are serialized so concurrent signing requests can share one STS call,
 * while requests that the cached credentials already cover do not wait for it.
 */
final class S3PresigningCredentials
{
    private final AwsCredentialsProvider provider;
    private final Clock clock;
    private volatile Optional<AwsCredentials> cached = Optional.empty();

    public S3PresigningCredentials(AwsCredentialsProvider provider)
    {
        this(provider, Clock.systemUTC());
    }

    @VisibleForTesting
    S3PresigningCredentials(AwsCredentialsProvider provider, Clock clock)
    {
        this.provider = requireNonNull(provider, "provider is null");
        this.clock = requireNonNull(clock, "clock is null");
    }

    public AwsCredentials resolve(Duration requiredTtl)
            throws IOException
    {
        AwsCredentials credentials = provider.resolveCredentials();
        if (!(credentials instanceof AwsSessionCredentialsIdentity) && credentials.expirationTime().isEmpty()) {
            // Static keys do not expire. They can be rotated or revoked at any time, so they are never cached.
            return credentials;
        }
        // Temporary credentials without an expiration cannot provide a lifetime guarantee.
        requireKnownExpiration(credentials);
        if (isValidAtLeastUntil(credentials, clock.instant().plus(requiredTtl))) {
            return credentials;
        }
        Optional<AwsCredentials> reusable = reusableCredentials(requiredTtl);
        if (reusable.isPresent()) {
            return reusable.orElseThrow();
        }
        return refreshAndCache(requiredTtl);
    }

    private Optional<AwsCredentials> reusableCredentials(Duration requiredTtl)
    {
        return cached.filter(credentials -> isValidAtLeastUntil(credentials, clock.instant().plus(requiredTtl)));
    }

    private synchronized AwsCredentials refreshAndCache(Duration requiredTtl)
            throws IOException
    {
        // Another thread may have refreshed the credentials while this one was waiting for the lock
        Optional<AwsCredentials> reusable = reusableCredentials(requiredTtl);
        if (reusable.isPresent()) {
            return reusable.orElseThrow();
        }

        AwsCredentials credentials = refresh();
        validate(credentials, clock.instant().plus(requiredTtl));
        cached = Optional.of(credentials);
        return credentials;
    }

    private AwsCredentials refresh()
    {
        // SDK providers have no explicit refresh operation. A new provider with the same settings
        // bypasses its cache without changing identity, role, token file, or STS client.
        switch (provider) {
            case StsAssumeRoleCredentialsProvider role -> {
                try (var refreshed = role.toBuilder().asyncCredentialUpdateEnabled(false).build()) {
                    return refreshed.resolveCredentials();
                }
            }
            case WebIdentityTokenFileCredentialsProvider webIdentity -> {
                try (var refreshed = webIdentity.toBuilder().asyncCredentialUpdateEnabled(false).build()) {
                    return refreshed.resolveCredentials();
                }
            }
            default -> {
                // Other providers may refresh on resolution.
                return provider.resolveCredentials();
            }
        }
    }

    static void validate(AwsCredentials credentials, Instant uriExpiration)
            throws IOException
    {
        requireKnownExpiration(credentials);
        if (!isValidAtLeastUntil(credentials, uriExpiration)) {
            throw new TrinoFileSystemException("S3 signing credentials do not cover the requested URI lifetime. " +
                    "Use a shorter URI TTL or configure a longer role session duration");
        }
    }

    private static boolean isValidAtLeastUntil(AwsCredentials credentials, Instant uriExpiration)
    {
        if (credentials.expirationTime().isPresent()) {
            return !credentials.expirationTime().orElseThrow().isBefore(uriExpiration);
        }
        // Session credentials without a known expiration may expire before the URI; other types (e.g. static keys) do not expire
        return !(credentials instanceof AwsSessionCredentialsIdentity);
    }

    private static void requireKnownExpiration(AwsCredentials credentials)
            throws IOException
    {
        if (credentials instanceof AwsSessionCredentialsIdentity && credentials.expirationTime().isEmpty()) {
            throw new TrinoFileSystemException("Cannot guarantee S3 presigned URI lifetime: temporary signing credentials have no expiration time");
        }
    }
}
