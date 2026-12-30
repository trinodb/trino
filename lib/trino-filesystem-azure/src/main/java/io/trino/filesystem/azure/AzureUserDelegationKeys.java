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
package io.trino.filesystem.azure;

import com.azure.storage.blob.models.UserDelegationKey;
import com.google.common.annotations.VisibleForTesting;

import java.time.Clock;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.BiFunction;

import static java.util.Objects.requireNonNull;

/**
 * Caches Azure OAuth user delegation keys per storage account endpoint so concurrent
 * pre-signed URI requests share a single key fetch and refresh proactively before expiry.
 */
final class AzureUserDelegationKeys
{
    private static final Duration MAX_DELEGATION_KEY_VALIDITY = Duration.ofDays(7);
    private static final Duration DELEGATION_KEY_REFRESH_MARGIN = Duration.ofMinutes(5);
    private static final Duration DELEGATION_KEY_EXTRA_VALIDITY = Duration.ofHours(1);

    private final ConcurrentMap<String, UserDelegationKey> keys = new ConcurrentHashMap<>();
    private final Clock clock;

    AzureUserDelegationKeys()
    {
        this(Clock.systemUTC());
    }

    @VisibleForTesting
    AzureUserDelegationKeys(Clock clock)
    {
        this.clock = requireNonNull(clock, "clock is null");
    }

    OffsetDateTime now()
    {
        return OffsetDateTime.now(clock);
    }

    UserDelegationKey userDelegationKey(
            String blobEndpoint,
            OffsetDateTime startTime,
            OffsetDateTime sasExpiryTime,
            BiFunction<OffsetDateTime, OffsetDateTime, UserDelegationKey> loader)
    {
        requireNonNull(blobEndpoint, "blobEndpoint is null");
        requireNonNull(startTime, "startTime is null");
        requireNonNull(sasExpiryTime, "sasExpiryTime is null");
        requireNonNull(loader, "loader is null");

        OffsetDateTime maxPossibleKeyExpiry = startTime.plus(MAX_DELEGATION_KEY_VALIDITY);
        OffsetDateTime minValidKeyExpiry = sasExpiryTime.plus(DELEGATION_KEY_REFRESH_MARGIN);
        OffsetDateTime requiredKeyExpiry;
        if (minValidKeyExpiry.isBefore(maxPossibleKeyExpiry)) {
            requiredKeyExpiry = minValidKeyExpiry;
        }
        else {
            requiredKeyExpiry = sasExpiryTime;
        }

        UserDelegationKey cached = keys.get(blobEndpoint);
        if (isDelegationKeyValid(cached, requiredKeyExpiry)) {
            return cached;
        }

        return keys.compute(blobEndpoint, (_, existing) -> {
            if (isDelegationKeyValid(existing, requiredKeyExpiry)) {
                return existing;
            }
            OffsetDateTime keyExpiry = sasExpiryTime.plus(DELEGATION_KEY_EXTRA_VALIDITY);
            if (keyExpiry.isAfter(maxPossibleKeyExpiry)) {
                if (sasExpiryTime.isAfter(maxPossibleKeyExpiry)) {
                    keyExpiry = sasExpiryTime;
                }
                else {
                    keyExpiry = maxPossibleKeyExpiry;
                }
            }
            return loader.apply(startTime, keyExpiry);
        });
    }

    private static boolean isDelegationKeyValid(UserDelegationKey key, OffsetDateTime requiredExpiry)
    {
        return key != null
                && key.getSignedExpiry() != null
                && !key.getSignedExpiry().isBefore(requiredExpiry);
    }
}
