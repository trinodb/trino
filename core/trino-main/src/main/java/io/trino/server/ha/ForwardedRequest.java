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
package io.trino.server.ha;

import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonCodec;
import io.trino.spi.security.Identity;

import java.net.URI;
import java.security.Principal;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.airlift.json.JsonCodec.jsonCodec;
import static java.util.Objects.requireNonNull;

/**
 * What a coordinator tells the owner of a query about the client request it forwards. The owner
 * trusts this only together with internal authentication.
 *
 * @param externalBaseUri address the client used, which the owner puts in the links of its response
 * @param externalPathPrefix path prefix added by a reverse proxy
 * @param identity the user the first coordinator authenticated and authorized, or empty for resources that authorize with a slug. For a new query, the owner authorizes the user.
 * @param clientAddress address of the client, for a new query
 */
public record ForwardedRequest(URI externalBaseUri, Optional<String> externalPathPrefix, Optional<ForwardedIdentity> identity, Optional<String> clientAddress)
{
    public static final String FORWARDED_REQUEST_HEADER = "X-Trino-Forwarded-Request";

    private static final JsonCodec<ForwardedRequest> CODEC = jsonCodec(ForwardedRequest.class);

    public ForwardedRequest
    {
        requireNonNull(externalBaseUri, "externalBaseUri is null");
        requireNonNull(externalPathPrefix, "externalPathPrefix is null");
        requireNonNull(identity, "identity is null");
        requireNonNull(clientAddress, "clientAddress is null");
    }

    String toHeaderValue()
    {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(CODEC.toJsonBytes(this));
    }

    static ForwardedRequest fromHeaderValue(String value)
    {
        return CODEC.fromJson(Base64.getUrlDecoder().decode(value));
    }

    public record ForwardedIdentity(String user, Optional<ForwardedPrincipal> principal, Set<String> groups, Set<String> enabledRoles, Map<String, String> extraCredentials)
    {
        public ForwardedIdentity
        {
            requireNonNull(user, "user is null");
            requireNonNull(principal, "principal is null");
            groups = Set.copyOf(groups);
            enabledRoles = Set.copyOf(enabledRoles);
            extraCredentials = ImmutableMap.copyOf(extraCredentials);
        }

        static ForwardedIdentity from(Identity identity)
        {
            return new ForwardedIdentity(
                    identity.getUser(),
                    identity.getPrincipal().map(ForwardedPrincipal::from),
                    identity.getGroups(),
                    identity.getEnabledRoles(),
                    identity.getExtraCredentials());
        }

        Identity toIdentity()
        {
            return Identity.forUser(user)
                    .withPrincipal(principal.map(Principal.class::cast))
                    .withGroups(groups)
                    .withEnabledRoles(enabledRoles)
                    .withExtraCredentials(extraCredentials)
                    .build();
        }
    }

    /**
     * Keeps both texts of the original principal, because they differ for certificates. Access control rules
     * match the name, and query events contain the description.
     */
    public record ForwardedPrincipal(String name, String description)
            implements Principal
    {
        public ForwardedPrincipal
        {
            requireNonNull(name, "name is null");
            requireNonNull(description, "description is null");
        }

        static ForwardedPrincipal from(Principal principal)
        {
            return new ForwardedPrincipal(principal.getName(), principal.toString());
        }

        @Override
        public String getName()
        {
            return name;
        }

        @Override
        public String toString()
        {
            return description;
        }
    }
}
