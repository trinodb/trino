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
package io.trino.server.protocol;

import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ListMultimap;
import com.google.inject.Inject;
import io.trino.client.ProtocolHeaders;

import java.net.URLEncoder;
import java.util.Map.Entry;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

/// The response headers that tell a client how a query changed its session.
public class ResultsHeaders
{
    private final PreparedStatementEncoder preparedStatementEncoder;

    @Inject
    public ResultsHeaders(PreparedStatementEncoder preparedStatementEncoder)
    {
        this.preparedStatementEncoder = requireNonNull(preparedStatementEncoder, "preparedStatementEncoder is null");
    }

    ListMultimap<String, String> get(QueryResultsResponse response)
    {
        ImmutableListMultimap.Builder<String, String> headers = ImmutableListMultimap.builder();

        ProtocolHeaders protocolHeaders = response.protocolHeaders();
        response.setCatalog().ifPresent(catalog -> headers.put(protocolHeaders.responseSetCatalog(), catalog));
        response.setSchema().ifPresent(schema -> headers.put(protocolHeaders.responseSetSchema(), schema));
        response.setPath().ifPresent(path -> headers.put(protocolHeaders.responseSetPath(), path));
        response.setAuthorizationUser().ifPresent(authorizationUser -> headers.put(protocolHeaders.responseSetAuthorizationUser(), authorizationUser));
        if (response.resetAuthorizationUser()) {
            headers.put(protocolHeaders.responseResetAuthorizationUser(), "true");
        }

        // add set original roles
        response.setOriginalRoles()
                .forEach(role -> headers.put(protocolHeaders.responseOriginalRole(), role.toString()));

        // add set session properties
        response.setSessionProperties()
                .forEach((key, value) -> headers.put(protocolHeaders.responseSetSession(), key + '=' + urlEncode(value)));

        // add clear session properties
        response.resetSessionProperties()
                .forEach(name -> headers.put(protocolHeaders.responseClearSession(), name));

        // add set roles
        response.setRoles()
                .forEach((key, value) -> headers.put(protocolHeaders.responseSetRole(), key + '=' + urlEncode(value.toString())));

        // add added prepare statements
        for (Entry<String, String> entry : response.addedPreparedStatements().entrySet()) {
            String encodedKey = urlEncode(entry.getKey());
            String encodedValue = urlEncode(preparedStatementEncoder.encodePreparedStatementForHeader(entry.getValue()));
            headers.put(protocolHeaders.responseAddedPrepare(), encodedKey + '=' + encodedValue);
        }

        // add deallocated prepare statements
        for (String name : response.deallocatedPreparedStatements()) {
            headers.put(protocolHeaders.responseDeallocatedPrepare(), urlEncode(name));
        }

        // add new transaction ID
        response.startedTransactionId()
                .ifPresent(transactionId -> headers.put(protocolHeaders.responseStartedTransactionId(), transactionId.toString()));

        // add clear transaction ID directive
        if (response.clearTransactionId()) {
            headers.put(protocolHeaders.responseClearTransactionId(), "true");
        }

        return headers.build();
    }

    private static String urlEncode(String value)
    {
        return URLEncoder.encode(value, UTF_8);
    }
}
