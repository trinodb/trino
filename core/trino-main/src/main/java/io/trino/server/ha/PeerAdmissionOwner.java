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

import io.airlift.http.client.FullJsonResponseHandler.JsonResponse;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpClient.HttpResponseFuture;
import io.airlift.http.client.Request;
import io.airlift.json.JsonCodec;

import java.net.URI;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static com.google.common.net.HttpHeaders.CONTENT_TYPE;
import static com.google.common.net.MediaType.JSON_UTF_8;
import static io.airlift.http.client.FullJsonResponseHandler.createFullJsonResponseHandler;
import static io.airlift.http.client.HttpStatus.NOT_FOUND;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.JsonBodyGenerator.jsonBodyGenerator;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.trino.server.ha.AdmissionResource.ADMISSION_PATH;
import static io.trino.server.ha.ClusterAdmissionManager.MAX_DECISION_WAIT_MILLIS;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Another coordinator that owns the admission.
 */
class PeerAdmissionOwner
        implements AdmissionOwner
{
    private static final JsonCodec<AdmissionReport> REPORT_CODEC = jsonCodec(AdmissionReport.class);
    private static final JsonCodec<AdmissionDecisions> DECISIONS_CODEC = jsonCodec(AdmissionDecisions.class);

    // An owner that does not answer in this time is asked again
    private static final long REQUEST_TIMEOUT_MILLIS = 2_000;

    private final URI uri;
    private final HttpClient httpClient;

    PeerAdmissionOwner(URI uri, HttpClient httpClient)
    {
        this.uri = requireNonNull(uri, "uri is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
    }

    @Override
    public AdmissionDecisions report(AdmissionReport report)
    {
        JsonResponse<AdmissionDecisions> response = execute(preparePost()
                .setUri(uriBuilderFrom(uri).replacePath(ADMISSION_PATH).build())
                .setHeader(CONTENT_TYPE, JSON_UTF_8.toString())
                .setBodyGenerator(jsonBodyGenerator(REPORT_CODEC, report))
                .build(), REQUEST_TIMEOUT_MILLIS);
        return getDecisions(response);
    }

    @Override
    public Optional<AdmissionDecisions> awaitDecisions(String coordinatorId, long version)
    {
        JsonResponse<AdmissionDecisions> response = execute(prepareGet()
                .setUri(uriBuilderFrom(uri).replacePath(ADMISSION_PATH).appendPath(coordinatorId).addParameter("version", Long.toString(version)).build())
                .build(), MAX_DECISION_WAIT_MILLIS + REQUEST_TIMEOUT_MILLIS);
        if (response.getStatusCode() == NOT_FOUND.code()) {
            return Optional.empty();
        }
        return Optional.of(getDecisions(response));
    }

    private JsonResponse<AdmissionDecisions> execute(Request request, long timeoutMillis)
    {
        HttpResponseFuture<JsonResponse<AdmissionDecisions>> future = httpClient.executeAsync(request, createFullJsonResponseHandler(DECISIONS_CODEC));
        try {
            return future.get(timeoutMillis, MILLISECONDS);
        }
        catch (ExecutionException | TimeoutException e) {
            future.cancel(true);
            throw new RuntimeException("Request to the admission owner failed: " + request.getUri(), e);
        }
        catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting for the admission owner", e);
        }
    }

    private AdmissionDecisions getDecisions(JsonResponse<AdmissionDecisions> response)
    {
        if (response.getStatusCode() != OK.code() || !response.hasValue()) {
            throw new IllegalStateException("Admission owner %s answered with HTTP status %s".formatted(uri, response.getStatusCode()), response.getException());
        }
        return response.getValue();
    }
}
