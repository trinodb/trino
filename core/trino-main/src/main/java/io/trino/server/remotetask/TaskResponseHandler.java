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
package io.trino.server.remotetask;

import io.airlift.http.client.FullJsonResponseHandler;
import io.airlift.http.client.FullJsonResponseHandler.JsonResponse;
import io.airlift.http.client.Request;
import io.airlift.http.client.Response;
import io.airlift.http.client.ResponseHandler;
import io.airlift.json.JsonCodec;

import static com.google.common.base.Throwables.getRootCause;
import static io.airlift.http.client.FullJsonResponseHandler.createFullJsonResponseHandler;
import static io.airlift.http.client.HttpStatus.BAD_REQUEST;
import static io.airlift.http.client.HttpStatus.OK;
import static java.util.Objects.requireNonNull;

/// Reads the task status or info that a worker sends. A status and the request it answers can hold
/// values of partitioning keys, which are user data. A worker that cannot read a request answers
/// with status code 400 and quotes it. So nothing is kept of the body of that response, or of one
/// that cannot be decoded, because its exception fails the query and gets logged. Any other error
/// keeps the worker's message.
final class TaskResponseHandler<T>
        implements ResponseHandler<JsonResponse<T>, RuntimeException>
{
    static <T> TaskResponseHandler<T> createTaskResponseHandler(JsonCodec<T> codec)
    {
        return new TaskResponseHandler<>(codec);
    }

    private final JsonCodec<T> codec;
    private final FullJsonResponseHandler<T> delegate;

    private TaskResponseHandler(JsonCodec<T> codec)
    {
        this.codec = requireNonNull(codec, "codec is null");
        this.delegate = createFullJsonResponseHandler(codec);
    }

    @Override
    public JsonResponse<T> handleException(Request request, Exception exception)
    {
        return delegate.handleException(request, exception);
    }

    @Override
    public JsonResponse<T> handle(Request request, Response response)
    {
        JsonResponse<T> result = delegate.handle(request, response);
        if (result.getStatusCode() != BAD_REQUEST.code() && result.getException() == null) {
            return result;
        }
        if (result.getStatusCode() != OK.code()) {
            return new FailedResponse<>(result, "Worker answered with status code %s. Its message is left out, because it can quote query data.".formatted(result.getStatusCode()));
        }
        // The decoder's own exception quotes the value it failed on
        return new FailedResponse<>(result, "Unable to decode %s from response with status code %s: %s".formatted(
                codec.getType().getTypeName(),
                result.getStatusCode(),
                getRootCause(result.getException()).getClass().getSimpleName()));
    }

    private static final class FailedResponse<T>
            extends JsonResponse<T>
    {
        private final int responseSize;
        private final IllegalArgumentException exception;

        private FailedResponse(JsonResponse<T> response, String message)
        {
            super(response.getStatusCode(), response.getHeaders(), new byte[0]);
            this.responseSize = response.getResponseSize();
            this.exception = new IllegalArgumentException(message);
        }

        @Override
        public int getResponseSize()
        {
            return responseSize;
        }

        @Override
        public IllegalArgumentException getException()
        {
            return exception;
        }
    }
}
