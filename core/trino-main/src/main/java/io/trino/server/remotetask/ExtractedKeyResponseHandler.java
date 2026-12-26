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

import io.airlift.http.client.Request;
import io.airlift.http.client.Response;
import io.airlift.http.client.ResponseHandler;
import io.airlift.http.client.UnexpectedResponseException;
import io.trino.execution.JoinKeySalting.ExtractedKey;
import io.trino.execution.JoinKeySalting.ExtractionStatus;

import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.ResponseHandlerUtils.getResponseBytes;
import static io.airlift.http.client.ResponseHandlerUtils.propagate;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.server.InternalHeaders.TRINO_JOIN_KEY_STATUS_HEADER;

final class ExtractedKeyResponseHandler
        implements ResponseHandler<ExtractedKey, RuntimeException>
{
    @Override
    public ExtractedKey handleException(Request request, Exception exception)
    {
        throw propagate(request, exception);
    }

    @Override
    public ExtractedKey handle(Request request, Response response)
    {
        if (response.getStatusCode() != OK.code()) {
            throw new UnexpectedResponseException(request, response);
        }
        ExtractionStatus status = response.getHeader(TRINO_JOIN_KEY_STATUS_HEADER)
                .map(ExtractionStatus::valueOf)
                .orElseThrow(() -> new UnexpectedResponseException("Response has no join key status", request, response));
        return new ExtractedKey(status, wrappedBuffer(getResponseBytes(request, response)));
    }
}
