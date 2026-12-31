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
package io.trino.plugin.exchange.filesystem.s3;

import io.trino.plugin.exchange.filesystem.BufferSubscriber;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.async.SdkPublisher;
import software.amazon.awssdk.core.internal.async.ByteArrayAsyncResponseTransformer;

import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 *  An implementation of {@link AsyncResponseTransformer} that writes data to the specified range of the given buffer.
 *  This class mimics the implementation of {@link ByteArrayAsyncResponseTransformer} but avoids memory copying.
 *
 * @param <ResponseT> Response POJO type.
 */
public final class BufferWriteAsyncResponseTransformer<ResponseT>
        implements AsyncResponseTransformer<ResponseT, ResponseT>
{
    private final byte[] buffer;
    private final int offset;
    private final int length;

    private volatile CompletableFuture<Void> cf;
    private volatile ResponseT response;

    public BufferWriteAsyncResponseTransformer(byte[] buffer, int offset, int length)
    {
        this.buffer = requireNonNull(buffer, "buffer is null");
        checkArgument(offset >= 0 && length > 0 && offset <= buffer.length - length, "Invalid buffer range");
        this.offset = offset;
        this.length = length;
    }

    @Override
    public CompletableFuture<ResponseT> prepare()
    {
        cf = new CompletableFuture<>();
        return cf.thenApply(_ -> response);
    }

    @Override
    public void onResponse(ResponseT response)
    {
        this.response = response;
    }

    @Override
    public void onStream(SdkPublisher<ByteBuffer> publisher)
    {
        publisher.subscribe(new BufferSubscriber(buffer, offset, length, cf));
    }

    @Override
    public void exceptionOccurred(Throwable throwable)
    {
        cf.completeExceptionally(throwable);
    }

    static <ResponseT> AsyncResponseTransformer<ResponseT, ResponseT> toBufferWrite(byte[] buffer, int offset, int length)
    {
        return new BufferWriteAsyncResponseTransformer<>(buffer, offset, length);
    }
}
