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
package io.trino.plugin.exchange.filesystem;

import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;

import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;

import static java.lang.System.arraycopy;
import static java.util.Objects.requireNonNull;

/**
 * Writes response chunks into the specified buffer range and completes the future when the range is full and the stream ends.
 */
public final class BufferSubscriber
        implements Subscriber<ByteBuffer>
{
    private int offset;

    private final byte[] buffer;
    private final int end;
    private final CompletableFuture<Void> future;

    private Subscription subscription;

    public BufferSubscriber(byte[] buffer, int offset, int length, CompletableFuture<Void> future)
    {
        // this assignment is expected to be followed by an assignment of a final field to ensure safe publication
        this.offset = offset;

        this.buffer = requireNonNull(buffer, "buffer is null");
        this.end = offset + length;
        this.future = requireNonNull(future, "future is null");
    }

    @Override
    public void onSubscribe(Subscription subscription)
    {
        if (this.subscription != null) {
            subscription.cancel();
            return;
        }
        this.subscription = subscription;
        // Cancellation of the read must also cancel the response body.
        CompletableFuture<Void> _ = future.whenComplete((_, _) -> {
            if (future.isCancelled()) {
                subscription.cancel();
            }
        });
        if (!future.isCancelled()) {
            subscription.request(Long.MAX_VALUE);
        }
    }

    @Override
    public void onNext(ByteBuffer byteBuffer)
    {
        if (future.isDone()) {
            return;
        }
        int readableBytes = byteBuffer.remaining();
        if (readableBytes > end - offset) {
            subscription.cancel();
            future.completeExceptionally(new IllegalStateException("Too many bytes in range response"));
            return;
        }
        if (byteBuffer.hasArray()) {
            arraycopy(byteBuffer.array(), byteBuffer.arrayOffset() + byteBuffer.position(), buffer, offset, readableBytes);
        }
        else {
            byteBuffer.asReadOnlyBuffer().get(buffer, offset, readableBytes);
        }
        offset += readableBytes;
    }

    @Override
    public void onError(Throwable throwable)
    {
        future.completeExceptionally(throwable);
    }

    @Override
    public void onComplete()
    {
        if (offset != end) {
            future.completeExceptionally(new IllegalStateException("Incomplete range response"));
            return;
        }
        future.complete(null);
    }
}
