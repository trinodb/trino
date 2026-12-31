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
package io.trino.client.spooling;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Aborts a segment load from another thread. The loader supplies the action
 * that does it only once the load starts, which may be after it was cancelled.
 */
final class LoadCancellation
{
    private static final Runnable CANCELLED = () -> {};

    private final AtomicReference<Runnable> action = new AtomicReference<>();

    /**
     * The cancel handler to pass to {@link SegmentLoader#load(SpooledSegment, java.util.function.Consumer)}.
     */
    public void onLoad(Runnable action)
    {
        if (!this.action.compareAndSet(null, action)) {
            // Cancelled before the load started
            action.run();
        }
    }

    public void cancel()
    {
        Runnable action = this.action.getAndSet(CANCELLED);
        if (action != null) {
            action.run();
        }
    }
}
