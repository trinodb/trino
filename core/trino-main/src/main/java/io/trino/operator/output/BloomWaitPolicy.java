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
package io.trino.operator.output;

import com.google.common.util.concurrent.ListenableFuture;

import java.util.concurrent.ScheduledExecutorService;

/// How long a partitioned output holds its input back for the Bloom filter of the join it feeds.
///
/// Rows the output sends before the filter arrives pass unfiltered, so waiting saves the rows that would stream out while
/// the filter is still on its way. The price is that same time in wall time, so a policy must never wait without bound.
interface BloomWaitPolicy
{
    /// Starts the output's window, on the task's first input page after the output bound the filter. A task starts at most
    /// one window per output, which all its operators share. `resolved` is done once the filter's snapshot arrived,
    /// whatever it holds.
    BloomWait startWait(ListenableFuture<Void> resolved, ScheduledExecutorService executor);

    /// The window of one output of a task.
    interface BloomWait
    {
        /// Done when the output stops holding its input back.
        ListenableFuture<Void> future();

        /// Whether the window ended before the filter arrived.
        boolean isTimedOut();

        /// Whether the window ended before the filter arrived, for the first caller only, so a task counts the timeout of
        /// its window once however many operators waited in it.
        boolean claimTimeout();

        /// Releases the window's timer. The output calls it once all its operators closed, whether or not the window ended.
        void cancel();
    }
}
