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
package io.trino.execution.v2.scheduler;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.v2.DriverControl;

import java.util.concurrent.atomic.AtomicReference;

import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static java.util.Objects.requireNonNull;

/// A local pause shared by the drivers of a query. A pause takes effect at the next
/// checkpoint or return from a wait. It neither recalls live storage nor stops accepted IO.
public final class DriverGate
{
    private final AtomicReference<SettableFuture<Void>> paused = new AtomicReference<>();

    public void pause()
    {
        paused.compareAndSet(null, SettableFuture.create());
    }

    public void resume()
    {
        SettableFuture<Void> previous = paused.getAndSet(null);
        if (previous != null) {
            previous.set(null);
        }
    }

    public DriverControl bind(DriverControl control)
    {
        requireNonNull(control, "control is null");
        return new DriverControl()
        {
            @Override
            public void checkpoint()
            {
                control.checkpoint();
                awaitResume();
            }

            @Override
            public void stopWhen(ListenableFuture<Void> downstreamFinished)
            {
                control.stopWhen(downstreamFinished);
            }

            @Override
            public void await(ListenableFuture<?> future, BlockedReason reason)
            {
                control.await(future, reason);
                awaitResume();
            }

            @Override
            public void observe(ListenableFuture<?> future)
            {
                control.observe(future);
            }

            private void awaitResume()
            {
                // Another pause can begin before this driver gets a slot again.
                while (true) {
                    ListenableFuture<Void> resume = paused.get();
                    if (resume == null) {
                        return;
                    }
                    control.await(resume, OPERATOR);
                }
            }
        };
    }
}
