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
package io.trino.execution.v2;

import jakarta.annotation.Nullable;

import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

// Writes pages in the output layout to the sink of the chosen output type, which exists only
// after the choice. A driver without rows creates none.
final class ChosenOutputSink
        implements Sink
{
    private final AdaptiveOutput output;
    private final ExecutionContext context;
    // Called once, with whether the driver finished
    private final Consumer<Boolean> onLeave;
    // Called once the chosen sink has given back its memory
    private final Runnable onClosed;
    @Nullable
    private Sink sink;
    private boolean left;

    ChosenOutputSink(AdaptiveOutput output, ExecutionContext context, Consumer<Boolean> onLeave, Runnable onClosed)
    {
        this.output = requireNonNull(output, "output is null");
        this.context = requireNonNull(context, "context is null");
        this.onLeave = requireNonNull(onLeave, "onLeave is null");
        this.onClosed = requireNonNull(onClosed, "onClosed is null");
    }

    @Override
    public boolean emit(Batch input)
    {
        if (sink == null) {
            sink = output.createChosenSink(context);
        }
        return sink.emit(input);
    }

    @Override
    public void flush()
    {
        if (sink != null) {
            sink.flush();
        }
    }

    @Override
    public void awaitCapacity(Runnable beforeWait)
    {
        if (sink != null) {
            sink.awaitCapacity(beforeWait);
        }
    }

    @Override
    public void finish()
    {
        // Leave first, so the last driver flushes the partitioners here rather than in close
        leave(true);
        if (sink != null) {
            sink.finish();
        }
    }

    @Override
    public void close()
    {
        try {
            leave(false);
        }
        finally {
            try {
                if (sink != null) {
                    sink.close();
                }
            }
            finally {
                onClosed.run();
            }
        }
    }

    private void leave(boolean finished)
    {
        if (!left) {
            left = true;
            onLeave.accept(finished);
        }
    }
}
