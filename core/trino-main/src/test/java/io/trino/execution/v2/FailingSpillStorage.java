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

import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunHints;
import io.trino.execution.v2.spill.SpillRunReader;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.spi.Page;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.Objects.requireNonNull;

// Spill storage whose first call of one kind fails once armed
final class FailingSpillStorage
        extends ForwardingSpillStorage
{
    enum SpillFailure
    {
        CREATE,
        APPEND,
        SEAL,
        OPEN,
        READ,
        DELETE,
    }

    private final SpillFailure point;
    private final AtomicBoolean armed = new AtomicBoolean();
    private final RuntimeException failure = new RuntimeException("Injected spill failure");

    FailingSpillStorage(SpillStorage delegate, SpillFailure point)
    {
        super(delegate);
        this.point = requireNonNull(point, "point is null");
    }

    void arm()
    {
        armed.set(true);
    }

    RuntimeException failure()
    {
        return failure;
    }

    private void at(SpillFailure call)
    {
        if (call == point && armed.compareAndSet(true, false)) {
            throw failure;
        }
    }

    @Override
    public SpillRunWriter createRun(List<Type> types, long bufferBytes, SpillRunHints hints, ExecutionContext context)
    {
        at(SpillFailure.CREATE);
        SpillRunWriter writer = super.createRun(types, bufferBytes, hints, context);
        return new SpillRunWriter()
        {
            @Override
            public void append(Page page)
            {
                at(SpillFailure.APPEND);
                writer.append(page);
            }

            @Override
            public long writtenDiskBytes()
            {
                return writer.writtenDiskBytes();
            }

            @Override
            public SpillRunHandle seal()
            {
                at(SpillFailure.SEAL);
                return writer.seal();
            }

            @Override
            public void close()
            {
                writer.close();
            }
        };
    }

    @Override
    public SpillRunReader openRun(SpillRunHandle handle, List<Type> types, long bufferBytes, ExecutionContext context)
    {
        at(SpillFailure.OPEN);
        return failingReader(super.openRun(handle, types, bufferBytes, context));
    }

    @Override
    public SpillRunReader openRunRange(SpillRunHandle handle, List<Type> types, long offset, long length, long bufferBytes, ExecutionContext context)
    {
        at(SpillFailure.OPEN);
        return failingReader(super.openRunRange(handle, types, offset, length, bufferBytes, context));
    }

    private SpillRunReader failingReader(SpillRunReader reader)
    {
        return new SpillRunReader()
        {
            @Override
            public Page nextPage()
            {
                at(SpillFailure.READ);
                return reader.nextPage();
            }

            @Override
            public long readDiskBytes()
            {
                return reader.readDiskBytes();
            }

            @Override
            public void close()
            {
                reader.close();
            }
        };
    }

    @Override
    public void deleteRun(SpillRunHandle handle)
    {
        super.deleteRun(handle);
        at(SpillFailure.DELETE);
    }
}
