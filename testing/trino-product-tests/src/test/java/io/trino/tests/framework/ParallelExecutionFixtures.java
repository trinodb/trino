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
package io.trino.tests.framework;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.GLUE_METASTORE_RESOURCE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;
import static org.junit.jupiter.api.parallel.ResourceAccessMode.READ;
import static org.junit.jupiter.api.parallel.ResourceAccessMode.READ_WRITE;

final class ParallelExecutionFixtures
{
    private static volatile CountDownLatch readersBarrier = new CountDownLatch(2);
    private static final AtomicInteger activeReaders = new AtomicInteger();
    private static final AtomicInteger activeWriters = new AtomicInteger();
    private static final AtomicInteger maxConcurrentReaders = new AtomicInteger();
    private static volatile boolean overlapDetected;

    private ParallelExecutionFixtures() {}

    static void reset()
    {
        readersBarrier = new CountDownLatch(2);
        activeReaders.set(0);
        activeWriters.set(0);
        maxConcurrentReaders.set(0);
        overlapDetected = false;
    }

    static boolean readersRanConcurrently()
    {
        return maxConcurrentReaders.get() >= 2;
    }

    static boolean exclusiveOverlapDetected()
    {
        return overlapDetected;
    }

    private static void runReader()
            throws InterruptedException
    {
        int readers = activeReaders.incrementAndGet();
        maxConcurrentReaders.accumulateAndGet(readers, Math::max);
        if (activeWriters.get() > 0) {
            overlapDetected = true;
        }
        try {
            readersBarrier.countDown();
            assertThat(readersBarrier.await(5, TimeUnit.SECONDS)).isTrue();
        }
        finally {
            activeReaders.decrementAndGet();
        }
    }

    private static void runWriter()
            throws InterruptedException
    {
        int writers = activeWriters.incrementAndGet();
        if (writers > 1 || activeReaders.get() > 0) {
            overlapDetected = true;
        }
        try {
            // Wait briefly on the readers' barrier so missing @ResourceLock forces an overlap
            readersBarrier.await(200, TimeUnit.MILLISECONDS);
            if (activeReaders.get() > 0) {
                overlapDetected = true;
            }
        }
        finally {
            activeWriters.decrementAndGet();
        }
    }

    @ResourceLock(value = GLUE_METASTORE_RESOURCE, mode = READ)
    static class ConcurrentReadFixture
    {
        @Test
        void readerOne()
                throws InterruptedException
        {
            runReader();
        }

        @Test
        void readerTwo()
                throws InterruptedException
        {
            runReader();
        }
    }

    @Execution(SAME_THREAD)
    @ResourceLock(value = GLUE_METASTORE_RESOURCE, mode = READ_WRITE)
    static class ExclusiveCleanupFixture
    {
        @Test
        void exclusiveCleanup()
                throws InterruptedException
        {
            runWriter();
        }
    }
}
