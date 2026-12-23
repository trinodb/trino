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
package io.trino.testing.services.junit;

import io.trino.testing.assertions.Assert.CheckedRunnable;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

final class SequentialMethodsFixtures
{
    private SequentialMethodsFixtures() {}

    static volatile CyclicBarrier classBarrier = new CyclicBarrier(1);
    static volatile CyclicBarrier concurrentMethodsBarrier = new CyclicBarrier(1);
    static final Map<Class<?>, AtomicInteger> CONCURRENT_METHOD_COUNTS = new ConcurrentHashMap<>();

    static void reset()
    {
        classBarrier = new CyclicBarrier(1);
        concurrentMethodsBarrier = new CyclicBarrier(1);
        CONCURRENT_METHOD_COUNTS.clear();
    }

    @SequentialMethods
    abstract static class AbstractPerMethodFixture
    {
        @Test
        void testA()
                throws Exception
        {
            assertSequentialMethod(getClass(), () -> classBarrier.await(10, SECONDS));
        }

        @Test
        void testB()
                throws Exception
        {
            assertSequentialMethod(getClass(), () -> Thread.sleep(50));
        }

        @Test
        void testC()
                throws Exception
        {
            assertSequentialMethod(getClass(), () -> Thread.sleep(50));
        }
    }

    static class FirstFixture
            extends AbstractPerMethodFixture {}

    static class SecondFixture
            extends AbstractPerMethodFixture {}

    @TestInstance(PER_CLASS)
    @Execution(CONCURRENT)
    abstract static class ConcurrentSuperclassFixture {}

    static class UnmarkedConcurrentSubclassFixture
            extends ConcurrentSuperclassFixture
    {
        @Test
        void testConcurrentA()
                throws Exception
        {
            concurrentMethodsBarrier.await(10, SECONDS);
        }

        @Test
        void testConcurrentB()
                throws Exception
        {
            concurrentMethodsBarrier.await(10, SECONDS);
        }
    }

    @SequentialMethods
    static class SequentialOverConcurrentSuperclassFixture
            extends ConcurrentSuperclassFixture
    {
        @Test
        void testOuterA()
                throws Exception
        {
            assertSequentialMethod(SequentialOverConcurrentSuperclassFixture.class, () -> Thread.sleep(50));
        }

        @Test
        void testOuterB()
                throws Exception
        {
            assertSequentialMethod(SequentialOverConcurrentSuperclassFixture.class, () -> Thread.sleep(50));
        }

        @ParameterizedTest
        @ValueSource(ints = {1, 2, 3})
        void testParameterized(int value)
                throws Exception
        {
            assertSequentialMethod(SequentialOverConcurrentSuperclassFixture.class, () -> Thread.sleep(50));
        }

        @Nested
        class NestedFixture
        {
            @Test
            void testNestedA()
                    throws Exception
            {
                assertSequentialMethod(SequentialOverConcurrentSuperclassFixture.class, () -> Thread.sleep(50));
            }

            @Test
            void testNestedB()
                    throws Exception
            {
                assertSequentialMethod(SequentialOverConcurrentSuperclassFixture.class, () -> Thread.sleep(50));
            }

            @Nested
            class DeepNestedFixture
            {
                @Test
                void testDeepNestedA()
                        throws Exception
                {
                    assertSequentialMethod(SequentialOverConcurrentSuperclassFixture.class, () -> Thread.sleep(50));
                }

                @Test
                void testDeepNestedB()
                        throws Exception
                {
                    assertSequentialMethod(SequentialOverConcurrentSuperclassFixture.class, () -> Thread.sleep(50));
                }
            }
        }
    }

    @TestInstance(PER_CLASS)
    @Execution(CONCURRENT)
    static class UnannotatedOuterWithSequentialNestedFixture
    {
        @Nested
        @SequentialMethods
        class SequentialNestedFixture
        {
            @Test
            void testNestedOnlyA()
                    throws Exception
            {
                assertSequentialMethod(UnannotatedOuterWithSequentialNestedFixture.class, () -> Thread.sleep(50));
            }

            @Test
            void testNestedOnlyB()
                    throws Exception
            {
                assertSequentialMethod(UnannotatedOuterWithSequentialNestedFixture.class, () -> Thread.sleep(50));
            }
        }
    }

    private static void assertSequentialMethod(Class<?> key, CheckedRunnable<Exception> action)
            throws Exception
    {
        AtomicInteger active = CONCURRENT_METHOD_COUNTS.computeIfAbsent(key, _ -> new AtomicInteger());
        int current = active.incrementAndGet();
        try {
            assertThat(current).isEqualTo(1);
            action.run();
        }
        finally {
            active.decrementAndGet();
        }
    }
}
