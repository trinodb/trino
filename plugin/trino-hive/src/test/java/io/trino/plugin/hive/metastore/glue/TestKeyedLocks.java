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
package io.trino.plugin.hive.metastore.glue;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import java.util.Comparator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestKeyedLocks
{
    @Test
    void testSameKeyIsExclusiveAndDifferentKeyIsNot()
            throws Exception
    {
        KeyedLocks<String> locks = new KeyedLocks<String>(Comparator.naturalOrder());
        CountDownLatch holding = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ExecutorService executor = newFixedThreadPool(3);
        try {
            Future<?> holder = executor.submit(() -> locks.withLocks(ImmutableList.of("a", "b"), () -> {
                holding.countDown();
                awaitUninterruptibly(release);
            }));
            assertThat(holding.await(10, SECONDS)).isTrue();

            Future<?> sameKey = executor.submit(() -> locks.withLocks(ImmutableList.of("b"), () -> {}));
            assertThatThrownBy(() -> sameKey.get(200, MILLISECONDS)).isInstanceOf(TimeoutException.class);

            executor.submit(() -> locks.withLocks(ImmutableList.of("c"), () -> {})).get(10, SECONDS);

            release.countDown();
            holder.get(10, SECONDS);
            sameKey.get(10, SECONDS);
        }
        finally {
            executor.shutdownNow();
        }
        assertThat(locks.size()).isZero();
    }

    @Test
    void testReleasesLocksWhenActionFails()
    {
        KeyedLocks<String> locks = new KeyedLocks<String>(Comparator.naturalOrder());
        assertThatThrownBy(() -> locks.withLocks(ImmutableList.of("a", "b"), () -> {
            throw new IllegalStateException("failed");
        }))
                .isInstanceOf(IllegalStateException.class);
        assertThat(locks.size()).isZero();
    }
}
