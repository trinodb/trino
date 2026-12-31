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

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class TestLoadCancellation
{
    @Test
    void testCancelRunsActionOnce()
    {
        AtomicInteger runs = new AtomicInteger();
        LoadCancellation cancellation = new LoadCancellation();
        cancellation.onLoad(runs::incrementAndGet);
        assertThat(runs).hasValue(0);

        cancellation.cancel();
        cancellation.cancel();
        assertThat(runs).hasValue(1);
    }

    @Test
    void testActionOfLoadStartedAfterCancelRuns()
    {
        AtomicInteger runs = new AtomicInteger();
        LoadCancellation cancellation = new LoadCancellation();
        cancellation.cancel();

        // The load must not go on, although nothing was there to abort when it was cancelled
        cancellation.onLoad(runs::incrementAndGet);
        assertThat(runs).hasValue(1);

        cancellation.cancel();
        assertThat(runs).hasValue(1);
    }
}
