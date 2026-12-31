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
package io.trino.execution.v2.spill;

import io.trino.execution.v2.spill.SpillBufferPool.Lease;
import org.junit.jupiter.api.Test;

import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.spi.StandardErrorCode.SERVER_SHUTTING_DOWN;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;

final class TestSpillBufferPool
{
    private final SpillBufferPool pool = new SpillBufferPool(100);

    @Test
    void testGrantsInOrder()
    {
        Lease first = pool.request(60);
        Lease large = pool.request(1000);
        Lease small = pool.request(10);
        assertThat(first.granted()).isDone();
        // The small lease would fit, but must not overtake, or the large one could wait forever.
        assertThat(large.granted()).isNotDone();
        assertThat(small.granted()).isNotDone();

        // A lease larger than the pool gets the pool to itself.
        first.close();
        assertThat(large.granted()).isDone();
        assertThat(small.granted()).isNotDone();
        assertThat(pool.takeAvailable(5, 0).bytes()).isZero();

        large.close();
        assertThat(small.granted()).isDone();
        Lease rest = pool.takeAvailable(1000, 0);
        assertThat(rest.bytes()).isEqualTo(90);
        rest.close();
        small.close();
        small.close();
        assertThat(pool.leasedBytes()).isZero();
    }

    @Test
    void testCanceledRequest()
    {
        Lease first = pool.request(60);
        Lease canceled = pool.request(50);
        Lease small = pool.request(40);
        assertThat(small.granted()).isNotDone();
        canceled.close();
        // Nothing is in the way of the small lease anymore.
        assertThat(small.granted()).isDone();
        assertThat(canceled.granted()).isNotDone();

        Lease grantedLate = pool.request(100);
        first.close();
        small.close();
        // The waiter was canceled just as it got the lease, so it only ever closes it.
        assertThat(grantedLate.granted()).isDone();
        grantedLate.close();
        assertThat(pool.leasedBytes()).isZero();
    }

    @Test
    void testClose()
    {
        Lease granted = pool.request(100);
        Lease waiting = pool.request(1);
        pool.close();
        assertTrinoExceptionThrownBy(() -> getFutureValue(waiting.granted())).hasErrorCode(SERVER_SHUTTING_DOWN);
        assertTrinoExceptionThrownBy(() -> pool.request(1)).hasErrorCode(SERVER_SHUTTING_DOWN);
        waiting.close();
        granted.close();
        assertThat(pool.leasedBytes()).isZero();
    }
}
