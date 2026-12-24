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

import io.trino.plugin.base.util.UncheckedCloseable;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.lang.Math.ceilDiv;
import static java.lang.Math.max;

/// The drivers that can each reclaim the same memory. Each reports an equal share of its bytes, so
/// the query budget counts the memory once and can still ask any of them to release it.
final class ReclaimGroup
{
    private final AtomicInteger members = new AtomicInteger();

    Member join()
    {
        return new Member();
    }

    final class Member
            implements UncheckedCloseable
    {
        private final AtomicBoolean left = new AtomicBoolean();

        private Member()
        {
            members.incrementAndGet();
        }

        // Rounded up, so a reservation still sees that the last bytes are reclaimable
        long share(long bytes)
        {
            return left.get() ? 0 : ceilDiv(bytes, max(1, members.get()));
        }

        // The remaining members report this one's share
        @Override
        public void close()
        {
            if (left.compareAndSet(false, true)) {
                members.decrementAndGet();
            }
        }
    }
}
