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
package io.trino.client;

import com.google.common.collect.ImmutableList;
import io.trino.client.StatementClientV1.HeartbeatingResultRows;
import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.client.CloseableIterator.closeable;
import static io.trino.client.ResultRows.wrapIterator;
import static org.assertj.core.api.Assertions.assertThat;

class TestStatementClientHeartbeat
{
    @Test
    void testHeartbeatOnEveryRow()
    {
        List<List<Object>> rows = ImmutableList.of(
                ImmutableList.of(1),
                ImmutableList.of(2),
                ImmutableList.of(3),
                ImmutableList.of(4),
                ImmutableList.of(5));
        AtomicInteger heartbeats = new AtomicInteger();
        HeartbeatingResultRows heartbeatingRows = new HeartbeatingResultRows(wrapIterator(closeable(rows.iterator()), rows.size()), heartbeats::incrementAndGet);
        Iterator<List<Object>> iterator = heartbeatingRows.iterator();

        for (int expected = 1; expected <= rows.size(); expected++) {
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.next()).containsExactly(expected);
            assertThat(heartbeats.get()).isEqualTo(expected);
        }
        assertThat(iterator.hasNext()).isFalse();
    }
}
