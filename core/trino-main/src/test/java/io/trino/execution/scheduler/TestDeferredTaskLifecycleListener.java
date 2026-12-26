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
package io.trino.execution.scheduler;

import io.trino.execution.RemoteTask;
import io.trino.sql.planner.plan.PlanFragmentId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

final class TestDeferredTaskLifecycleListener
{
    @Test
    @Timeout(20)
    void testEachEventArrivesOnceAndInOrder()
            throws Exception
    {
        DeferredTaskLifecycleListener deferred = new DeferredTaskLifecycleListener();
        deferred.noMoreTasks(new PlanFragmentId("1"));
        deferred.noMoreTasks(new PlanFragmentId("2"));

        Thread concurrent = new Thread(() -> deferred.noMoreTasks(new PlanFragmentId("3")));
        List<String> received = Collections.synchronizedList(new ArrayList<>());
        deferred.connect(new TaskLifecycleListener()
        {
            @Override
            public void taskCreated(PlanFragmentId fragmentId, RemoteTask task)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void noMoreTasks(PlanFragmentId fragmentId)
            {
                if (received.isEmpty()) {
                    // Arrives while the recorded events replay, and either waits for them or is done too early
                    concurrent.start();
                    while (concurrent.getState() != Thread.State.BLOCKED && concurrent.isAlive()) {
                        Thread.onSpinWait();
                    }
                }
                received.add(fragmentId.toString());
            }
        });
        concurrent.join();
        deferred.noMoreTasks(new PlanFragmentId("4"));

        assertThat(received).containsExactly("1", "2", "3", "4");
    }
}
