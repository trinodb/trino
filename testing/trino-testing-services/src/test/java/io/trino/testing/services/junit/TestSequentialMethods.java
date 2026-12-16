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

import io.trino.testing.services.junit.SequentialMethodsFixtures.FirstFixture;
import io.trino.testing.services.junit.SequentialMethodsFixtures.SecondFixture;
import io.trino.testing.services.junit.SequentialMethodsFixtures.SequentialOverConcurrentSuperclassFixture;
import io.trino.testing.services.junit.SequentialMethodsFixtures.UnannotatedOuterWithSequentialNestedFixture;
import io.trino.testing.services.junit.SequentialMethodsFixtures.UnmarkedConcurrentSubclassFixture;
import org.junit.jupiter.api.Test;
import org.junit.platform.launcher.Launcher;
import org.junit.platform.launcher.LauncherDiscoveryRequest;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import org.junit.platform.launcher.listeners.TestExecutionSummary;

import java.util.concurrent.CyclicBarrier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

@SequentialMethods
final class TestSequentialMethods
{
    @Test
    void testClassesRunConcurrentlyWhileMethodsRunSequentially()
    {
        SequentialMethodsFixtures.reset();
        SequentialMethodsFixtures.classBarrier = new CyclicBarrier(2);
        TestExecutionSummary summary = executeParallel(FirstFixture.class, SecondFixture.class);

        assertThat(summary.getFailures()).isEmpty();
        assertThat(summary.getTestsSucceededCount()).isEqualTo(6);
    }

    @Test
    void testSequentialMethodsOverridesConcurrentSuperclassIncludingParameterizedAndNested()
    {
        SequentialMethodsFixtures.reset();
        TestExecutionSummary summary = executeParallel(SequentialOverConcurrentSuperclassFixture.class);

        assertThat(summary.getFailures()).isEmpty();
        assertThat(summary.getTestsSucceededCount()).isEqualTo(9);
    }

    @Test
    void testSequentialMethodsOnNestedClassOnly()
    {
        SequentialMethodsFixtures.reset();
        TestExecutionSummary summary = executeParallel(UnannotatedOuterWithSequentialNestedFixture.class);

        assertThat(summary.getFailures()).isEmpty();
        assertThat(summary.getTestsSucceededCount()).isEqualTo(2);
    }

    @Test
    void testUnmarkedSubclassOfConcurrentPerClassSuperclassStillRunsMethodsConcurrently()
    {
        SequentialMethodsFixtures.reset();
        SequentialMethodsFixtures.concurrentMethodsBarrier = new CyclicBarrier(2);
        TestExecutionSummary summary = executeParallel(UnmarkedConcurrentSubclassFixture.class);

        assertThat(summary.getFailures()).isEmpty();
        assertThat(summary.getTestsSucceededCount()).isEqualTo(2);
    }

    private static TestExecutionSummary executeParallel(Class<?>... testClasses)
    {
        LauncherDiscoveryRequestBuilder requestBuilder = LauncherDiscoveryRequestBuilder.request()
                .configurationParameter("junit.jupiter.execution.parallel.enabled", "true")
                .configurationParameter("junit.jupiter.execution.parallel.mode.default", "concurrent")
                .configurationParameter("junit.jupiter.execution.parallel.mode.classes.default", "concurrent")
                .configurationParameter("junit.jupiter.execution.parallel.config.strategy", "fixed")
                .configurationParameter("junit.jupiter.execution.parallel.config.fixed.parallelism", "4");
        for (Class<?> testClass : testClasses) {
            requestBuilder.selectors(selectClass(testClass));
        }

        LauncherDiscoveryRequest request = requestBuilder.build();
        Launcher launcher = LauncherFactory.create();
        SummaryGeneratingListener listener = new SummaryGeneratingListener();
        launcher.registerTestExecutionListeners(listener);
        launcher.execute(request);

        return listener.getSummary();
    }
}
