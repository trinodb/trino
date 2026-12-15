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

import io.trino.tests.framework.ParallelExecutionFixtures.ConcurrentReadFixture;
import io.trino.tests.framework.ParallelExecutionFixtures.ExclusiveCleanupFixture;
import io.trino.tests.product.suite.SuiteRunner;
import org.junit.jupiter.api.Test;
import org.junit.platform.launcher.Launcher;
import org.junit.platform.launcher.LauncherDiscoveryRequest;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

class TestSuiteRunnerParallelExecution
{
    @Test
    void testParallelExecutionHonorsResourceLocks()
    {
        ParallelExecutionFixtures.reset();

        LauncherDiscoveryRequestBuilder requestBuilder = LauncherDiscoveryRequestBuilder.request()
                .selectors(
                        selectClass(ConcurrentReadFixture.class),
                        selectClass(ExclusiveCleanupFixture.class));
        SuiteRunner.configureParallelExecution(requestBuilder, 4);
        LauncherDiscoveryRequest request = requestBuilder.build();

        SummaryGeneratingListener listener = new SummaryGeneratingListener();
        Launcher launcher = LauncherFactory.create();
        launcher.registerTestExecutionListeners(listener);
        launcher.execute(request);

        assertThat(listener.getSummary().getTestsSucceededCount()).isEqualTo(3);
        assertThat(listener.getSummary().getTestsFailedCount()).isEqualTo(0);
        assertThat(ParallelExecutionFixtures.readersRanConcurrently()).isTrue();
        assertThat(ParallelExecutionFixtures.exclusiveOverlapDetected()).isFalse();
    }
}
