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
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestProbePipelines
{
    @Test
    void testLastPipelineToCloseReleasesOnce()
    {
        AtomicInteger released = new AtomicInteger();
        ProbePipelines pipelines = new ProbePipelines(released::incrementAndGet);
        UncheckedCloseable branch = pipelines.add();

        pipelines.closePrimary();
        pipelines.closePrimary();
        assertThat(released).hasValue(0);
        assertThat(pipelines.create(() -> "probe")).isEqualTo("probe");

        branch.close();
        branch.close();
        assertThat(released).hasValue(1);
        assertThatThrownBy(() -> pipelines.create(() -> "probe"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Probe factory is closed");
        assertThatThrownBy(pipelines::add)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Probe factory is closed");
    }
}
