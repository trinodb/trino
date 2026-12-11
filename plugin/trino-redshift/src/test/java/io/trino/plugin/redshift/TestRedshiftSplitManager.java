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
package io.trino.plugin.redshift;

import io.trino.plugin.jdbc.ConstraintRenderingSplitManager;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TestRedshiftSplitManager
{
    @Test
    void testRendersConstraint()
    {
        // The unload query is rendered from the table handle, which has to hold the compacted dynamic filter
        assertThat(ConstraintRenderingSplitManager.class).isAssignableFrom(RedshiftSplitManager.class);
    }
}
